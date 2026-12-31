//! Run real SDK writes through the consumer, including durable replay.
use super::*;
use crate::sink::BraintrustSinkFactory;
use braintrust_sdk_rust::api::backend::extensions::AttachmentRequest;
use serde::Deserialize;
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn image(id: &str) -> SpanOp {
    let data = json!("data:image/png;base64,YWJj");
    SpanOp::Insert(SpanRow {
        span_id: id.into(),
        root_span_id: id.into(),
        name: id.into(),
        input: Some(data.clone()),
        output: Some(data),
        end_ms: Some(1),
        ..Default::default()
    })
}

fn conflict() -> ResponseTemplate {
    ResponseTemplate::new(409).set_body_json(json!({
        "Message":"Attachment key already exists", "detail":"private-body"
    }))
}

fn metadata(status: &str, length: Option<u64>) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({
        "status":{"upload_status":status,"error_message":"private-error"},
        "contentLength":length,"downloadUrl":"private-url","embedUrl":"private-url"
    }))
}

async fn backend() -> MockServer {
    let server = MockServer::start().await;
    for endpoint in ["/version", "/logs3", "/attachment/status"] {
        Mock::given(path(endpoint))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount(&server)
            .await;
    }
    server
}

fn setup(dir: &std::path::Path, server: &MockServer) -> ConsumerOptions {
    let route = SessionRoute {
        destination: Some(crate::wire::TraceDestination::ProjectLogs {
            project_id: Some("test-project".into()),
            project_name: None,
        }),
        ..Default::default()
    };
    let mut opts = options(dir, &route, Arc::default());
    opts.factory = Arc::new(BraintrustSinkFactory::new(Default::default()));
    opts.config.send_modify(|c| {
        c.auth.org_id = Some("test-org".into());
        c.auth.api_url = Some(server.uri());
        c.auth.app_url = Some(server.uri());
    });
    opts
}

#[derive(Deserialize)]
struct Reference {
    key: String,
}
#[derive(Deserialize)]
struct Metadata {
    #[serde(rename = "braintrust.attachments")]
    attachments: Vec<Reference>,
}
#[derive(Deserialize)]
struct Row {
    span_id: String,
    input: Reference,
    output: Reference,
    metadata: Metadata,
}
#[derive(Deserialize)]
struct Logs {
    rows: Vec<Row>,
}

fn reservation_keys(requests: &[wiremock::Request]) -> Vec<String> {
    requests
        .iter()
        .filter(|r| r.url.path() == "/attachment" && r.method == "POST")
        .map(|r| {
            serde_json::from_slice::<AttachmentRequest>(&r.body)
                .unwrap()
                .key
        })
        .collect()
}

async fn verify_delivery(server: &MockServer, expected: &[&str], replacement: bool) {
    let requests = server.received_requests().await.unwrap();
    let keys = reservation_keys(&requests);
    let key = keys.last().unwrap();
    assert_eq!(key != &keys[0], replacement);
    let rows: Vec<_> = requests
        .iter()
        .filter(|r| r.url.path() == "/logs3")
        .flat_map(|r| serde_json::from_slice::<Logs>(&r.body).unwrap().rows)
        .collect();
    assert_eq!(
        rows.iter().map(|r| r.span_id.as_str()).collect::<Vec<_>>(),
        expected
    );
    for row in rows {
        assert_eq!(&row.input.key, key);
        assert_eq!(&row.output.key, key);
        assert_eq!(row.metadata.attachments.len(), 1);
        assert_eq!(&row.metadata.attachments[0].key, key);
    }
}

#[tokio::test]
async fn legacy_hold_rechecks_until_ready_then_delivers_later_turn() {
    for reason in [
        r#"API error (409): request failed (409 Conflict): {"Code":"HTTPError","Message":"Attachment key already exists test-key"}"#,
        r#"POST /attachment failed after 1 attempt(s): request failed (409 Conflict): {"Message":"Attachment key already exists"}: request failed (409 Conflict): {"Message":"Attachment key already exists"}"#,
    ] {
        verify_legacy_recovery(reason).await;
    }
}

#[test]
fn legacy_api_conflicts_require_a_duplicate_attachment_message() {
    for reason in [
        r#"API error (409): request failed (409 Conflict): {"Message":"another conflict"}"#,
        r#"API error (409): request failed (409 Conflict): {"detail":"Attachment key already exists"}"#,
        r#"API error (400): request failed (400 Bad Request): {"Message":"Attachment key already exists"}"#,
    ] {
        assert!(!crate::sink::legacy_attachment_conflict(reason));
    }
}

async fn verify_legacy_recovery(reason: &str) {
    let server = backend().await;
    Mock::given(method("POST"))
        .and(path("/attachment"))
        .respond_with(conflict())
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/attachment"))
        .respond_with(metadata("uploading", None))
        .with_priority(1)
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/attachment"))
        .respond_with(metadata("done", Some(3)))
        .with_priority(2)
        .expect(1)
        .mount(&server)
        .await;
    let tmp = tempfile::tempdir().unwrap();
    let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
        .await
        .unwrap();
    let opts = setup(tmp.path(), &server);
    let cursor = Cursor::open(&journal, &opts.route).await.unwrap();
    let route = cursor.route.clone();
    drop(cursor);
    journal.translated(1, vec![image("first")]).await.unwrap();
    let failure = Failure::legacy(reason.into(), 1, &opts.config.borrow());
    journal
        .set_failure(&route, Some(serde_json::to_string(&failure).unwrap()))
        .await
        .unwrap();
    let recovery = opts.recovery.clone();
    let (consumer, progress, _) = spawn(Cursor::open(&journal, &opts.route).await.unwrap(), opts);
    wait_for(|| {
        recovery
            .lock()
            .as_ref()
            .is_some_and(|info| info.retry.starts_with("bounded retry"))
    })
    .await;
    assert_eq!(progress.completed(), 0);
    journal.translated(2, vec![image("later")]).await.unwrap();
    wait_for(|| progress.completed() == 2).await;
    assert!(journal
        .head(&route)
        .await
        .unwrap()
        .unwrap()
        .failure
        .is_none());
    consumer.shutdown().await;
    verify_delivery(&server, &["first", "later"], false).await;
}

#[tokio::test]
async fn abandoned_upload_uses_one_replacement_after_restart() {
    let server = backend().await;
    let storage = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path("/object"))
        .and(wiremock::matchers::body_bytes(b"abc".to_vec()))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&storage)
        .await;
    let url = format!("{}/object", storage.uri());
    let original = Mutex::new(None);
    Mock::given(method("POST"))
        .and(path("/attachment"))
        .respond_with(move |r: &wiremock::Request| {
            let request: AttachmentRequest = serde_json::from_slice(&r.body).unwrap();
            if original.lock().get_or_insert(request.key.clone()) == &request.key {
                conflict()
            } else {
                ResponseTemplate::new(200).set_body_json(json!({"signedUrl":url,"headers":{}}))
            }
        })
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/attachment"))
        .respond_with(metadata("uploading", None))
        .expect(4)
        .mount(&server)
        .await;
    let tmp = tempfile::tempdir().unwrap();
    let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
        .await
        .unwrap();
    journal
        .translated(1, vec![image("first"), image("later")])
        .await
        .unwrap();
    let opts = setup(tmp.path(), &server);
    let recovery = opts.recovery.clone();
    let (consumer, progress, _) = spawn(Cursor::open(&journal, &opts.route).await.unwrap(), opts);
    wait_for(|| {
        recovery
            .lock()
            .as_ref()
            .is_some_and(|info| info.attempt == 1)
    })
    .await;
    assert_eq!(progress.completed(), 0);
    consumer.shutdown().await;
    let opts = setup(tmp.path(), &server);
    let (consumer, progress, _) = spawn(Cursor::open(&journal, &opts.route).await.unwrap(), opts);
    wait_for(|| progress.completed() == 2).await;
    consumer.shutdown().await;
    verify_delivery(&server, &["first", "later"], true).await;
}

#[tokio::test]
async fn invalid_duplicates_stay_queued_and_unrelated_conflicts_keep_their_policy() {
    for (status, length, reason) in [
        ("done", None, "missing byte count"),
        ("done", Some(4), "byte count mismatch"),
        ("error", None, "upload failed"),
        ("unrelated", None, "HTTP 409"),
    ] {
        let server = backend().await;
        let unrelated = status == "unrelated";
        Mock::given(method("POST"))
            .and(path("/attachment"))
            .respond_with(if unrelated {
                ResponseTemplate::new(409).set_body_json(json!({"Message":"private-body"}))
            } else {
                conflict()
            })
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/attachment"))
            .respond_with(metadata(status, length))
            .mount(&server)
            .await;
        let tmp = tempfile::tempdir().unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        journal.translated(1, vec![image("first")]).await.unwrap();
        let opts = setup(tmp.path(), &server);
        let recovery = opts.recovery.clone();
        let (consumer, progress, _) =
            spawn(Cursor::open(&journal, &opts.route).await.unwrap(), opts);
        wait_for(|| {
            recovery
                .lock()
                .as_ref()
                .is_some_and(|info| unrelated || info.attempt >= 1)
        })
        .await;
        consumer.shutdown().await;
        let info = recovery.lock().clone().unwrap();
        assert!(info.reason.contains(reason), "{info:?}");
        assert!(!info.reason.contains("private"));
        assert_eq!(info.retry.starts_with("bounded retry"), !unrelated);
        assert_eq!(progress.completed(), 0);
        let requests = server.received_requests().await.unwrap();
        assert!(!requests.iter().any(|r| r.url.path() == "/logs3"));
        if status == "error" || length == Some(4) {
            assert!(info.reason.contains("contact Braintrust support"));
            let keys = reservation_keys(&requests);
            assert_ne!(keys[0], keys[1]);
            assert_eq!(&keys[..2], &keys[2..4]);
        }
        assert_eq!(
            requests
                .iter()
                .any(|r| r.url.path() == "/attachment" && r.method == "GET"),
            !unrelated
        );
    }
}

#[tokio::test]
async fn first_attachment_failure_warns_once_even_after_an_unrelated_retry() {
    use crate::pipeline::recovery::{RetryCondition, RouteFailure};
    use crate::sink::AttachmentFailure;

    let tmp = tempfile::tempdir().unwrap();
    let opts = options(tmp.path(), &SessionRoute::default(), Arc::default());
    let config = opts.config.borrow();
    let failure = |cause| {
        anyhow::Error::new(RouteFailure {
            cause,
            retry: RetryCondition::Transient,
            emitted: 0,
            report: false,
        })
    };
    let warnings = Arc::new(AtomicU64::new(0));
    let count = warnings.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(move || {
            count.fetch_add(1, Ordering::Relaxed);
            std::io::sink()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        let mut attempts = DeliveryAttempts::default();
        opts.routing(
            &failure(anyhow::anyhow!("logs unavailable")),
            &config,
            &mut attempts,
        );
        assert_eq!(warnings.load(Ordering::Relaxed), 0);

        let attachment = failure(AttachmentFailure::Transfer.into());
        for attempt in 1..=3 {
            attempts.count = attempt;
            opts.routing(&attachment, &config, &mut attempts);
            assert_eq!(warnings.load(Ordering::Relaxed), 1);
        }
        opts.routing(&attachment, &config, &mut DeliveryAttempts::default());
        assert_eq!(warnings.load(Ordering::Relaxed), 2);
    });
}
