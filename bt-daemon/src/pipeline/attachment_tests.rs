#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "Test fixtures and assertions fail immediately on unexpected values."
)]
//! Exercise native agent translation through durable attachment capture and upload.
use crate::collections::SessionStorage;
use crate::{
    sink::{BraintrustSinkConfig, BraintrustSinkFactory, SinkFactory},
    translate::{Registry, SessionCtx},
    wire::{Envelope, SessionConfig},
};
use serde_json::{json, Value};
use wiremock::matchers::{header, method, path, path_regex, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn event(source: &str, name: &str, ts: i64, payload: Value) -> Envelope {
    serde_json::from_value(json!({"source":source,"session_id":"attachments","event":name,"ts_ms":ts,"payload":payload})).unwrap()
}
fn reference(value: &Value, mime: &str) -> bool {
    if value["type"] == "braintrust_attachment" && value["content_type"] == mime {
        return true;
    }
    match value {
        Value::Array(items) => items.iter().any(|v| reference(v, mime)),
        Value::Object(fields) => fields.values().any(|v| reference(v, mime)),
        _ => false,
    }
}
async fn upload(source: &str, events: Vec<Envelope>) -> Vec<Value> {
    upload_sessions(source, events, None).await
}

async fn upload_sessions(
    source: &str,
    events: Vec<Envelope>,
    existing_status: Option<&str>,
) -> Vec<Value> {
    let repeat = existing_status.is_some();
    let server = MockServer::start().await;
    let storage = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/version"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/project/register"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"project":{"id":"project"}})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/logs3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .mount(&server)
        .await;
    let storage_url = storage.uri();
    if let Some(status) = existing_status {
        Mock::given(method("POST"))
            .and(path("/attachment"))
            .respond_with(ResponseTemplate::new(409).set_body_json(json!({
                "Code":"HTTPError","Message":"Attachment key already exists"
            })))
            .with_priority(2)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/attachment"))
            .and(header("authorization", "Bearer test-key"))
            .and(query_param("content_type", "image/png"))
            .and(query_param("org_id", "org"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "status":{"upload_status":status},
                "contentLength":11,
                "downloadUrl":format!("{storage_url}/download"),
                "embedUrl":format!("{storage_url}/embed")
            })))
            .expect(1)
            .mount(&server)
            .await;
    }
    Mock::given(method("POST"))
        .and(path("/attachment"))
        .respond_with(move |request: &wiremock::Request| {
            let metadata: Value = serde_json::from_slice(&request.body).unwrap();
            ResponseTemplate::new(200).set_body_json(json!({"signedUrl":format!("{storage_url}/bytes/{}",metadata["key"].as_str().unwrap()),"headers":{}}))
        })
        .with_priority(1)
        .up_to_n_times(if repeat { 1 } else { u64::MAX })
        .mount(&server).await;
    Mock::given(method("POST"))
        .and(path("/attachment/status"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path_regex("^/bytes/"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&storage)
        .await;
    let tmp = tempfile::tempdir().unwrap();
    let session = SessionStorage::at(&tmp.path().join("attachments.sqlite"))
        .await
        .unwrap();
    session.register(&Default::default()).await.unwrap();
    let mut translator = Registry::default_agents().create(source, "attachments");
    let ctx = SessionCtx {
        session_id: "attachments".into(),
        config: None,
    };
    for (i, event) in events.iter().enumerate() {
        let input = i as u64 + 1;
        let mut ops = translator.handle(event, &ctx).unwrap();
        while let Some(more) = translator.drain_pending(&ctx).unwrap() {
            ops.extend(more);
        }
        session.translated(input, ops).await.unwrap();
    }
    let input = events.len() as u64 + 1;
    let mut ops = translator.finalize(&ctx).unwrap();
    while let Some(more) = translator.drain_pending(&ctx).unwrap() {
        ops.extend(more);
    }
    session.translated(input, ops).await.unwrap();
    let mut sink = BraintrustSinkFactory::new(BraintrustSinkConfig::default())
        .create("attachments", source)
        .unwrap();
    let config: SessionConfig = serde_json::from_value(json!({"auth":{"token":"test-key","org_id":"org","api_url":server.uri(),"app_url":server.uri()},"destination":{"type":"project_logs","project_name":"attachments"}})).unwrap();
    sink.configure(&config);
    for record in session
        .read_after(0, usize::MAX, std::time::Duration::MAX)
        .await
        .unwrap()
    {
        assert!(record.op.row().attachments.is_empty());
        sink.emit_shared(&[record.op]).await.unwrap();
    }
    sink.flush().await.unwrap();
    if repeat {
        let mut other = BraintrustSinkFactory::new(BraintrustSinkConfig::default())
            .create("another-session", source)
            .unwrap();
        other.configure(&config);
        for mut op in session.stored().await {
            let row = op.row_mut();
            row.span_id = format!("second-{}", row.span_id);
            row.root_span_id = format!("second-{}", row.root_span_id);
            for parent in &mut row.parent_span_ids {
                *parent = format!("second-{parent}");
            }
            if let Err(error) = other.emit(&[op]).await {
                assert_eq!(existing_status, Some("uploading"), "{error:#}");
                assert!(
                    error.to_string().contains("upload still in progress"),
                    "{error:#}"
                );
                return Vec::new();
            }
        }
        other.flush().await.unwrap();
        assert_eq!(existing_status, Some("done"));
    }
    let uploaded: Vec<_> = storage
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|request| request.method == "PUT")
        .collect();
    assert!(!uploaded.is_empty(), "{source} uploaded no attachments");
    let requests = server.received_requests().await.unwrap();
    for request in &uploaded {
        let key = request.url.path().rsplit('/').next().unwrap();
        let metadata = requests
            .iter()
            .filter(|request| request.url.path() == "/attachment")
            .map(|request| serde_json::from_slice::<Value>(&request.body).unwrap())
            .find(|metadata| metadata["key"] == key)
            .unwrap();
        let expected: &[u8] = match metadata["content_type"].as_str().unwrap() {
            "image/png" => b"image bytes",
            "application/pdf" => {
                assert_eq!(metadata["filename"], "document.pdf");
                b"pdf bytes"
            }
            mime => panic!("unexpected attachment MIME type: {mime}"),
        };
        assert_eq!(request.body.as_slice(), expected);
        assert!(!request.headers.contains_key("authorization"));
    }

    server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.url.path() == "/logs3")
        .flat_map(|r| {
            serde_json::from_slice::<Value>(&r.body).unwrap()["rows"]
                .as_array()
                .unwrap()
                .clone()
        })
        .collect()
}

#[tokio::test]
async fn pi_uploads_prompt_context_and_tool_images() {
    let image = json!({"type":"image","mimeType":"image/png","data":"aW1hZ2UgYnl0ZXM="});
    let rows = upload(
        "pi",
        vec![
            event(
                "pi",
                "before_agent_start",
                1,
                json!({"prompt":"describe","images":[image.clone()]}),
            ),
            event(
                "pi",
                "context",
                2,
                json!({"messages":[{"role":"user","content":[image.clone()]}]}),
            ),
            event(
                "pi",
                "message_end",
                3,
                json!({"message":{"role":"assistant","content":[{"type":"text","text":"read"}]}}),
            ),
            event(
                "pi",
                "tool_execution_start",
                4,
                json!({"toolCallId":"read","toolName":"read","args":{}}),
            ),
            event(
                "pi",
                "tool_execution_end",
                5,
                json!({"toolCallId":"read","toolName":"read","result":{"content":[image]}}),
            ),
            event("pi", "agent_end", 6, json!({})),
        ],
    )
    .await;
    for (kind, field) in [("task", "input"), ("llm", "input"), ("tool", "output")] {
        assert!(
            rows.iter()
                .any(|row| row["span_attributes"]["type"] == kind
                    && reference(&row[field], "image/png")),
            "missing {kind} {field}: {rows:?}"
        );
    }
}

#[tokio::test]
async fn codex_uploads_prompt_files_and_json_tool_images() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("rollout.jsonl");
    let records = [
        json!({"type":"event_msg","payload":{"type":"task_started","turn_id":"turn"}}),
        json!({"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"describe"},{"type":"input_file","filename":"document.pdf","file_data":"data:application/pdf;base64,cGRmIGJ5dGVz"}]}}),
        json!({"type":"response_item","payload":{"type":"function_call","call_id":"read","name":"read","arguments":"{}"}}),
        json!({"type":"event_msg","payload":{"type":"token_count","info":{"last_token_usage":{"input_tokens":1,"output_tokens":1}}}}),
        json!({"type":"response_item","payload":{"type":"function_call_output","call_id":"read","output":json!([{"type":"input_image","image_url":"data:image/png;base64,aW1hZ2UgYnl0ZXM="}]).to_string()}}),
        json!({"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}}),
        json!({"type":"event_msg","payload":{"type":"task_complete","turn_id":"turn"}}),
    ];
    std::fs::write(
        &path,
        records
            .into_iter()
            .enumerate()
            .map(|(i, mut record)| {
                record["timestamp"] = json!(format!("2026-01-01T00:00:0{}Z", i + 1));
                format!("{record}\n")
            })
            .collect::<String>(),
    )
    .unwrap();
    let fixture = super::translation::tests::SourceFixture::new("codex").await;
    let session = &fixture.options.storage;
    let mut subscriber = session.subscribe(&Default::default()).await.unwrap();
    let through = fixture
        .write(
            &event("codex", "SessionStart", 0, json!({"transcript_path":path})),
            true,
        )
        .await;
    fixture.process(through).await;
    let state = String::from_utf8(session.continuation().await.unwrap().unwrap()).unwrap();
    assert!(state.contains("_bt_attachment"));
    let mut found = false;
    while let Some(record) = subscriber.live.try_recv() {
        assert!(record.op.row().attachments.is_empty());
        if record.op.row().span_type == crate::translate::SpanType::Llm {
            let ready = record.op.for_send().await.unwrap();
            found |= ready
                .row()
                .attachments
                .iter()
                .any(|a| a.data == b"pdf bytes");
        }
    }
    assert!(found);
    fixture.source.shutdown().await;
    let rows = upload(
        "codex",
        vec![event(
            "codex",
            "SessionStart",
            0,
            json!({"transcript_path":path}),
        )],
    )
    .await;
    for kind in ["task", "llm"] {
        assert!(
            rows.iter().any(|row| row["span_attributes"]["type"] == kind
                && reference(&row["input"], "application/pdf")),
            "missing {kind} PDF: {rows:?}"
        );
    }
    assert!(
        rows.iter()
            .any(|row| row["span_attributes"]["type"] == "tool"
                && reference(&row["output"], "image/png")),
        "missing tool image: {rows:?}"
    );
    assert!(
        rows.iter()
            .any(|row| row["span_attributes"]["type"] == "llm"
                && reference(&row["input"], "image/png")),
        "missing tool image in model history: {rows:?}"
    );
}

#[tokio::test]
async fn claude_uploads_prompt_documents_and_tool_images() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("transcript.jsonl");
    let records = [
        json!({"type":"user","uuid":"user","promptId":"prompt","message":{"role":"user","content":[{"type":"text","text":"describe"},{"type":"document","title":"document.pdf","source":{"type":"base64","media_type":"application/pdf","data":"cGRmIGJ5dGVz"}}]}}),
        json!({"type":"assistant","uuid":"assistant","requestId":"r1","message":{"id":"m1","role":"assistant","model":"claude","content":[{"type":"tool_use","id":"read","name":"Read","input":{}}],"usage":{"input_tokens":1,"output_tokens":1}}}),
        json!({"type":"user","uuid":"result","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"read","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"aW1hZ2UgYnl0ZXM="}}]}]}}),
        json!({"type":"assistant","uuid":"answer","requestId":"r2","message":{"id":"m2","role":"assistant","model":"claude","content":[{"type":"text","text":"done"}],"usage":{"input_tokens":1,"output_tokens":1}}}),
    ];
    std::fs::write(
        &path,
        records
            .into_iter()
            .enumerate()
            .map(|(i, mut record)| {
                record["timestamp"] = json!(format!("1970-01-01T00:00:00.00{}Z", i + 3));
                format!("{record}\n")
            })
            .collect::<String>(),
    )
    .unwrap();
    let rows = upload(
        "claude-code",
        vec![
            event("claude-code", "SessionStart", 1, json!({})),
            event(
                "claude-code",
                "UserPromptSubmit",
                2,
                json!({"prompt":"describe","prompt_id":"prompt"}),
            ),
            event("claude-code", "PreToolUse", 4, json!({"tool_name":"Read","tool_use_id":"read","tool_input":{}})),
            event("claude-code", "PostToolUse", 5, json!({"tool_name":"Read","tool_use_id":"read","tool_response":{"type":"image","file":{"type":"image/png","base64":"aW1hZ2UgYnl0ZXM="}}})),
            // The first turn's transcript arrives after another turn has started.
            event("claude-code", "UserPromptSubmit", 7, json!({"prompt":"follow-up","prompt_id":"follow-up"})),
            event("claude-code", "Stop", 10, json!({"transcript_path":path})),
        ],
    )
    .await;
    // A late attachment can arrive as a separate merge with no span attributes.
    let has_reference = |attribute: &str, value: &str, field: &str, mime: &str| {
        rows.iter()
            .filter(|row| row["span_attributes"][attribute] == value)
            .any(|span| {
                rows.iter()
                    .any(|row| row["span_id"] == span["span_id"] && reference(&row[field], mime))
            })
    };
    for kind in ["task", "llm"] {
        assert!(
            has_reference("type", kind, "input", "application/pdf"),
            "missing {kind} PDF: {rows:?}"
        );
    }
    assert!(has_reference("name", "Turn 1", "input", "application/pdf"));
    assert!(!has_reference("name", "Turn 2", "input", "application/pdf"));
    assert!(
        has_reference("type", "tool", "output", "image/png"),
        "missing tool image: {rows:?}"
    );
}

fn image_session() -> Vec<Envelope> {
    vec![
        event(
            "pi",
            "before_agent_start",
            1,
            json!({
                "prompt":"describe","images":[{"type":"image","mimeType":"image/png","data":"aW1hZ2UgYnl0ZXM="}]
            }),
        ),
        event("pi", "agent_end", 2, json!({})),
    ]
}

#[tokio::test]
async fn repeated_image_does_not_block_a_fresh_sink() {
    let rows = upload_sessions("pi", image_session(), Some("done")).await;
    let mut second = rows.iter().filter(|row| {
        row["span_id"]
            .as_str()
            .is_some_and(|id| id.starts_with("second-"))
    });
    assert!(second
        .clone()
        .any(|row| reference(&row["input"], "image/png")));
    assert!(second.any(|row| row["metrics"]["end"].is_number()));
}

#[tokio::test]
async fn reserved_key_without_completed_upload_is_not_reused() {
    assert!(upload_sessions("pi", image_session(), Some("uploading"))
        .await
        .is_empty());
}
