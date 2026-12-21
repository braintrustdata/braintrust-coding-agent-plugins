use anyhow::Result;
use async_trait::async_trait;
use bt_daemon::wire::{AuthSelection, BackendAuth};
use bt_daemon::{
    run_trace_with_matches, AuthLease, AuthResolveReason, HostRouteSelection, OutputFormat,
    RouteRequirements, RunHookCommand, TraceArgs, TraceHostContext, TraceHostServices,
};
use clap::Parser;
use serde_json::{json, Value};
use std::sync::Arc;
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[derive(Parser)]
struct Cli {
    #[arg(long, global = true)]
    json: bool,
    #[command(flatten)]
    trace: TraceArgs,
}

struct Host {
    api_url: String,
}

#[async_trait]
impl TraceHostServices for Host {
    async fn resolve_route(&self, requirements: RouteRequirements) -> Result<HostRouteSelection> {
        assert!(requirements.destination_required && requirements.interactive_auth);
        Ok(HostRouteSelection {
            project_name: Some("atif-demo".to_owned()),
            ..Default::default()
        })
    }
    async fn resolve_auth(
        &self,
        selection: &AuthSelection,
        _: AuthResolveReason,
    ) -> Result<AuthLease> {
        Ok(AuthLease {
            auth: BackendAuth {
                token: "fixture-token".to_owned(),
                org_name: Some("fixture-org".to_owned()),
                api_url: Some(self.api_url.clone()),
                ..Default::default()
            },
            selection: selection.clone(),
            expires_at_ms: None,
        })
    }
}

fn context(services: impl TraceHostServices + 'static) -> TraceHostContext {
    TraceHostContext {
        command: RunHookCommand {
            program: "bt".into(),
            args: vec!["trace".into()],
        },
        version: "test".into(),
        verbose: false,
        output_format: OutputFormat::Json,
        services: Arc::new(services),
    }
}

#[tokio::test]
async fn imports_and_replays_through_the_mounted_trace_command() -> Result<()> {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/project"))
        .and(query_param("project_name", "atif-demo"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "objects": [{"id": "6df85ccf-6011-40e7-882a-571ad890b0e3", "name": "atif-demo",
                         "org_id": "69915678-0219-46e4-ab87-873c3dad304f"}]
        })))
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/logs3"))
        .and(header("authorization", "Bearer fixture-token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .mount(&server)
        .await;

    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/trajectory.atif.jsonl"
    );
    let shuffled = tempfile::NamedTempFile::new()?;
    let mut lines: Vec<_> = std::fs::read_to_string(fixture)?
        .lines()
        .map(str::to_owned)
        .collect();
    lines[1..].reverse();
    std::fs::write(shuffled.path(), lines.join("\n"))?;
    for file in [fixture, shuffled.path().to_str().unwrap()] {
        let cli = Cli::try_parse_from(["trace", "import", "atif", file])?;
        run_trace_with_matches(
            cli.trace,
            context(Host {
                api_url: server.uri(),
            }),
            None,
        )
        .await?;
    }

    let requests = server.received_requests().await.unwrap();
    let uploads: Vec<Value> = requests
        .iter()
        .filter(|req| req.url.path() == "/logs3")
        .map(|req| serde_json::from_slice(&req.body).unwrap())
        .collect();
    assert_eq!(uploads.len(), 2);
    assert_eq!(uploads[0], uploads[1]);
    let rows = uploads[0]["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 11);
    for row in rows {
        assert_eq!(row["project_id"], "6df85ccf-6011-40e7-882a-571ad890b0e3");
        assert_eq!(row["log_id"], "g");
    }
    let trajectory = |id: &str| {
        rows.iter()
            .find(|row| {
                let metadata = &row["metadata"]["atif"];
                metadata["trajectory_id"] == id && metadata.get("step_id").is_none()
            })
            .unwrap()
    };
    let step = |id: &str, number: u64| {
        rows.iter()
            .find(|row| {
                let metadata = &row["metadata"]["atif"];
                metadata["trajectory_id"] == id
                    && metadata["step_id"] == number
                    && metadata.get("action_id").is_none()
            })
            .unwrap()
    };
    let action = |id: &str| {
        rows.iter()
            .find(|row| row["metadata"]["atif"]["action_id"] == id)
            .unwrap()
    };
    let main = trajectory("main");
    assert_eq!(main["input"], "Read the fixture.");
    assert_eq!(main["output"], "The fixture was read.");
    assert!(main["metrics"].get("tokens").is_none());
    assert_eq!(
        main["metadata"]["atif"]["final_metrics"]["total_input_tokens"],
        35
    );
    assert!(trajectory("retry").get("output").is_none());
    assert_eq!(
        trajectory("helper")["span_parents"],
        json!([action("inspect")["span_id"]])
    );
    assert_eq!(trajectory("helper")["root_span_id"], main["span_id"]);
    assert_eq!(step("main", 2)["metrics"]["tokens"], 26);
    assert_eq!(step("main", 2)["metrics"]["prompt_cached_tokens"], 8);
    assert_eq!(step("main", 2)["metrics"]["completion_reasoning_tokens"], 2);
    assert_eq!(
        step("main", 2)["output"][0]["message"]["tool_calls"][1]["id"],
        "inspect"
    );
    assert_eq!(
        step("main", 3)["input"],
        json!([
            {
                "role": "assistant",
                "content": "Reading it.",
                "tool_calls": [
                    {"id": "read", "type": "function", "function": {"name": "read_file", "arguments": r#"{"path":"fixture.txt"}"#}},
                    {"id": "inspect", "type": "function", "function": {"name": "inspect_file", "arguments": r#"{"path":"fixture.txt"}"#}}
                ]
            },
            {"role": "tool", "tool_call_id": "read", "content": "fixture contents"},
            {"role": "tool", "tool_call_id": "inspect", "content": "inspection complete"}
        ])
    );
    assert_eq!(action("read")["output"], "fixture contents");
    assert_eq!(action("read")["created"], "2026-01-01T00:00:03Z");
    assert_eq!(action("read")["metrics"]["end"], 1767225605.0);
    Ok(())
}

#[tokio::test]
async fn dry_run_never_resolves_auth_or_project() -> Result<()> {
    struct Offline;
    #[async_trait]
    impl TraceHostServices for Offline {
        async fn resolve_route(&self, _: RouteRequirements) -> Result<HostRouteSelection> {
            panic!("dry run resolved the project")
        }
        async fn resolve_auth(&self, _: &AuthSelection, _: AuthResolveReason) -> Result<AuthLease> {
            panic!("dry run resolved auth")
        }
    }
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/trajectory.atif.jsonl"
    );
    let cli = Cli::try_parse_from(["trace", "import", "--json", "atif", fixture, "--dry-run"])?;
    run_trace_with_matches(cli.trace, context(Offline), None).await?;
    let conflict = Cli::try_parse_from(["trace", "import", "--tag", "ci", "atif", fixture])?;
    let error = run_trace_with_matches(conflict.trace, context(Offline), None)
        .await
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("--tag is only supported for coding-agent session imports"));
    Ok(())
}

#[test]
fn atif_import_preserves_session_arguments() {
    for args in [
        vec!["trace", "import", "atif"],
        vec!["trace", "import", "atif", "trajectory.jsonl", "--attach"],
        vec!["trace", "import", "file", "trajectory.jsonl"],
        vec![
            "trace",
            "import",
            "atif",
            "trajectory.jsonl",
            "--format",
            "atif",
        ],
        vec!["trace", "import", "codex"],
    ] {
        assert!(Cli::try_parse_from(args.clone()).is_err(), "{args:?}");
    }
    assert!(Cli::try_parse_from(["trace", "import", "codex", "session", "--attach"]).is_ok());
    assert!(Cli::try_parse_from(["trace", "import", "codex", "--all"]).is_ok());
}
