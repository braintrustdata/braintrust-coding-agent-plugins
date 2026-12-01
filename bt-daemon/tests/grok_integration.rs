//! Live Grok CLI compatibility test using the packaged hooks and mock backends.
#![cfg(all(unix, feature = "cli"))]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "Integration test assertions"
)]

mod support;

use serde_json::Value;
use std::path::PathBuf;
use support::agent_process::{command, AgentTestWorld};
use support::agents::AgentOutput;
use support::inference::{MockReply, OpenAiMock, OpenAiTurn};
use support::server::TestServer;

const PROMPT: &str = "Reply with the Grok tracing smoke marker.";
const ANSWER: &str = "Grok tracing smoke passed.";

#[tokio::test]
#[ignore = "requires a real Grok binary and the built tracing plugin"]
async fn grok_session_emits_traces() {
    let binary = std::env::var_os("GROK_BIN").expect("set GROK_BIN");
    let version = std::env::var("GROK_TEST_VERSION").expect("set GROK_TEST_VERSION");
    let plugin =
        PathBuf::from(std::env::var_os("GROK_TEST_PLUGIN_DIR").expect("set GROK_TEST_PLUGIN_DIR"))
            .canonicalize()
            .expect("locate built Grok plugin");
    let trace_source = match version.split('.').next() {
        Some("1") => "session_transcript",
        Some("2") => "hook",
        _ => panic!("unsupported Grok test version {version}"),
    };
    let world = AgentTestWorld::start().await;
    assert!(world.uses_mock_inference() && world.uses_mock_ingest());
    let inference = OpenAiMock::new(|_, _| MockReply::response(OpenAiTurn::text(ANSWER)));
    let server = TestServer::start(inference.grok_router()).await;
    let endpoint = format!("{}/v1", server.uri());
    let home = world.temp_path("home");
    std::fs::create_dir(&home).expect("create isolated Grok home");
    let workspace = world.workspace();
    let grok = || {
        let mut process = command(&binary);
        process
            .env_clear()
            .current_dir(&workspace)
            .env("HOME", &home)
            .env("XAI_API_KEY", "mock-inference-key")
            .env("GROK_XAI_API_BASE_URL", &endpoint)
            .env("GROK_MODELS_BASE_URL", &endpoint);
        world.configure(&mut process);
        process
    };
    let reported = world.output(grok().arg("--version")).await;
    let reported_stdout = String::from_utf8_lossy(&reported.stdout);
    eprintln!("{reported_stdout}");
    assert!(reported.status.success());
    assert_eq!(
        reported_stdout.split_whitespace().nth(1),
        Some(version.as_str())
    );

    AgentOutput::from(
        world
            .output(
                grok()
                    .args(["plugin", "install"])
                    .arg(plugin)
                    .arg("--trust"),
            )
            .await,
    )
    .assert_success();
    AgentOutput::from(
        world
            .output(grok().args(["plugin", "enable", "trace-grok"]))
            .await,
    )
    .assert_success();
    let session = AgentOutput::from(
        world
            .output(grok().args(["-m", "grok-4.1-fast", "--no-memory", "-p", PROMPT]))
            .await,
    );
    session.assert_success();
    session.assert_contains(ANSWER);

    let rows = world
        .wait_for_trace_rows_matching(|rows| completed_trace(rows, trace_source))
        .await;
    assert_eq!(
        rows.iter()
            .any(|row| row["span_attributes"]["type"] == "llm"),
        trace_source == "session_transcript"
    );
}

fn completed_trace(rows: &[Value], trace_source: &str) -> bool {
    let Some(root) = rows.iter().find(|row| {
        row["metadata"]["source"] == "grok"
            && row["metadata"]["trace_source"] == trace_source
            && row["span_id"] == row["root_span_id"]
    }) else {
        return false;
    };
    let Some(turn) = rows.iter().find(|row| {
        row["span_attributes"]["name"]
            .as_str()
            .is_some_and(|name| name.starts_with("Turn "))
            && row["input"]
                .as_str()
                .is_some_and(|input| input.contains(PROMPT))
            && row["span_parents"]
                .as_array()
                .is_some_and(|parents| parents == &[root["span_id"].clone()])
    }) else {
        return false;
    };
    let turn_end = rows.iter().find_map(|row| {
        (row["span_id"] == turn["span_id"] && row["output"].to_string().contains(ANSWER))
            .then(|| row["metrics"]["end"].as_f64())
            .flatten()
    });
    turn_end.is_some_and(|end| {
        rows.iter().any(|row| {
            row["span_id"] == root["span_id"]
                && row["metrics"]["end"]
                    .as_f64()
                    .is_some_and(|root_end| root_end >= end)
        })
    })
}
