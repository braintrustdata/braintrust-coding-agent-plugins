#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "Integration test assertions and fixtures fail immediately on unexpected values."
)]
#![allow(
    clippy::disallowed_methods,
    reason = "Test fixtures intentionally launch raw children."
)]

#[path = "support/span_identity.rs"]
mod span_identity;

use braintrust_sdk_rust::{SpanComponents, SpanObjectType};
use bt_daemon::wire::{BackendAuth, Envelope, SessionRoute, TraceDestination};
use bt_daemon::{AgentTranslator, Registry, SessionCtx, SpanOp, SpanType};
use serde_json::json;
use span_identity::{assert_merges_preserve_insert_identity, assert_turn_lineage, IdentityLedger};
use std::path::{Path, PathBuf};

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/grok/transcript")
        .join(name)
}

fn envelope(updates_through: u64, events_through: u64) -> Envelope {
    Envelope {
        source: "grok".into(),
        source_version: Some("1.0.13".into()),
        plugin_version: Some("0.1.0".into()),
        session_id: "grok-session".into(),
        event: "Wake".into(),
        ts_ms: 1_600,
        managed_run_id: None,
        capture: None,
        payload: json!({
            "cwd": "/repo",
            "workspaceRoot": "/repo",
            "transcriptPath": "/native/session/chat_history.jsonl",
            "_bt_grok_transcript_mirrors": {
                "updates": {
                    "mirror": fixture("updates.jsonl"),
                    "through": updates_through
                },
                "events": {
                    "mirror": fixture("events.jsonl"),
                    "through": events_through
                },
                "system_prompt": {
                    "mirror": fixture("system_prompt.txt"),
                    "through": std::fs::metadata(fixture("system_prompt.txt")).unwrap().len()
                }
            }
        }),
        route: None,
        config: None,
    }
}

fn ctx() -> SessionCtx {
    SessionCtx {
        session_id: "grok-session".into(),
        config: None,
    }
}
fn expected_username() -> String {
    std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_default()
}

fn point_at(event: &mut Envelope, updates: &Path, events: &Path) {
    event.payload["_bt_grok_transcript_mirrors"]["updates"]["mirror"] = json!(updates);
    event.payload["_bt_grok_transcript_mirrors"]["updates"]["through"] =
        json!(std::fs::metadata(updates).unwrap().len());
    event.payload["_bt_grok_transcript_mirrors"]["events"]["mirror"] = json!(events);
    event.payload["_bt_grok_transcript_mirrors"]["events"]["through"] =
        json!(std::fs::metadata(events).unwrap().len());
}

thread_local! {
    /// One ledger per test (each `#[test]` runs on its own thread), so a merge
    /// emitted by a later hook is still checked against the batch that inserted
    /// the span.
    static LEDGER: std::cell::RefCell<IdentityLedger> =
        std::cell::RefCell::new(IdentityLedger::default());
}

fn check_identity(ops: &[SpanOp]) {
    LEDGER.with(|ledger| ledger.borrow_mut().check(ops));
}

/// Handle one event and assert every merge it emits still carries the parent
/// identity its insert used.
fn handle(translator: &mut dyn AgentTranslator, event: &Envelope) -> Vec<SpanOp> {
    let ops = translator.handle(event, &ctx()).unwrap();
    check_identity(&ops);
    ops
}

fn drain(translator: &mut dyn AgentTranslator) -> Vec<SpanOp> {
    let mut ops = Vec::new();
    while let Some(batch) = translator.drain_pending(&ctx()).unwrap() {
        check_identity(&batch);
        ops.extend(batch);
    }
    ops
}

#[test]
fn unified_grok_uses_native_hooks_after_the_transcript_layout_is_known() {
    let hooks = [
        (
            "user_prompt_submit",
            json!({"promptId":"prompt-1", "prompt":"check the shell"}),
        ),
        (
            "pre_tool_use",
            json!({"toolUseId":"call-1", "toolName":"run_terminal_command", "toolInput":{"command":"false"}}),
        ),
        (
            "post_tool_use",
            json!({"toolUseId":"call-1", "toolName":"run_terminal_command", "toolResult":{"type":"Bash", "exit_code":1}}),
        ),
        (
            "stop",
            json!({"promptId":"prompt-1", "reason":"end_turn", "lastAssistantMessage":"The shell command failed."}),
        ),
        ("session_end", json!({"reason":"shutdown"})),
        ("stop", json!({"reason":"shutdown"})),
    ];
    let mut translator = Registry::default_agents().create("grok", "unified-session");
    let mut ops = Vec::new();
    for (index, (name, payload)) in hooks.into_iter().enumerate() {
        let event = unified_hook(name, 1000 + index as i64, payload);
        let batch = handle(translator.as_mut(), &event);
        if index == 0 || index == 5 {
            assert!(batch.is_empty());
        }
        ops.extend(batch);
    }
    let inserts: Vec<_> = ops
        .iter()
        .filter_map(|op| match op {
            SpanOp::Insert(row) => Some(row),
            SpanOp::Merge(_) => None,
        })
        .collect();
    assert_eq!(inserts.len(), 3);
    let root = inserts[0];
    assert_eq!(root.name, "Grok Build TUI");
    assert_eq!(root.metadata.as_ref().unwrap()["source"], "grok");
    let turn = inserts[1];
    assert_eq!(turn.start_ms, Some(1000));
    assert_eq!(turn.input, Some(json!("check the shell")));
    let tool = inserts[2];
    assert_eq!(tool.parent_span_ids, vec![turn.span_id.clone()]);
    assert!(ops.iter().any(|op| matches!(op, SpanOp::Merge(row)
        if row.span_id == tool.span_id && row.error.as_deref() == Some("Command exited with status 1"))));
    assert!(ops.iter().any(|op| matches!(op, SpanOp::Merge(row)
        if row.span_id == turn.span_id && row.end_ms == Some(1003)
            && row.output == Some(json!([{"type":"text", "text":"The shell command failed."}])))));
    assert!(ops.iter().any(|op| matches!(op, SpanOp::Merge(row)
        if row.span_id == root.span_id && row.end_ms == Some(1004))));
}

fn unified_hook(name: &str, ts_ms: i64, mut payload: serde_json::Value) -> Envelope {
    // The first prompt arrives before the CLI creates the transcript. Later
    // hooks carry both spellings of its path.
    if name != "user_prompt_submit" {
        let path = "/grok/agent-host/projects/work/agent-transcripts/unified-session/unified-session.jsonl";
        payload["transcriptPath"] = json!(path);
        payload["transcript_path"] = json!(path);
    }
    Envelope {
        event: name.into(),
        session_id: "unified-session".into(),
        ts_ms,
        payload,
        ..envelope(0, 0)
    }
}

#[test]
fn unified_grok_finalizes_at_the_last_reply_without_session_end() {
    let mut translator = Registry::default_agents().create("grok", "unified-session");
    let prompt = unified_hook(
        "user_prompt_submit",
        1000,
        json!({"promptId":"first", "prompt":"hello"}),
    );
    assert!(handle(translator.as_mut(), &prompt).is_empty());
    let stop = unified_hook(
        "stop",
        5000,
        json!({"reason":"end_turn", "lastAssistantMessage":"Hi"}),
    );
    let ops = handle(translator.as_mut(), &stop);
    let root = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.span_id == row.root_span_id => Some(row),
            _ => None,
        })
        .unwrap();
    assert_eq!(root.start_ms, Some(1000));
    assert!(ops.iter().any(|op| matches!(op, SpanOp::Merge(row)
        if row.output == Some(json!([{"type":"text", "text":"Hi"}])) && row.end_ms == Some(5000))));
    let final_ops = translator.finalize(&ctx()).unwrap();
    assert!(matches!(final_ops.as_slice(), [SpanOp::Merge(row)]
        if row.span_id == root.span_id && row.end_ms == Some(5000)));
}

#[test]
fn unified_grok_handles_null_and_missing_prompt_and_tool_fields() {
    let mut translator = Registry::default_agents().create("grok", "unified-session");
    for (index, input) in [json!({"promptId":null, "prompt":null}), json!({})]
        .into_iter()
        .enumerate()
    {
        let ts_ms = 1000 + index as i64 * 100;
        let prompt = handle(
            translator.as_mut(),
            &unified_hook("user_prompt_submit", ts_ms, input),
        );
        let pre = handle(
            translator.as_mut(),
            &unified_hook(
                "pre_tool_use",
                ts_ms + 1,
                json!({"toolUseId":null, "toolName":"unknown tool"}),
            ),
        );
        let turn = prompt
            .iter()
            .chain(&pre)
            .find_map(|op| match op {
                SpanOp::Insert(row) if row.is_turn => Some(row),
                _ => None,
            })
            .unwrap();
        assert_eq!(turn.start_ms, Some(ts_ms));
        assert!(turn.input.is_none());
        assert!(pre
            .iter()
            .all(|op| !matches!(op, SpanOp::Insert(row) if row.span_type == SpanType::Tool)));
        let post = handle(
            translator.as_mut(),
            &unified_hook(
                "post_tool_use",
                ts_ms + 2,
                json!({"toolUseId":format!("call-{index}"), "toolName":null, "toolResult":{"text":"tool result"}}),
            ),
        );
        assert!(post.iter().any(|op| matches!(op, SpanOp::Insert(row)
            if row.span_type == SpanType::Tool && row.name == "Tool" && row.parent_span_ids == [turn.span_id.clone()])));
        let stop = handle(
            translator.as_mut(),
            &unified_hook(
                "stop",
                ts_ms + 3,
                json!({"promptId":"reported-only-at-stop", "reason":"end_turn"}),
            ),
        );
        assert!(stop.iter().any(|op| matches!(op, SpanOp::Merge(row)
            if row.span_id == turn.span_id && row.end_ms == Some(ts_ms + 3))));
    }
}

#[test]
fn grok_spans_under_a_turn_carry_its_turn_span_id() {
    let updates = std::fs::metadata(fixture("updates.jsonl")).unwrap().len();
    let events = std::fs::metadata(fixture("events.jsonl")).unwrap().len();
    let mut translator = Registry::default_agents().create("grok", "grok-session");
    let ops = translator
        .handle(&envelope(updates, events), &ctx())
        .unwrap();
    assert!(assert_turn_lineage(&ops, |row| row.name.starts_with("Turn ")) >= 3);
}

#[test]
fn grok_transcript_builds_turn_llm_and_tool_spans_with_aggregate_usage() {
    let updates = std::fs::metadata(fixture("updates.jsonl")).unwrap().len();
    let events = std::fs::metadata(fixture("events.jsonl")).unwrap().len();
    let registry = Registry::default_agents();
    assert!(registry.sources().contains(&"grok".to_string()));
    let mut translator = registry.create("grok", "grok-session");
    let ops = translator
        .handle(&envelope(updates, events), &ctx())
        .unwrap();

    let inserts: Vec<_> = ops
        .iter()
        .filter_map(|op| match op {
            SpanOp::Insert(row) => Some(row),
            _ => None,
        })
        .collect();
    assert_eq!(inserts.len(), 5);
    let root = inserts.iter().find(|row| row.name == "Grok").unwrap();
    assert_eq!(root.span_type, SpanType::Task);
    assert_eq!(
        root.metadata.as_ref().unwrap()["trace_source"],
        "session_transcript"
    );

    let turn = inserts.iter().find(|row| row.name == "Turn 1").unwrap();
    assert_eq!(turn.input, Some(json!("inspect the fixture")));
    assert_eq!(turn.parent_span_ids, vec![root.span_id.clone()]);

    let llms: Vec<_> = inserts
        .iter()
        .filter(|row| row.span_type == SpanType::Llm)
        .collect();
    assert_eq!(llms.len(), 2);
    assert_eq!(llms[0].name, "grok-4.6-build call 1");
    assert_eq!(llms[1].name, "grok-4.6-build call 2");
    assert!(llms
        .iter()
        .all(|row| row.parent_span_ids == vec![turn.span_id.clone()]));
    let system_prompt = std::fs::read_to_string(fixture("system_prompt.txt")).unwrap();
    assert_eq!(
        llms[0].input,
        Some(json!([
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": "inspect the fixture"}
        ]))
    );
    assert!(llms[1].input.is_none());
    assert!(llms.iter().all(|row| {
        row.metadata.as_ref().is_some_and(|metadata| {
            metadata["trace_source"] == "session_transcript"
                && metadata["input_unavailable"] == true
                && metadata["boundary_source"] == "streamStartMs"
        })
    }));
    assert_eq!(
        llms[0].metadata.as_ref().unwrap()["system_prompt_included"],
        true
    );
    assert_eq!(
        llms[0].metadata.as_ref().unwrap()["user_message_included"],
        true
    );
    assert_eq!(
        llms[0].metadata.as_ref().unwrap()["input_scope"],
        "system_and_user"
    );
    assert!(llms[1]
        .metadata
        .as_ref()
        .unwrap()
        .get("system_prompt_included")
        .is_none());
    let first_llm_close = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == llms[0].span_id && row.output.is_some() => {
                Some(row)
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(
        first_llm_close.output,
        Some(json!([{
            "role": "assistant",
            "content": "Reading the fixture.",
            "reasoning": [{
                "id": "reasoning",
                "content": "I will read it."
            }]
        }]))
    );

    let tool = inserts
        .iter()
        .find(|row| row.span_type == SpanType::Tool)
        .unwrap();
    assert_eq!(tool.name, "read_file");
    assert_eq!(tool.input, Some(json!({"path": "fixture.txt"})));
    assert_eq!(tool.parent_span_ids, vec![turn.span_id.clone()]);

    let tool_merges: Vec<_> = ops
        .iter()
        .filter_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == tool.span_id => Some(row),
            _ => None,
        })
        .collect();
    assert_eq!(tool_merges.len(), 2);
    assert_eq!(tool_merges[0].output, Some(json!("fixture contents")));
    assert_eq!(
        tool_merges[1].metadata.as_ref().unwrap()["duration_ms"],
        100
    );

    let turn_merge = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == turn.span_id => Some(row),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        turn_merge.output,
        Some(json!([
            {"type": "text", "text": "Reading the fixture."},
            {"type": "text", "text": "Done."}
        ]))
    );
    let metrics = turn_merge.metrics.as_ref().unwrap();
    assert_eq!(metrics["prompt_tokens"], 100);
    assert_eq!(metrics["completion_tokens"], 20);
    assert_eq!(metrics["prompt_cached_tokens"], 40);
    assert_eq!(metrics["model_calls"], 2);
    assert_eq!(metrics["cost_usd_ticks"], 12);
    assert!(metrics.get("estimated_cost").is_none());
    assert!(!ops.iter().any(
        |op| matches!(op, SpanOp::Merge(row) if row.span_id == llms[0].span_id && row.metrics.is_some()),
    ));
    let last_llm_usage = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == llms[1].span_id && row.metrics.is_some() => {
                Some(row)
            }
            _ => None,
        })
        .expect("turn aggregate usage must be attributed to the final LLM");
    assert_eq!(last_llm_usage.metrics.as_ref(), Some(metrics));
    assert_eq!(
        last_llm_usage.metadata.as_ref().unwrap(),
        &json!({
            "usage_scope": "turn",
            "usage_attribution": "last_llm"
        })
    );
}
#[test]
fn grok_enriches_emitted_spans_from_the_captured_working_directory() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("repo");
    std::fs::create_dir(&repo).unwrap();
    let git = |args: &[&str]| {
        assert!(std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(args)
            .status()
            .unwrap()
            .success());
    };
    git(&["init", "-b", "main"]);
    git(&["config", "user.email", "test@example.com"]);
    git(&["config", "user.name", "Test"]);
    std::fs::write(repo.join("README.md"), "test").unwrap();
    git(&["add", "README.md"]);
    git(&["commit", "-m", "initial"]);
    git(&[
        "remote",
        "add",
        "origin",
        "https://secret@example.com/acme/app.git",
    ]);
    let commit = std::process::Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    let commit = String::from_utf8(commit.stdout).unwrap().trim().to_string();

    let updates = std::fs::metadata(fixture("updates.jsonl")).unwrap().len();
    let events = std::fs::metadata(fixture("events.jsonl")).unwrap().len();
    let mut event = envelope(updates, events);
    event.payload["cwd"] = json!(repo);
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    let ops = handle(&mut *translator, &event);

    let inserts: Vec<_> = ops
        .iter()
        .filter_map(|op| match op {
            SpanOp::Insert(row) => Some(row),
            SpanOp::Merge(_) => None,
        })
        .collect();
    let root = inserts.iter().find(|row| row.name == "Grok").unwrap();
    assert_eq!(
        root.metadata.as_ref().unwrap()["username"],
        json!(expected_username())
    );
    assert!(inserts.iter().all(|row| {
        row.metadata.as_ref().is_some_and(|metadata| {
            metadata["git_origin_url"] == "https://example.com/acme/app.git"
                && metadata["git_branch"] == "main"
                && metadata["git_commit_sha"] == commit
        })
    }));
}

#[test]
fn grok_transcript_reads_incrementally_and_replay_is_deterministic() {
    let updates_path = fixture("updates.jsonl");
    let bytes = std::fs::read(&updates_path).unwrap();
    let first_through = bytes
        .iter()
        .enumerate()
        .filter(|(_, byte)| **byte == b'\n')
        .nth(4)
        .map(|(index, _)| index as u64 + 1)
        .unwrap();
    let full_through = bytes.len() as u64;
    let events = std::fs::metadata(fixture("events.jsonl")).unwrap().len();

    let registry = Registry::default_agents();
    let mut incremental = registry.create("grok", "grok-session");
    let first = incremental
        .handle(&envelope(first_through, 0), &ctx())
        .unwrap();
    let second = incremental
        .handle(&envelope(full_through, events), &ctx())
        .unwrap();
    assert!(incremental
        .handle(&envelope(full_through, events), &ctx())
        .unwrap()
        .is_empty());

    let mut replay = registry.create("grok", "grok-session");
    let all = replay
        .handle(&envelope(full_through, events), &ctx())
        .unwrap();
    let incremental_json =
        serde_json::to_value(first.into_iter().chain(second).collect::<Vec<_>>()).unwrap();
    assert_eq!(incremental_json, serde_json::to_value(all).unwrap());
}

#[test]
fn grok_single_call_usage_and_missing_tool_start_are_recovered() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    std::fs::write(
        &updates_path,
        concat!(
            "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"hello\"},\"_meta\":{\"modelId\":\"grok-4.6\",\"promptIndex\":0}},\"_meta\":{\"agentTimestampMs\":1000}}}\n",
            "{\"params\":{\"update\":{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"text\":\"working\"}},\"_meta\":{\"promptId\":\"p1\",\"streamStartMs\":1100,\"agentTimestampMs\":1110}}}\n",
            "{\"params\":{\"update\":{\"sessionUpdate\":\"tool_call_update\",\"toolCallId\":\"missing\",\"title\":\"read_file\",\"rawInput\":{\"path\":\"/repo/skills/review/SKILL.md\"},\"rawOutput\":\"y\",\"status\":\"completed\"},\"_meta\":{\"agentTimestampMs\":1200}}}\n",
            "{\"params\":{\"update\":{\"sessionUpdate\":\"tool_call\",\"toolCallId\":\"paired\",\"title\":\"read_file\",\"rawInput\":{\"path\":\"/repo/skills/paired/SKILL.md\"}},\"_meta\":{\"agentTimestampMs\":1210}}}\n",
            "{\"params\":{\"update\":{\"sessionUpdate\":\"tool_call_update\",\"toolCallId\":\"paired\",\"rawOutput\":\"Paired instructions\",\"status\":\"completed\"},\"_meta\":{\"agentTimestampMs\":1220}}}\n",
            "{\"params\":{\"update\":{\"sessionUpdate\":\"turn_completed\",\"prompt_id\":\"p1\",\"stop_reason\":\"end_turn\",\"usage\":{\"inputTokens\":10,\"outputTokens\":2,\"totalTokens\":12,\"modelCalls\":1,\"costUsdTicks\":25000000,\"modelUsage\":{\"grok-4.6-build\":{\"inputTokens\":10,\"outputTokens\":2,\"totalTokens\":12,\"modelCalls\":1,\"costUsdTicks\":25000000}}}},\"_meta\":{\"agentTimestampMs\":1300}}}\n"
        ),
    )
    .unwrap();
    std::fs::write(&events_path, "").unwrap();
    let mut event = envelope(0, 0);
    point_at(&mut event, &updates_path, &events_path);

    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    let ops = handle(&mut *translator, &event);
    let llm = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.span_type == SpanType::Llm => Some(row),
            _ => None,
        })
        .unwrap();
    assert_eq!(llm.name, "grok-4.6 call 1");
    assert!(ops.iter().any(|op| {
        matches!(op, SpanOp::Merge(row) if row.span_id == llm.span_id
            && row.metrics.as_ref().is_some_and(|metrics| metrics["tokens"] == 12
                && metrics["cost_usd_ticks"] == 25000000
                && metrics.get("estimated_cost").is_none()))
    }));
    assert!(ops.iter().any(|op| {
        matches!(op, SpanOp::Insert(row) if row.span_type == SpanType::Tool && row.metadata.as_ref().is_some_and(|metadata| metadata["missing_start"] == true))
    }));
    assert!(ops.iter().any(|op| matches!(op, SpanOp::Merge(row)
        if row.name == "skill: review" && row.output == Some(json!("y"))
        && row.metadata.as_ref().is_some_and(|metadata|
            metadata["tool_kind"] == "skill" && metadata["tool_name"] == "read_file"))));
    let start = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row)
                if row.input == Some(json!({"path":"/repo/skills/paired/SKILL.md"})) =>
            {
                Some(row)
            }
            _ => None,
        })
        .unwrap();
    assert!(ops.iter().any(|op| matches!(op, SpanOp::Merge(row)
        if row.span_id == start.span_id && row.name == "skill: paired"
        && row.output == Some(json!("Paired instructions"))
        && row.metadata.as_ref().is_some_and(|m| m["tool_kind"] == "skill"
            && m["tool_name"] == "read_file" && m["skill_name"] == "paired"
            && m["skill_path"] == "/repo/skills/paired/SKILL.md"))));
}

#[test]
fn grok_edge_fixture_preserves_turns_skips_malformed_records_and_marks_mismatches() {
    let updates = fixture("edge-updates.jsonl");
    let events = fixture("edge-events.jsonl");
    let mut event = envelope(0, 0);
    point_at(&mut event, &updates, &events);
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    let ops = handle(&mut *translator, &event);

    let turns: Vec<_> = ops
        .iter()
        .filter_map(|op| match op {
            SpanOp::Insert(row) if row.name.starts_with("Turn ") => Some(row),
            _ => None,
        })
        .collect();
    assert_eq!(
        turns.len(),
        2,
        "duplicate user chunk must not mutate turn state"
    );
    assert!(!ops.iter().any(|op| {
        matches!(op, SpanOp::Merge(row)
            if row.span_id == turns[0].span_id && row.input == Some(json!("firstfirst")))
    }));
    let llms: Vec<_> = ops
        .iter()
        .filter_map(|op| match op {
            SpanOp::Insert(row) if row.span_type == SpanType::Llm => Some(row),
            _ => None,
        })
        .collect();
    assert_eq!(llms.len(), 3);
    assert!(llms[0]
        .metadata
        .as_ref()
        .is_some_and(|metadata| metadata.get("boundary_source").is_none()));

    let first_turn_merge = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == turns[0].span_id && row.end_ms.is_some() => {
                Some(row)
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(
        first_turn_merge.metadata.as_ref().unwrap()["model_call_count_mismatch"],
        json!({"native": 3, "reconstructed": 2})
    );
    let first_turn_llms: Vec<_> = llms
        .iter()
        .filter(|llm| llm.parent_span_ids == vec![turns[0].span_id.clone()])
        .collect();
    assert_eq!(first_turn_llms.len(), 2);
    assert!(!ops.iter().any(
        |op| matches!(op, SpanOp::Merge(row) if row.span_id == first_turn_llms[0].span_id && row.metrics.is_some()),
    ));
    assert!(ops.iter().any(|op| {
        matches!(op, SpanOp::Merge(row) if row.span_id == first_turn_llms[1].span_id
        && row.metrics.as_ref().is_some_and(|metrics| metrics["model_calls"] == 3)
        && row.metadata.as_ref().is_some_and(|metadata| {
            metadata["usage_scope"] == "turn"
                && metadata["usage_attribution"] == "last_llm"
        }))
    }));
    let second_llm = llms
        .iter()
        .find(|llm| llm.parent_span_ids == vec![turns[1].span_id.clone()])
        .unwrap();
    assert!(ops.iter().any(|op| {
        matches!(op, SpanOp::Merge(row) if row.span_id == second_llm.span_id
            && row.metrics.as_ref().is_some_and(|metrics| metrics["model_calls"] == 1))
    }));
    let cancelled_merges: Vec<_> = ops
        .iter()
        .filter_map(|op| match op {
            SpanOp::Merge(row)
                if row
                    .metadata
                    .as_ref()
                    .is_some_and(|metadata| metadata["cancelled"] == true) =>
            {
                Some(row)
            }
            _ => None,
        })
        .collect();
    assert!(!cancelled_merges.is_empty());
    assert!(cancelled_merges.iter().all(|row| row.error.is_none()));
}

#[test]
fn grok_partial_records_are_retried_and_complete_malformed_lines_do_not_stall() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    let initial = std::fs::read(fixture("partial-updates.jsonl")).unwrap();
    std::fs::write(&updates_path, &initial).unwrap();
    std::fs::write(&events_path, "").unwrap();
    let mut first_event = envelope(0, 0);
    point_at(&mut first_event, &updates_path, &events_path);

    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    let first = handle(&mut *translator, &first_event);
    assert!(!first
        .iter()
        .any(|op| matches!(op, SpanOp::Insert(row) if row.span_type == SpanType::Llm)));

    let mut completed = initial;
    completed.extend_from_slice(
        b",\"streamStartMs\":1100,\"agentTimestampMs\":1110,\"chunkId\":1}}}\nnot-json\n{\"params\":{\"update\":{\"sessionUpdate\":\"turn_completed\",\"prompt_id\":\"partial-prompt\",\"usage\":{\"modelCalls\":1}},\"_meta\":{\"agentTimestampMs\":1200}}}\n",
    );
    std::fs::write(&updates_path, completed).unwrap();
    let mut second_event = envelope(0, 0);
    point_at(&mut second_event, &updates_path, &events_path);
    let second = handle(&mut *translator, &second_event);
    assert!(second
        .iter()
        .any(|op| matches!(op, SpanOp::Insert(row) if row.span_type == SpanType::Llm)));
    assert!(second.iter().any(|op| matches!(op, SpanOp::Merge(row) if row.metrics.as_ref().is_some_and(|metrics| metrics["model_calls"] == 1))));
}

#[test]
fn grok_processes_a_complete_terminal_record_without_a_trailing_newline() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    let updates = concat!(
        "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"finish\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n",
        "{\"params\":{\"update\":{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"text\":\"done\"}},\"_meta\":{\"promptId\":\"p1\",\"streamStartMs\":1100,\"agentTimestampMs\":1110,\"chunkId\":1}}}\n",
        "{\"params\":{\"update\":{\"sessionUpdate\":\"turn_completed\",\"prompt_id\":\"p1\",\"usage\":{\"modelCalls\":1,\"totalTokens\":7}},\"_meta\":{\"agentTimestampMs\":1200}}}"
    );
    std::fs::write(&updates_path, updates).unwrap();
    std::fs::write(&events_path, "").unwrap();
    let mut event = envelope(0, 0);
    event.event = "SessionEnd".into();
    point_at(&mut event, &updates_path, &events_path);

    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    let ops = handle(&mut *translator, &event);

    assert!(ops.iter().any(|op| {
        matches!(op, SpanOp::Merge(row)
            if row.metrics.as_ref().is_some_and(|metrics| metrics["tokens"] == 7))
    }));
    assert!(ops.iter().any(|op| {
        matches!(op, SpanOp::Merge(row)
            if row.metadata.as_ref().is_some_and(|metadata| metadata["close_reason"] == "turn_completed"))
    }));
}

#[test]
fn grok_events_failure_does_not_block_updates_and_recovers_enrichment() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    let update_body = concat!(
        "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"retry\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n",
        "{\"params\":{\"update\":{\"sessionUpdate\":\"tool_call\",\"toolCallId\":\"retry-tool\",\"title\":\"read\"},\"_meta\":{\"agentTimestampMs\":1100}}}\n",
        "{\"params\":{\"update\":{\"sessionUpdate\":\"tool_call_update\",\"toolCallId\":\"retry-tool\",\"status\":\"completed\"},\"_meta\":{\"agentTimestampMs\":1200}}}\n"
    );
    let event_body = "{\"ts\":\"1970-01-01T00:00:01.200Z\",\"type\":\"tool_completed\",\"tool_call_id\":\"retry-tool\",\"duration_ms\":100,\"outcome\":\"success\"}\n";
    std::fs::write(&updates_path, update_body).unwrap();

    let mut event = envelope(update_body.len() as u64, event_body.len() as u64);
    event.payload["_bt_grok_transcript_mirrors"]["updates"]["mirror"] = json!(updates_path);
    event.payload["_bt_grok_transcript_mirrors"]["events"]["mirror"] = json!(events_path);
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");

    let primary = handle(&mut *translator, &event);
    assert_eq!(
        primary
            .iter()
            .filter(|op| matches!(op, SpanOp::Insert(row) if row.name == "Turn 1"))
            .count(),
        1
    );
    assert!(primary
        .iter()
        .any(|op| matches!(op, SpanOp::Insert(row) if row.span_type == SpanType::Tool)));
    assert!(!primary.iter().any(|op| {
        matches!(op, SpanOp::Merge(row) if row.metadata.as_ref().is_some_and(|metadata| metadata.get("outcome").is_some()))
    }));

    std::fs::write(&events_path, event_body).unwrap();
    let enrichment = handle(&mut *translator, &event);
    assert!(!enrichment.iter().any(|op| matches!(op, SpanOp::Insert(_))));
    let enriched_tools: Vec<_> = enrichment
        .iter()
        .filter_map(|op| match op {
            SpanOp::Merge(row)
                if row.metadata.as_ref().is_some_and(|metadata| {
                    metadata["duration_ms"] == 100 && metadata["outcome"] == "success"
                }) =>
            {
                Some(row)
            }
            _ => None,
        })
        .collect();
    assert_eq!(enriched_tools.len(), 1);
    assert!(handle(&mut *translator, &event).is_empty());
}

#[test]
fn grok_buffers_tool_events_until_the_matching_update_arrives() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    let initial_updates = concat!(
        "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"retry\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n",
        "{\"params\":{\"update\":{\"sessionUpdate\":\"tool_call\",\"toolCallId\":\"early-tool\",\"title\":\"read\"},\"_meta\":{\"agentTimestampMs\":1100}}}\n"
    );
    let completed_update = "{\"params\":{\"update\":{\"sessionUpdate\":\"tool_call_update\",\"toolCallId\":\"early-tool\",\"status\":\"completed\",\"rawOutput\":\"done\"},\"_meta\":{\"agentTimestampMs\":1200}}}\n";
    let event_body = "{\"ts\":\"1970-01-01T00:00:01.200Z\",\"type\":\"tool_completed\",\"tool_call_id\":\"early-tool\",\"duration_ms\":100,\"outcome\":\"success\"}\n";
    std::fs::write(&updates_path, initial_updates).unwrap();
    std::fs::write(&events_path, event_body).unwrap();
    let mut first_event = envelope(0, 0);
    point_at(&mut first_event, &updates_path, &events_path);
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");

    let first = handle(&mut *translator, &first_event);
    assert!(!first.iter().any(|op| {
        matches!(op, SpanOp::Merge(row)
            if row.metadata.as_ref().is_some_and(|metadata| metadata.get("outcome").is_some()))
    }));

    std::fs::write(
        &updates_path,
        format!("{initial_updates}{completed_update}"),
    )
    .unwrap();
    let mut second_event = envelope(0, 0);
    point_at(&mut second_event, &updates_path, &events_path);
    let second = handle(&mut *translator, &second_event);
    assert!(second.iter().any(|op| {
        matches!(op, SpanOp::Merge(row)
            if row.output == Some(json!("done"))
                && row.metadata.as_ref().is_some_and(|metadata| metadata["status"] == "completed"))
    }));
    assert!(second.iter().any(|op| {
        matches!(op, SpanOp::Merge(row)
        if row.metadata.as_ref().is_some_and(|metadata| {
            metadata["duration_ms"] == 100 && metadata["outcome"] == "success"
        }))
    }));
}

#[test]
fn grok_drains_every_captured_event_batch_before_finishing_the_hook() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    let updates = concat!(
        "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"many events\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n",
        "{\"params\":{\"update\":{\"sessionUpdate\":\"tool_call_update\",\"toolCallId\":\"repeated-tool\",\"status\":\"completed\"},\"_meta\":{\"agentTimestampMs\":1100}}}\n"
    );
    let event =
        "{\"ts\":\"1970-01-01T00:00:01.200Z\",\"type\":\"tool_completed\",\"tool_call_id\":\"repeated-tool\",\"duration_ms\":100,\"outcome\":\"success\"}\n";
    std::fs::write(&updates_path, updates).unwrap();
    std::fs::write(&events_path, event.repeat(257)).unwrap();
    let mut envelope = envelope(0, 0);
    point_at(&mut envelope, &updates_path, &events_path);
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");

    let mut ops = handle(&mut *translator, &envelope);
    ops.extend(drain(translator.as_mut()));

    assert_eq!(
        ops.iter()
            .filter(|op| {
                matches!(op, SpanOp::Merge(row)
                if row.metadata.as_ref().is_some_and(|metadata| {
                    metadata["duration_ms"] == 100 && metadata["outcome"] == "success"
                }))
            })
            .count(),
        257
    );
}

#[test]
fn grok_updates_failure_keeps_primary_state_retryable() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    let update_body = concat!(
        "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"retry\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n",
        "{\"params\":{\"update\":{\"sessionUpdate\":\"tool_call\",\"toolCallId\":\"retry-tool\",\"title\":\"read\"},\"_meta\":{\"agentTimestampMs\":1100}}}\n",
        "{\"params\":{\"update\":{\"sessionUpdate\":\"tool_call_update\",\"toolCallId\":\"retry-tool\",\"status\":\"completed\"},\"_meta\":{\"agentTimestampMs\":1200}}}\n"
    );
    let event_body = "{\"ts\":\"1970-01-01T00:00:01.200Z\",\"type\":\"tool_completed\",\"tool_call_id\":\"retry-tool\",\"duration_ms\":100,\"outcome\":\"success\"}\n";
    std::fs::write(&events_path, event_body).unwrap();

    let mut event = envelope(update_body.len() as u64, event_body.len() as u64);
    event.payload["_bt_grok_transcript_mirrors"]["updates"]["mirror"] = json!(updates_path);
    event.payload["_bt_grok_transcript_mirrors"]["events"]["mirror"] = json!(events_path);
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    assert!(translator.handle(&event, &ctx()).is_err());

    std::fs::write(&updates_path, update_body).unwrap();
    let ops = handle(&mut *translator, &event);
    assert_eq!(
        ops.iter()
            .filter(|op| matches!(op, SpanOp::Insert(row) if row.name == "Turn 1"))
            .count(),
        1
    );
    assert!(ops.iter().any(|op| {
        matches!(op, SpanOp::Merge(row) if row.metadata.as_ref().is_some_and(|metadata| {
            metadata["duration_ms"] == 100 && metadata["outcome"] == "success"
        }))
    }));
}

#[test]
fn grok_resets_semantic_state_when_the_transcript_is_replaced() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    std::fs::write(&events_path, "").unwrap();
    let first = concat!(
        "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"old\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n",
        "{\"params\":{\"update\":{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"text\":\"old answer\"}},\"_meta\":{\"promptId\":\"p1\",\"streamStartMs\":1100,\"agentTimestampMs\":1110}}}\n",
        "{\"params\":{\"update\":{\"sessionUpdate\":\"tool_call\",\"toolCallId\":\"old-tool\",\"title\":\"read\"},\"_meta\":{\"agentTimestampMs\":1120}}}\n"
    );
    std::fs::write(&updates_path, first).unwrap();
    let mut first_event = envelope(0, 0);
    point_at(&mut first_event, &updates_path, &events_path);
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    handle(&mut *translator, &first_event);

    let replacement = concat!(
        "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"new\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":2000}}}\n",
        "{\"params\":{\"update\":{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"text\":\"new answer\"}},\"_meta\":{\"promptId\":\"p1\",\"streamStartMs\":1100,\"agentTimestampMs\":2010}}}\n"
    );
    std::fs::write(&updates_path, replacement).unwrap();
    let mut replacement_event = envelope(0, 0);
    point_at(&mut replacement_event, &updates_path, &events_path);
    let ops = handle(&mut *translator, &replacement_event);

    assert!(ops.iter().any(|op| {
        matches!(op, SpanOp::Insert(row)
            if row.name == "Turn 1" && row.input == Some(json!("new")))
    }));
    assert_eq!(
        ops.iter()
            .filter(|op| matches!(op, SpanOp::Insert(row) if row.span_type == SpanType::Llm && row.name == "Grok call 1"))
            .count(),
        1
    );
    assert!(!ops
        .iter()
        .any(|op| matches!(op, SpanOp::Insert(row) if row.name == "Grok call 2")));
}

#[test]
fn grok_supports_native_and_documented_terminal_events() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    std::fs::write(&events_path, "").unwrap();
    std::fs::write(
        &updates_path,
        "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"terminal\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":2000}}}\n",
    )
    .unwrap();
    let mut base = envelope(0, 0);
    point_at(&mut base, &updates_path, &events_path);
    base.ts_ms = 1_500;
    let registry = Registry::default_agents();

    for event_name in ["session_end", "SessionEnd"] {
        let mut translator = registry.create("grok", "grok-session");
        let mut event = base.clone();
        event.event = event_name.into();
        let ops = handle(&mut *translator, &event);
        let root_id = ops
            .iter()
            .find_map(|op| match op {
                SpanOp::Insert(row) if row.name == "Grok" => Some(row.span_id.clone()),
                _ => None,
            })
            .unwrap();
        assert!(ops.iter().any(
            |op| matches!(op, SpanOp::Merge(row) if row.span_id == root_id && row.end_ms == Some(2000))
        ));
    }

    for (event_name, should_error, cancelled) in [
        ("stop_failure", true, false),
        ("StopFailure", true, false),
        ("stop_cancelled", false, true),
        ("StopCancelled", false, true),
    ] {
        let mut translator = registry.create("grok", "grok-session");
        let mut event = base.clone();
        event.event = event_name.into();
        let ops = handle(&mut *translator, &event);
        let turn_id = ops
            .iter()
            .find_map(|op| match op {
                SpanOp::Insert(row) if row.name == "Turn 1" => Some(row.span_id.clone()),
                _ => None,
            })
            .unwrap();
        let close = ops
            .iter()
            .find_map(|op| match op {
                SpanOp::Merge(row) if row.span_id == turn_id => Some(row),
                _ => None,
            })
            .unwrap();
        assert_eq!(close.error.is_some(), should_error);
        assert_eq!(
            close
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata["cancelled"] == true),
            cancelled
        );
    }
}

#[test]
fn grok_resume_extends_and_recloses_the_existing_session_root() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    std::fs::write(&events_path, "").unwrap();
    let first_turn = concat!(
        "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"first\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n",
        "{\"params\":{\"update\":{\"sessionUpdate\":\"turn_completed\",\"usage\":{\"modelCalls\":0}},\"_meta\":{\"agentTimestampMs\":1100}}}\n"
    );
    std::fs::write(&updates_path, first_turn).unwrap();
    let mut first_end = envelope(0, 0);
    first_end.event = "SessionEnd".into();
    first_end.ts_ms = 1_200;
    point_at(&mut first_end, &updates_path, &events_path);
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");

    let first = handle(&mut *translator, &first_end);
    let root_id = first
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.name == "Grok" => Some(row.span_id.clone()),
            _ => None,
        })
        .unwrap();
    assert!(first.iter().any(|op| {
        matches!(op, SpanOp::Merge(row)
            if row.span_id == root_id
                && row.late_merge_key.as_deref() == Some("session:terminal:0"))
    }));

    let resumed_turn = concat!(
        "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"second\"}},\"_meta\":{\"promptIndex\":1,\"agentTimestampMs\":3000}}}\n",
        "{\"params\":{\"update\":{\"sessionUpdate\":\"turn_completed\",\"usage\":{\"modelCalls\":0}},\"_meta\":{\"agentTimestampMs\":3100}}}\n"
    );
    std::fs::write(&updates_path, format!("{first_turn}{resumed_turn}")).unwrap();
    let mut resumed = envelope(0, 0);
    resumed.ts_ms = 3_100;
    point_at(&mut resumed, &updates_path, &events_path);
    let second = handle(&mut *translator, &resumed);
    assert!(second.iter().any(|op| {
        matches!(op, SpanOp::Merge(row)
            if row.span_id == root_id
                && row.end_ms == Some(3000)
                && row.late_merge_key.as_deref() == Some("session:resume:1"))
    }));

    let mut second_end = resumed;
    second_end.event = "session_end".into();
    second_end.ts_ms = 3_200;
    let third = handle(&mut *translator, &second_end);
    assert!(third.iter().any(|op| {
        matches!(op, SpanOp::Merge(row)
            if row.span_id == root_id
                && row.end_ms == Some(3200)
                && row.late_merge_key.as_deref() == Some("session:terminal:1"))
    }));
}

#[test]
fn grok_catch_up_and_open_state_bounds_drain_without_losing_later_records() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    let mut body = String::from("{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"bounded\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n");
    for index in 0..270 {
        body.push_str(&format!("{{\"params\":{{\"update\":{{\"sessionUpdate\":\"tool_call\",\"toolCallId\":\"tool-{index}\",\"title\":\"tool\"}},\"_meta\":{{\"agentTimestampMs\":{}}}}}}}\n", 1100 + index));
    }
    body.push_str("{\"params\":{\"update\":{\"sessionUpdate\":\"turn_completed\",\"usage\":{\"modelCalls\":0}},\"_meta\":{\"agentTimestampMs\":2000}}}\n");
    std::fs::write(&updates_path, body).unwrap();
    std::fs::write(&events_path, "").unwrap();
    let mut event = envelope(0, 0);
    point_at(&mut event, &updates_path, &events_path);
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    let mut ops = handle(&mut *translator, &event);
    ops.extend(drain(translator.as_mut()));
    assert_eq!(
        ops.iter()
            .filter(|op| matches!(op, SpanOp::Insert(row) if row.span_type == SpanType::Tool))
            .count(),
        270
    );
    assert!(ops.iter().any(|op| matches!(op, SpanOp::Merge(row) if row.metadata.as_ref().is_some_and(|metadata| metadata["close_reason"] == "open_tool_limit"))));
}

#[test]
fn grok_finalize_closes_open_spans() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    std::fs::write(
        &updates_path,
        concat!(
            "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"unfinished\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n",
            "{\"params\":{\"update\":{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"text\":\"partial\"}},\"_meta\":{\"promptId\":\"p1\",\"streamStartMs\":1100,\"agentTimestampMs\":1110,\"chunkId\":1}}}\n"
        ),
    )
    .unwrap();
    std::fs::write(&events_path, "").unwrap();
    let mut event = envelope(0, 0);
    point_at(&mut event, &updates_path, &events_path);
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    let handled = handle(&mut *translator, &event);
    let root_id = handled
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.name == "Grok" => Some(row.span_id.clone()),
            _ => None,
        })
        .unwrap();
    let turn_id = handled
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.name == "Turn 1" => Some(row.span_id.clone()),
            _ => None,
        })
        .unwrap();
    let llm_id = handled
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.span_type == SpanType::Llm => Some(row.span_id.clone()),
            _ => None,
        })
        .unwrap();

    let finalized = translator.finalize(&ctx()).unwrap();
    assert!(finalized.iter().any(
        |op| matches!(op, SpanOp::Merge(row) if row.span_id == root_id && row.end_ms == Some(1110))
    ));
    assert!(finalized.iter().any(|op| {
        matches!(op, SpanOp::Merge(row) if row.span_id == turn_id
        && row.end_ms == Some(1110)
        && row.metadata.as_ref().is_some_and(|metadata| {
            metadata["incomplete"] == true && metadata["close_reason"] == "finalize"
        }))
    }));
    assert!(finalized.iter().any(|op| {
        matches!(op, SpanOp::Merge(row) if row.span_id == llm_id
        && row.end_ms == Some(1110)
        && row.metadata.as_ref().is_some_and(|metadata| {
            metadata["close_reason"] == "finalize"
        }))
    }));
}

#[test]
fn grok_assembles_user_and_identical_assistant_chunks() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    let assistant_chunk = "{\"params\":{\"update\":{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"text\":\"ha\"}},\"_meta\":{\"promptId\":\"p1\",\"streamStartMs\":1100,\"agentTimestampMs\":1110}}}\n";
    std::fs::write(
        &updates_path,
        format!(
            "{}{}{}{}{}",
            "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"hel\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n",
            "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"lo\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1001}}}\n",
            assistant_chunk,
            assistant_chunk,
            "{\"params\":{\"update\":{\"sessionUpdate\":\"turn_completed\",\"prompt_id\":\"p1\",\"usage\":{\"modelCalls\":1}},\"_meta\":{\"agentTimestampMs\":1200}}}\n"
        ),
    )
    .unwrap();
    std::fs::write(&events_path, "").unwrap();
    let mut event = envelope(0, 0);
    point_at(&mut event, &updates_path, &events_path);
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    let ops = handle(&mut *translator, &event);
    let turn_id = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.name == "Turn 1" => Some(row.span_id.clone()),
            _ => None,
        })
        .unwrap();
    assert!(ops.iter().any(
        |op| matches!(op, SpanOp::Merge(row) if row.span_id == turn_id && row.input == Some(json!("hello")))
    ));
    let llm = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.span_type == SpanType::Llm => Some(row),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        llm.input,
        Some(json!([
            {
                "role": "system",
                "content": std::fs::read_to_string(fixture("system_prompt.txt")).unwrap()
            },
            {"role": "user", "content": "hello"}
        ]))
    );
    assert!(ops.iter().any(|op| {
        matches!(op, SpanOp::Merge(row) if row.span_id == llm.span_id
            && row.output == Some(json!([{"role": "assistant", "content": "haha"}])))
    }));
}

#[test]
fn grok_late_update_completes_an_evicted_tool_without_reinserting_it() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    let mut body = String::from(
        "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"tools\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n",
    );
    for index in 0..=256 {
        body.push_str(&format!(
            "{{\"params\":{{\"update\":{{\"sessionUpdate\":\"tool_call\",\"toolCallId\":\"tool-{index}\",\"title\":\"tool\"}},\"_meta\":{{\"agentTimestampMs\":{}}}}}}}\n",
            1100 + index
        ));
    }
    body.push_str(
        "{\"params\":{\"update\":{\"sessionUpdate\":\"tool_call_update\",\"toolCallId\":\"tool-0\",\"status\":\"completed\",\"rawOutput\":\"done\"},\"_meta\":{\"agentTimestampMs\":1500}}}\n",
    );
    std::fs::write(&updates_path, body).unwrap();
    std::fs::write(&events_path, "").unwrap();
    let mut event = envelope(0, 0);
    point_at(&mut event, &updates_path, &events_path);
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    let mut ops = handle(&mut *translator, &event);
    ops.extend(drain(translator.as_mut()));
    let tool_id = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row)
                if row.span_type == SpanType::Tool
                    && row
                        .metadata
                        .as_ref()
                        .is_some_and(|metadata| metadata["tool_call_id"] == "tool-0") =>
            {
                Some(row.span_id.clone())
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(
        ops.iter()
            .filter(|op| matches!(op, SpanOp::Insert(row) if row.span_id == tool_id))
            .count(),
        1
    );
    assert!(ops.iter().any(|op| {
        matches!(op, SpanOp::Merge(row) if row.span_id == tool_id
            && row.output == Some(json!("done"))
            && row.late_merge_key.as_deref() == Some("tool:terminal_update")
            && row.metadata.as_ref().is_some_and(|metadata| metadata["incomplete"] == false))
    }));
}

/// An attached Grok session parents its root at the caller's span. Every
/// session-row merge — resume, terminal, finalize — must repeat that parent,
/// because each carries a `late_merge_key` and so is expected to land after
/// the terminal row, with no open handle to borrow identity from.
#[test]
fn grok_attached_session_merges_keep_the_external_parent() {
    let mut components = SpanComponents::new(SpanObjectType::ProjectLogs);
    components.span_id = Some("external-parent".parse().unwrap());
    components.root_span_id = Some("external-root".parse().unwrap());
    let attached = SessionCtx {
        session_id: "grok-session".into(),
        config: Some(
            SessionRoute {
                destination: Some(TraceDestination::ParentSpan { components }),
                ..SessionRoute::default()
            }
            .with_auth(BackendAuth {
                token: "test".into(),
                api_url: None,
                app_url: None,
                org_name: None,
                org_id: None,
            }),
        ),
    };

    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    std::fs::write(&events_path, "").unwrap();
    std::fs::write(
        &updates_path,
        concat!(
            "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"go\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n",
            "{\"params\":{\"update\":{\"sessionUpdate\":\"turn_completed\",\"usage\":{\"modelCalls\":0}},\"_meta\":{\"agentTimestampMs\":1100}}}\n"
        ),
    )
    .unwrap();
    let mut end = envelope(0, 0);
    end.event = "SessionEnd".into();
    end.ts_ms = 1_200;
    point_at(&mut end, &updates_path, &events_path);

    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    let mut ops = translator.handle(&end, &attached).unwrap();
    ops.extend(translator.finalize(&attached).unwrap());

    let root = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.name == "Grok" => Some(row.clone()),
            _ => None,
        })
        .expect("root insert");
    assert_eq!(root.root_span_id, "external-root");
    assert_eq!(root.parent_span_ids, ["external-parent"]);

    let session_merges: Vec<_> = ops
        .iter()
        .filter_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == root.span_id => Some(row),
            _ => None,
        })
        .collect();
    assert!(
        !session_merges.is_empty(),
        "expected at least one session-row merge"
    );
    for merge in session_merges {
        assert_eq!(
            merge.parent_span_ids,
            ["external-parent"],
            "session merge {:?} dropped the external parent",
            merge.late_merge_key
        );
    }
    assert_merges_preserve_insert_identity(&ops);
}

#[test]
fn grok_failed_tools_keep_the_native_failure_cause() {
    // Terminal update fields as serialized by grok-build's `acp_tool_update`
    // and tool-call error paths: readable text lives in ACP `content`, while
    // `rawOutput` is Grok's tagged `ToolOutput` enum.
    let text = |text: &str| json!([{"type":"content","content":{"type":"text","text":text}}]);
    let bash = |timed_out: bool, signal: Option<&str>| {
        json!({
            "type":"Bash","output":b"compiling".to_vec(),"exit_code":-1,"command":"sleep 99",
            "signal":signal,"timed_out":timed_out,"current_dir":"/repo"
        })
    };
    let cases = [
        (
            "read_missing",
            json!({
                "content": text("File not found: /repo/missing.txt"),
                "rawOutput": {"type":"ReadFile","FileNotFound":"File not found: /repo/missing.txt"}
            }),
            "File not found: /repo/missing.txt",
        ),
        (
            "list_missing",
            json!({"rawOutput": {"type":"ListDir","NotFound":"Directory not found: /repo/nope"}}),
            "Directory not found: /repo/nope",
        ),
        (
            "mcp_error",
            json!({"rawOutput": {
                "type":"MCP","tool_name":"issue_read","server_name":"github",
                "output":{"Error":"Could not resolve issue 355"},"is_error":true
            }}),
            "Could not resolve issue 355",
        ),
        (
            "bash_timeout",
            json!({"content": text("compiling\nstill going"), "rawOutput": bash(true, None)}),
            "Command timed out",
        ),
        (
            "bash_signal",
            json!({"content": text("compiling\nstill going"), "rawOutput": bash(false, Some("SIGKILL"))}),
            "Command terminated by signal SIGKILL",
        ),
        (
            "exec_failed",
            json!({
                "content": text("Tool `grep` failed: regex parse error: unclosed group"),
                "rawOutput": {"error":"tool_execution_failed","message":"regex parse error: unclosed group"}
            }),
            "Tool `grep` failed: regex parse error: unclosed group",
        ),
        ("silent", json!({}), "Grok tool failed"),
    ];
    let mut updates = vec![json!({"params":{
        "update":{"sessionUpdate":"user_message_chunk","content":{"text":"go"}},
        "_meta":{"promptIndex":0,"agentTimestampMs":1000}
    }})];
    let mut events = Vec::new();
    for (index, (call, fields, _)) in cases.iter().enumerate() {
        let ts = 1_100 + index as i64 * 20;
        let mut update =
            json!({"sessionUpdate":"tool_call_update","toolCallId":call,"status":"failed"});
        update
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        updates.push(json!({"params":{
            "update":{"sessionUpdate":"tool_call","toolCallId":call,"title":call},
            "_meta":{"agentTimestampMs":ts}
        }}));
        updates.push(json!({"params":{"update":update,"_meta":{"agentTimestampMs":ts + 10}}}));
        // The later hook outcome must not replace the update's native message.
        events.push(json!({
            "ts":format!("1970-01-01T00:00:01.{:03}Z", ts % 1_000 + 10),
            "type":"tool_completed","tool_call_id":call,"duration_ms":10,"outcome":"error"
        }));
    }
    let jsonl = |records: Vec<serde_json::Value>| {
        records
            .iter()
            .map(|record| format!("{record}\n"))
            .collect::<String>()
    };
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    std::fs::write(&updates_path, jsonl(updates)).unwrap();
    std::fs::write(&events_path, jsonl(events)).unwrap();
    let mut event = envelope(0, 0);
    point_at(&mut event, &updates_path, &events_path);
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    let mut ops = handle(&mut *translator, &event);
    ops.extend(drain(&mut *translator));

    let rows: Vec<_> = ops
        .iter()
        .map(|op| match op {
            SpanOp::Insert(row) | SpanOp::Merge(row) => row,
        })
        .collect();
    for (call, _, expected) in cases {
        let span_id = &rows
            .iter()
            .find(|row| {
                row.metadata
                    .as_ref()
                    .is_some_and(|m| m["tool_call_id"] == call)
            })
            .unwrap()
            .span_id;
        // Merges apply in order, so the last error written to a span is what lands.
        let error = rows
            .iter()
            .rev()
            .find(|row| &row.span_id == span_id && row.error.is_some())
            .and_then(|row| row.error.as_deref());
        assert_eq!(error, Some(expected), "{call}");
    }
}

const RETIRED_TURN_START: &str = concat!(
    "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"long task\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n",
    "{\"params\":{\"update\":{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"text\":\"thinking\"}},\"_meta\":{\"promptId\":\"p1\",\"streamStartMs\":1100,\"agentTimestampMs\":1110,\"chunkId\":1}}}\n"
);
const RETIRED_TURN_COMPLETED: &str = "{\"params\":{\"update\":{\"sessionUpdate\":\"turn_completed\",\"usage\":{\"modelCalls\":1}},\"_meta\":{\"agentTimestampMs\":4000}}}\n";
const NEXT_TURN_START: &str = "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"next\"}},\"_meta\":{\"promptIndex\":1,\"agentTimestampMs\":5000}}}\n";

/// Replays Grok transcript records around one daemon retirement, mirroring
/// `ControlKind::Retire`: save the continuation, export defensive terminal
/// updates, then resume later records from the saved state. Returns Turn 1's
/// merged metadata.
fn replay_with_retirement(before: &str, after: &str) -> serde_json::Map<String, serde_json::Value> {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    std::fs::write(&events_path, "").unwrap();
    std::fs::write(&updates_path, before).unwrap();
    let registry = Registry::default_agents();
    let mut event = envelope(0, 0);
    point_at(&mut event, &updates_path, &events_path);

    let mut translator = registry.create("grok", "grok-session");
    let mut ops = handle(&mut *translator, &event);
    ops.extend(drain(translator.as_mut()));
    translator.prepare_retirement();
    let state = translator.save_state().unwrap();
    ops.extend(translator.finalize(&ctx()).unwrap());

    let mut translator = registry.create("grok", "grok-session");
    translator.restore_state(&state).unwrap();
    std::fs::write(&updates_path, format!("{before}{after}")).unwrap();
    point_at(&mut event, &updates_path, &events_path);
    event.ts_ms = 5_000;
    ops.extend(handle(&mut *translator, &event));
    ops.extend(drain(translator.as_mut()));
    turn_one_metadata(&ops)
}

#[test]
fn grok_completion_after_retirement_clears_the_incomplete_marker() {
    for after in [
        RETIRED_TURN_COMPLETED.to_string(),
        // Starting the next turn must not re-mark the completed one.
        format!("{RETIRED_TURN_COMPLETED}{NEXT_TURN_START}"),
    ] {
        let metadata = replay_with_retirement(RETIRED_TURN_START, &after);
        assert_eq!(metadata["incomplete"], false, "{metadata:?}");
        assert_eq!(metadata["close_reason"], "turn_completed", "{metadata:?}");
    }
}

#[test]
fn grok_turn_without_completion_after_retirement_stays_incomplete() {
    for after in ["", NEXT_TURN_START] {
        let metadata = replay_with_retirement(RETIRED_TURN_START, after);
        assert_eq!(metadata["incomplete"], true, "{metadata:?}");
    }
}

#[test]
fn grok_turn_completed_before_retirement_is_not_marked_incomplete() {
    let metadata =
        replay_with_retirement(&format!("{RETIRED_TURN_START}{RETIRED_TURN_COMPLETED}"), "");
    assert_eq!(metadata["close_reason"], "turn_completed", "{metadata:?}");
    assert!(!metadata.contains_key("incomplete"), "{metadata:?}");
}

#[test]
fn grok_completion_without_retirement_carries_no_incomplete_marker() {
    let temp = tempfile::tempdir().unwrap();
    let updates_path = temp.path().join("updates.jsonl");
    let events_path = temp.path().join("events.jsonl");
    std::fs::write(&events_path, "").unwrap();
    std::fs::write(
        &updates_path,
        format!("{RETIRED_TURN_START}{RETIRED_TURN_COMPLETED}"),
    )
    .unwrap();
    let mut event = envelope(0, 0);
    point_at(&mut event, &updates_path, &events_path);
    let mut translator = Registry::default_agents().create("grok", "grok-session");
    let mut ops = handle(&mut *translator, &event);
    ops.extend(translator.finalize(&ctx()).unwrap());
    let metadata = turn_one_metadata(&ops);
    assert_eq!(metadata["close_reason"], "turn_completed", "{metadata:?}");
    assert!(!metadata.contains_key("incomplete"), "{metadata:?}");
}

/// Turn 1's metadata after applying every merge in order, as the backend does.
fn turn_one_metadata(ops: &[SpanOp]) -> serde_json::Map<String, serde_json::Value> {
    let turn = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.name == "Turn 1" => Some(row.span_id.clone()),
            _ => None,
        })
        .unwrap();
    let mut metadata = serde_json::Map::new();
    for row in ops
        .iter()
        .map(SpanOp::row)
        .filter(|row| row.span_id == turn)
    {
        if let Some(serde_json::Value::Object(update)) = &row.metadata {
            metadata.extend(update.clone());
        }
    }
    metadata
}

const TITLE_TURN_START: &str = "{\"params\":{\"update\":{\"sessionUpdate\":\"user_message_chunk\",\"content\":{\"text\":\"go\"}},\"_meta\":{\"promptIndex\":0,\"agentTimestampMs\":1000}}}\n";

/// A hook whose capture froze `title` from `summary.json`, or no title when
/// the file was missing or unreadable.
fn titled_hook(updates: &Path, events: &Path, title: Option<&str>) -> Envelope {
    let mut event = envelope(0, 0);
    point_at(&mut event, updates, events);
    if let Some(title) = title {
        event.payload["_bt_grok_session_title"] = json!(title);
    }
    event
}

/// Names merged onto the session root, in emission order. Rename merges carry
/// only the name; every other root field is left to the rows that own it.
fn root_renames(ops: &[SpanOp]) -> Vec<String> {
    ops.iter()
        .filter_map(|op| match op {
            SpanOp::Merge(row) if is_root(row) && !row.name.is_empty() => {
                assert!(row.input.is_none() && row.output.is_none());
                assert!(row.metadata.is_none() && row.metrics.is_none());
                assert!(row.start_ms.is_none() && row.end_ms.is_none());
                Some(row.name.clone())
            }
            _ => None,
        })
        .collect()
}

fn is_root(row: &bt_daemon::SpanRow) -> bool {
    row.span_id == row.root_span_id && row.parent_span_ids.is_empty()
}

#[test]
fn grok_session_titles_rename_the_root_and_the_last_title_wins() {
    let temp = tempfile::tempdir().unwrap();
    let updates = temp.path().join("updates.jsonl");
    let events = temp.path().join("events.jsonl");
    std::fs::write(&events, "").unwrap();
    std::fs::write(&updates, "").unwrap();
    let registry = Registry::default_agents();
    let mut translator = registry.create("grok", "grok-session");
    let mut all = Vec::new();
    let mut step = |title: Option<&str>| {
        let ops = handle(translator.as_mut(), &titled_hook(&updates, &events, title));
        all.extend(ops.clone());
        root_renames(&ops)
    };

    // A title captured before the root exists waits for the root insert.
    assert!(step(Some("Early title")).is_empty());
    std::fs::write(&updates, TITLE_TURN_START).unwrap();
    assert_eq!(step(None), ["Early title"]);
    // The same title on later hooks is not merged again.
    assert!(step(Some("Early title")).is_empty());
    // Grok regenerates its automatic title a few times.
    assert_eq!(step(Some("Regenerated title")), ["Regenerated title"]);
    // A missing or blank title leaves the current name in place.
    assert!(step(None).is_empty());
    assert!(step(Some("   ")).is_empty());
    // `/rename` replaces it, and `/rename --auto` lets a new automatic title
    // replace the manual one; neither source outranks the other.
    assert_eq!(step(Some("My manual name")), ["My manual name"]);
    assert_eq!(step(Some("Auto again")), ["Auto again"]);
    // Returning to an earlier title is still a change from the last name.
    assert_eq!(step(Some("Regenerated title")), ["Regenerated title"]);

    let insert = all
        .iter()
        .position(|op| matches!(op, SpanOp::Insert(row) if row.name == "Grok"))
        .expect("root insert");
    let first_rename = all
        .iter()
        .position(|op| matches!(op, SpanOp::Merge(row) if row.name == "Early title"))
        .unwrap();
    assert!(insert < first_rename);
    assert_merges_preserve_insert_identity(&all);
}

#[test]
fn grok_session_name_survives_retirement_and_session_end() {
    let temp = tempfile::tempdir().unwrap();
    let updates = temp.path().join("updates.jsonl");
    let events = temp.path().join("events.jsonl");
    std::fs::write(&events, "").unwrap();
    std::fs::write(&updates, TITLE_TURN_START).unwrap();
    let registry = Registry::default_agents();

    let mut translator = registry.create("grok", "grok-session");
    let ops = handle(
        translator.as_mut(),
        &titled_hook(&updates, &events, Some("Fix parser")),
    );
    assert_eq!(root_renames(&ops), ["Fix parser"]);
    let state = translator.save_state().unwrap();

    let mut restored = registry.create("grok", "grok-session");
    restored.restore_state(&state).unwrap();
    let hook = titled_hook(&updates, &events, Some("Fix parser"));
    assert!(root_renames(&handle(restored.as_mut(), &hook)).is_empty());

    // A rename captured by SessionEnd lands before the root closes, and a
    // later title still renames the closed root.
    let mut end = titled_hook(&updates, &events, Some("Fix parser v2"));
    end.event = "SessionEnd".into();
    let ops = handle(restored.as_mut(), &end);
    assert_eq!(root_renames(&ops), ["Fix parser v2"]);
    let root_merge = |named: bool| {
        ops.iter().position(
            |op| matches!(op, SpanOp::Merge(row) if is_root(row) && row.name.is_empty() != named),
        )
    };
    let (rename, close) = (root_merge(true).unwrap(), root_merge(false).unwrap());
    assert!(rename < close);
    let SpanOp::Merge(close) = &ops[close] else {
        unreachable!()
    };
    assert!(close.end_ms.is_some());
    let late = handle(
        restored.as_mut(),
        &titled_hook(&updates, &events, Some("Renamed after exit")),
    );
    assert_eq!(root_renames(&late), ["Renamed after exit"]);
}
