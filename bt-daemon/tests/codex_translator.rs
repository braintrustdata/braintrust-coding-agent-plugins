#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "Integration test assertions and fixtures fail immediately on unexpected values."
)]

//! Phase 3 core: the Codex translator turns a transcript ("rollout" JSONL) plus
//! hook triggers into a session → turn → {llm, tool} span tree. Mirrors the
//! happy-path shape of the TS `event-processor` tests.

#![allow(
    clippy::disallowed_methods,
    reason = "Test fixtures intentionally launch raw children."
)]

#[path = "support/span_identity.rs"]
mod span_identity;

use braintrust_sdk_rust::{SpanComponents, SpanObjectType};
use bt_daemon::wire::{BackendAuth, Envelope, FlushMode, SessionConfig, TraceDestination};
use bt_daemon::{Registry, SessionCtx, SpanOp, SpanRow, SpanType};
use serde_json::{json, Value};
use span_identity::{assert_merges_preserve_insert_identity, assert_turn_lineage};
use std::collections::HashMap;
use std::io::Write;

/// The row Codex injects after resolving a `$review` mention.
const REVIEW_SKILL_ROW: &str = "<skill>\n<name>review</name>\n<path>/home/u/.agents/skills/review/SKILL.md</path>\n---\nname: review\ndescription: Review code.\n---\n\n# Review\n</skill>";

fn line(v: Value) -> String {
    serde_json::to_string(&v).unwrap()
}

fn expected_username() -> String {
    std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_default()
}

/// Write the full happy-path transcript to `path`.
fn write_transcript(path: &std::path::Path) {
    let records = vec![
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "session-1", "cwd": "/whatever/myapp", "cli_version": "1.2.3" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "turn_context",
                "payload": { "turn_id": "t1", "model": "gpt-5.5" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "response_item",
                "payload": { "type": "message", "role": "user",
                             "content": [{ "type": "input_text", "text": "# AGENTS.md instructions for /test/project\nRead $review" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item",
                "payload": { "type": "message", "role": "user",
                             "content": [{ "type": "input_text", "text": "list the files" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "response_item",
                "payload": { "type": "reasoning",
                             "summary": [{ "type": "summary_text", "text": "I'll run ls" }],
                             "encrypted_content": "opaque" } }),
        json!({ "timestamp": "2026-01-01T00:00:06Z", "type": "response_item",
                "payload": { "type": "message", "role": "assistant",
                             "content": [{ "type": "output_text", "text": "Running ls." }] } }),
        json!({ "timestamp": "2026-01-01T00:00:07Z", "type": "response_item",
                "payload": { "type": "function_call", "call_id": "c1", "name": "shell",
                             "arguments": "{\"command\":\"ls\"}", "metadata": { "turn_id": "t1" } } }),
        json!({ "timestamp": "2026-01-01T00:00:08Z", "type": "event_msg",
                "payload": { "type": "token_count",
                             "info": { "last_token_usage": { "input_tokens": 100, "output_tokens": 20, "total_tokens": 120 } } } }),
        json!({ "timestamp": "2026-01-01T00:00:09Z", "type": "response_item",
                "payload": { "type": "function_call_output", "call_id": "c1", "output": "README.md\nsrc" } }),
        json!({ "timestamp": "2026-01-01T00:00:10Z", "type": "event_msg",
                "payload": { "type": "task_complete", "last_agent_message": "Here are the files." } }),
    ];
    let mut f = std::fs::File::create(path).unwrap();
    for r in records {
        writeln!(f, "{}", line(r)).unwrap();
    }
}

fn envelope(session: &str, event: &str, transcript_path: &str, extra: Value) -> Envelope {
    let mut payload = json!({ "session_id": session, "hook_event_name": event, "transcript_path": transcript_path });
    if let (Value::Object(p), Value::Object(e)) = (&mut payload, &extra) {
        for (k, v) in e {
            p.insert(k.clone(), v.clone());
        }
    }
    Envelope {
        source: "codex".into(),
        source_version: None,
        plugin_version: None,
        session_id: session.into(),
        event: event.into(),
        ts_ms: 0,
        managed_run_id: None,
        payload,
        route: None,
        config: None,
        capture: None,
    }
}

/// Reduce a stream of span ops into final rows, applying merges by span_id.
fn reduce(ops: Vec<SpanOp>) -> HashMap<String, SpanRow> {
    let mut map: HashMap<String, SpanRow> = HashMap::new();
    for op in ops {
        match op {
            SpanOp::Insert(r) => {
                map.insert(r.span_id.clone(), r);
            }
            SpanOp::Merge(r) => {
                let e = map.entry(r.span_id.clone()).or_insert_with(|| r.clone());
                if r.end_ms.is_some() {
                    e.end_ms = r.end_ms;
                }
                if r.output.is_some() {
                    e.output = r.output.clone();
                }
                if r.input.is_some() {
                    e.input = r.input.clone();
                }
                if r.metrics.is_some() {
                    e.metrics = r.metrics.clone();
                }
                if r.error.is_some() {
                    e.error = r.error.clone();
                }
                if !r.parent_span_ids.is_empty() {
                    e.parent_span_ids = r.parent_span_ids.clone();
                }
                if !r.name.is_empty() {
                    e.name = r.name.clone();
                }
                if let Some(t) = &r.tags {
                    e.tags = Some(t.clone());
                }
                // Merge metadata objects key-by-key.
                if let Some(Value::Object(incoming)) = &r.metadata {
                    let base = match e.metadata.take() {
                        Some(Value::Object(m)) => m,
                        _ => serde_json::Map::new(),
                    };
                    let mut merged = base;
                    for (k, v) in incoming {
                        merged.insert(k.clone(), v.clone());
                    }
                    e.metadata = Some(Value::Object(merged));
                }
            }
        }
    }
    map
}

fn find<'a>(rows: &'a HashMap<String, SpanRow>, ty: SpanType, name: &str) -> &'a SpanRow {
    rows.values()
        .find(|r| r.span_type == ty && r.name == name)
        .unwrap_or_else(|| {
            panic!(
                "no {ty:?} span named {name:?}; have: {:?}",
                rows.values()
                    .map(|r| (&r.name, r.span_type))
                    .collect::<Vec<_>>()
            )
        })
}

#[test]
fn codex_happy_path_builds_session_turn_llm_tool_tree() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    write_transcript(&transcript);
    let tpath = transcript.to_str().unwrap();

    let reg = Registry::default_agents();
    let mut tr = reg.create("codex", "sess-1");
    let ctx = SessionCtx {
        session_id: "sess-1".into(),
        config: None,
    };

    let mut ops = Vec::new();
    // SessionStart carries source/permission_mode and triggers the first read.
    ops.extend(
        tr.handle(
            &envelope(
                "sess-1",
                "SessionStart",
                tpath,
                json!({ "source": "startup", "permission_mode": "auto" }),
            ),
            &ctx,
        )
        .unwrap(),
    );
    // A later trigger (Stop) — nothing new in the transcript here.
    ops.extend(
        tr.handle(&envelope("sess-1", "Stop", tpath, json!({})), &ctx)
            .unwrap(),
    );
    ops.extend(tr.flush(&ctx).unwrap());

    assert_merges_preserve_insert_identity(&ops);
    let rows = reduce(ops);

    // Root (session).
    let root = find(&rows, SpanType::Task, "codex: myapp");
    assert!(
        root.parent_span_ids.is_empty(),
        "root should have no parent"
    );
    let md = root.metadata.as_ref().unwrap();
    assert_eq!(md["session_id"], json!("session-1"));
    assert_eq!(
        md["model"],
        json!("gpt-5.5"),
        "model backfilled from turn_context"
    );
    assert_eq!(md["source"], json!("codex"));
    assert_eq!(md["session_source"], json!("startup"));
    assert_eq!(md["permission_mode"], json!("auto"));
    assert_eq!(md["username"], json!(expected_username()));

    // Turn.
    let turn = find(&rows, SpanType::Task, "turn: t1");
    assert_eq!(turn.parent_span_ids, vec![root.span_id.clone()]);
    assert_eq!(turn.input, Some(json!("list the files")));
    assert!(
        turn.metadata
            .as_ref()
            .and_then(|metadata| metadata.get("loaded_skill_names"))
            .is_none(),
        "injected context must not be attributed as an explicitly requested skill"
    );
    assert_eq!(turn.output, Some(json!("Here are the files.")));
    assert_eq!(
        turn.metadata.as_ref().unwrap()["model"],
        json!("gpt-5.5"),
        "model backfilled from turn_context"
    );
    assert!(
        turn.end_ms.is_some(),
        "turn should be closed by task_complete"
    );

    // LLM span under the turn, with token metrics.
    let llm = find(&rows, SpanType::Llm, "gpt-5.5");
    assert_eq!(llm.parent_span_ids, vec![turn.span_id.clone()]);
    assert!(llm.end_ms.is_some(), "llm closed by token_count");
    assert_eq!(llm.start_ms, Some(1_767_225_602_000));
    let m = llm.metrics.as_ref().unwrap();
    assert_eq!(m["prompt_tokens"], json!(100.0));
    assert_eq!(m["completion_tokens"], json!(20.0));
    assert_eq!(m["tokens"], json!(120.0));
    assert_eq!(
        llm.output.as_ref().unwrap()[0]["summary"][0],
        json!({ "type": "summary_text", "text": "I'll run ls" })
    );

    let tool = find(&rows, SpanType::Tool, "shell");
    assert_eq!(tool.start_ms, Some(1_767_225_607_000));
    assert_eq!(tool.end_ms, Some(1_767_225_609_000));

    // Tool span under the turn.
    let tool = find(&rows, SpanType::Tool, "shell");
    assert_eq!(tool.parent_span_ids, vec![turn.span_id.clone()]);
    assert_eq!(tool.input, Some(json!("{\"command\":\"ls\"}")));
    assert_eq!(tool.output, Some(json!("README.md\nsrc")));
    assert!(tool.end_ms.is_some(), "tool closed by function_call_output");

    // Exactly one of each in this trace.
    assert_eq!(
        rows.values()
            .filter(|r| r.span_type == SpanType::Task)
            .count(),
        2
    );
    assert_eq!(
        rows.values()
            .filter(|r| r.span_type == SpanType::Llm)
            .count(),
        1
    );
    assert_eq!(
        rows.values()
            .filter(|r| r.span_type == SpanType::Tool)
            .count(),
        1
    );
}

#[test]
fn interrupt_hook_closes_aborted_work_without_a_later_hook_or_flush() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let path = transcript.to_str().unwrap();
    for record in [
        json!({"timestamp":"2026-01-01T00:00:01Z","type":"session_meta","payload":{"id":"s","cwd":"/x/app"}}),
        json!({"timestamp":"2026-01-01T00:00:02Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}),
        json!({"timestamp":"2026-01-01T00:00:03Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Working"}]}}),
        json!({"timestamp":"2026-01-01T00:00:04Z","type":"response_item","payload":{"type":"function_call","call_id":"c1","name":"shell","arguments":"{}","metadata":{"turn_id":"t1"}}}),
    ] {
        append(&transcript, record);
    }
    let mut translator = Registry::default_agents().create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let mut ops = translator
        .handle(&envelope("s", "SessionStart", path, json!({})), &ctx)
        .unwrap();
    let before = reduce(ops.clone());
    assert_eq!(find(&before, SpanType::Task, "turn: t1").end_ms, None);
    assert_eq!(find(&before, SpanType::Tool, "shell").end_ms, None);
    append(
        &transcript,
        json!({"timestamp":"2026-01-01T00:00:05Z","type":"event_msg","payload":{"type":"turn_aborted","turn_id":"t1","reason":"interrupted"}}),
    );
    ops.extend(
        translator
            .handle(
                &envelope("s", "Interrupt", path, json!({"turn_id":"t1"})),
                &ctx,
            )
            .unwrap(),
    );
    let after = reduce(ops);
    for row in [
        find(&after, SpanType::Task, "turn: t1"),
        find(&after, SpanType::Tool, "shell"),
    ] {
        assert_eq!(row.end_ms, Some(1_767_225_605_000));
        assert_eq!(row.metadata.as_ref().unwrap()["outcome"], "interrupted");
        assert!(row.error.is_none());
    }
    let turn = find(&after, SpanType::Task, "turn: t1");
    let llm = after
        .values()
        .find(|row| row.span_type == SpanType::Llm && row.parent_span_ids.contains(&turn.span_id))
        .unwrap();
    assert!(llm.end_ms.is_some());
    assert_eq!(llm.metadata.as_ref().unwrap()["outcome"], "interrupted");
}

#[test]
fn codex_turn_aborted_closes_open_work_as_interrupted() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let path = transcript.to_str().unwrap();
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "response_item",
                "payload": { "type": "message", "role": "assistant",
                             "content": [{ "type": "output_text", "text": "Working" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item",
                "payload": { "type": "function_call", "call_id": "c1", "name": "shell",
                             "arguments": "{\"command\":\"sleep 10\"}",
                             "metadata": { "turn_id": "t1" } } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "event_msg",
                "payload": { "type": "turn_aborted", "turn_id": "t1", "reason": "interrupted" } }),
        json!({ "timestamp": "2026-01-01T00:00:06Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t2" } }),
        json!({ "timestamp": "2026-01-01T00:00:07Z", "type": "response_item",
                "payload": { "type": "message", "role": "assistant",
                             "content": [{ "type": "output_text", "text": "Still thinking" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:08Z", "type": "event_msg",
                "payload": { "type": "turn_aborted", "turn_id": "t2", "reason": "interrupted" } }),
    ] {
        append(&transcript, record);
    }

    let mut translator = Registry::default_agents().create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let mut ops = translator
        .handle(&envelope("s", "SessionStart", path, json!({})), &ctx)
        .unwrap();
    ops.extend(translator.flush(&ctx).unwrap());
    assert_merges_preserve_insert_identity(&ops);
    let rows = reduce(ops);
    let turn = find(&rows, SpanType::Task, "turn: t1");
    let abort_ms = 1_767_225_605_000;
    assert_eq!(turn.end_ms, Some(abort_ms));
    assert_eq!(
        turn.metadata.as_ref().unwrap()["outcome"],
        json!("interrupted")
    );
    assert_eq!(
        turn.metadata.as_ref().unwrap()["termination_reason"],
        json!("interrupted")
    );
    assert_eq!(turn.error, None, "intentional interruption is not an error");

    let active_turn = find(&rows, SpanType::Task, "turn: t2");
    let active_llm = rows
        .values()
        .find(|row| {
            row.span_type == SpanType::Llm && row.parent_span_ids.contains(&active_turn.span_id)
        })
        .unwrap();
    assert_eq!(active_llm.end_ms, Some(abort_ms + 3_000));

    let llm = rows
        .values()
        .find(|row| row.span_type == SpanType::Llm && row.parent_span_ids.contains(&turn.span_id))
        .unwrap();
    assert_eq!(
        llm.end_ms,
        Some(abort_ms - 1_000),
        "the model span ends when it emits the tool call, not when the tool is aborted"
    );
    assert_eq!(
        llm.metadata.as_ref().unwrap()["outcome"],
        json!("interrupted")
    );

    let tool = find(&rows, SpanType::Tool, "shell");
    assert_eq!(tool.end_ms, Some(abort_ms));
    assert_eq!(
        tool.metadata.as_ref().unwrap()["outcome"],
        json!("interrupted")
    );
    assert_eq!(
        tool.error, None,
        "intentional interruption is not a tool failure"
    );
}

#[test]
fn codex_promptless_reply_links_to_interrupted_request() {
    for (model, new_prompt) in [
        ("test-model", None),
        ("replacement-model", None),
        ("test-model", Some("A new request")),
    ] {
        let mut records = vec![
            (
                "event_msg",
                json!({"type":"task_started","turn_id":"original"}),
            ),
            (
                "turn_context",
                json!({"turn_id":"original","model":"test-model"}),
            ),
            (
                "response_item",
                codex_user_message("The interrupted request"),
            ),
            (
                "event_msg",
                json!({"type":"turn_aborted","turn_id":"original","reason":"interrupted"}),
            ),
            (
                "event_msg",
                json!({"type":"task_started","turn_id":"resumed"}),
            ),
            ("turn_context", json!({"turn_id":"resumed","model":model})),
        ];
        if let Some(prompt) = new_prompt {
            records.push(("response_item", codex_user_message(prompt)));
        }
        records.extend([
            ("event_msg", json!({"type":"task_complete","turn_id":"resumed","last_agent_message":"A reply"})),
            ("event_msg", json!({"type":"task_started","turn_id":"unrelated"})),
            ("event_msg", json!({"type":"task_complete","turn_id":"unrelated","last_agent_message":"Another reply"})),
        ]);
        let rows = replay_codex_request_records(records);
        let original = find(&rows, SpanType::Task, "turn: original");
        let resumed = find(&rows, SpanType::Task, "turn: resumed");
        assert_eq!(resumed.output, Some(json!("A reply")));
        assert_eq!(
            resumed.input,
            Some(json!(new_prompt.unwrap_or("The interrupted request")))
        );
        assert_eq!(
            resumed.metadata.as_ref().unwrap()["resumed_from_turn_span_id"],
            new_prompt.map_or_else(|| json!(original.span_id), |_| Value::Null)
        );
        assert_eq!(find(&rows, SpanType::Task, "turn: unrelated").input, None);
    }
}

#[test]
fn codex_promptless_handoff_reply_uses_interrupted_history() {
    let delta = Some("delta_since_target_last_seen");
    let full = Some("full_thread_summary");
    let last_request = Some("Most recent historical request");
    for (strategy, latest_status, new_prompt, expected) in [
        (delta, "interrupted", None, last_request),
        (full, "interrupted", None, last_request),
        (delta, "completed", None, None),
        (
            delta,
            "interrupted",
            Some("A new request"),
            Some("A new request"),
        ),
        (None, "interrupted", None, None),
    ] {
        let mut records = Vec::new();
        if let Some(strategy) = strategy {
            records.push((
                "response_item",
                codex_user_message(&format!("Context handoff ({strategy}):\nExample coverage.")),
            ));
        }
        for (item, status, prompt) in [
            ("older", "interrupted", "An older request"),
            ("latest", latest_status, "Most recent historical request"),
        ] {
            records.push((
                "response_item",
                codex_user_message(&format!("[Historical user; user_message; thread=source; run=run; provider-thread=prior-provider; item={item}; status=completed; run-status={status}]
{prompt}")),
            ));
        }
        records.push((
            "event_msg",
            json!({"type":"task_started","turn_id":"handoff"}),
        ));
        if let Some(prompt) = new_prompt {
            records.push(("response_item", codex_user_message(prompt)));
        }
        records.push((
            "event_msg",
            json!({"type":"task_complete","turn_id":"handoff","last_agent_message":"A reply"}),
        ));
        let rows = replay_codex_request_records(records);
        let handoff = find(&rows, SpanType::Task, "turn: handoff");
        assert_eq!(handoff.input, expected.map(|prompt| json!(prompt)));
        assert_eq!(handoff.output, Some(json!("A reply")));
    }
}

#[test]
fn codex_resumed_request_preserves_multimodal_input_without_a_terminal_message() {
    let image = json!({"type":"input_image", "file_id":"file-example"});
    for content in [
        vec![image.clone()],
        vec![
            json!({"type":"input_text","text":"Read the image"}),
            image.clone(),
        ],
    ] {
        let rows = replay_codex_request_records(vec![
            (
                "event_msg",
                json!({"type":"task_started","turn_id":"original"}),
            ),
            (
                "response_item",
                json!({"type":"message","role":"user","content":content}),
            ),
            (
                "event_msg",
                json!({"type":"turn_aborted","turn_id":"original","reason":"interrupted"}),
            ),
            (
                "event_msg",
                json!({"type":"task_started","turn_id":"resumed"}),
            ),
            (
                "response_item",
                json!({
                    "type":"message", "role":"assistant",
                    "content":[{"type":"output_text","text":"I read the image."}]
                }),
            ),
            (
                "event_msg",
                json!({"type":"task_complete","turn_id":"resumed"}),
            ),
        ]);
        let original = find(&rows, SpanType::Task, "turn: original");
        let resumed = find(&rows, SpanType::Task, "turn: resumed");
        assert!(original.input.as_ref().is_some_and(Value::is_array));
        assert_eq!(resumed.input, original.input);
        assert_eq!(
            resumed.metadata.as_ref().unwrap()["resumed_from_turn_span_id"],
            original.span_id
        );
        assert!(rows.values().any(|row| row.span_type == SpanType::Llm
            && row.parent_span_ids.contains(&resumed.span_id)
            && row
                .output
                .as_ref()
                .is_some_and(|output| output.to_string().contains("I read the image."))));
    }
}

#[test]
fn codex_compaction_does_not_restore_a_superseded_request() {
    let rows = replay_codex_request_records(vec![
        (
            "event_msg",
            json!({"type":"task_started","turn_id":"original"}),
        ),
        ("response_item", codex_user_message("Old request")),
        (
            "event_msg",
            json!({"type":"turn_aborted","turn_id":"original","reason":"interrupted"}),
        ),
        ("event_msg", json!({"type":"task_started","turn_id":"new"})),
        ("response_item", codex_user_message("Replacement request")),
        ("compacted", json!({"replacement_history":[]})),
        ("event_msg", json!({"type":"task_complete","turn_id":"new"})),
        (
            "event_msg",
            json!({"type":"task_started","turn_id":"following"}),
        ),
        (
            "event_msg",
            json!({"type":"task_complete","turn_id":"following","last_agent_message":"A reply"}),
        ),
    ]);
    let following = find(&rows, SpanType::Task, "turn: following");
    assert!(following.input.is_none());
    assert!(following
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("resumed_from_turn_span_id"))
        .is_none());
}

fn codex_user_message(text: &str) -> Value {
    json!({
        "type": "message",
        "role": "user",
        "content": [{"type": "input_text", "text": text}],
    })
}

fn replay_codex_request_records(records: Vec<(&str, Value)>) -> HashMap<String, SpanRow> {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    append(
        &transcript,
        json!({"timestamp":"2026-01-01T00:00:00Z","type":"session_meta","payload":{"id":"s"}}),
    );
    for (i, (kind, payload)) in records.into_iter().enumerate() {
        append(
            &transcript,
            json!({"timestamp": format!("2026-01-01T00:00:{:02}Z", i + 1), "type": kind, "payload": payload}),
        );
    }
    let mut translator = Registry::default_agents().create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let ops = translator
        .handle(
            &envelope("s", "SessionStart", transcript.to_str().unwrap(), json!({})),
            &ctx,
        )
        .unwrap();
    reduce(ops)
}

#[test]
fn codex_root_preserves_canonical_source_across_lifecycle_events() {
    let tmp = tempfile::tempdir().unwrap();

    for source in ["startup", "resume", "compact"] {
        let transcript = tmp.path().join(format!("{source}.jsonl"));
        append(
            &transcript,
            json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                    "payload": { "id": "session-1", "cwd": "/x/app" } }),
        );
        append(
            &transcript,
            json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "turn_context",
                    "payload": { "model": "gpt-5.5" } }),
        );
        let session_id = format!("lifecycle-{source}");
        let registry = Registry::default_agents();
        let mut translator = registry.create("codex", &session_id);
        let ctx = SessionCtx {
            session_id: session_id.clone(),
            config: None,
        };
        let mut ops = translator
            .handle(
                &envelope(
                    &session_id,
                    "SessionStart",
                    transcript.to_str().unwrap(),
                    json!({ "source": "startup" }),
                ),
                &ctx,
            )
            .unwrap();

        if source != "startup" {
            // A resumed or compacted session can exit before writing another
            // model-bearing turn_context record.
            ops.extend(
                translator
                    .handle(
                        &envelope(
                            &session_id,
                            "SessionStart",
                            transcript.to_str().unwrap(),
                            json!({ "source": source }),
                        ),
                        &ctx,
                    )
                    .unwrap(),
            );
        }

        let rows = reduce(ops);
        let root = find(&rows, SpanType::Task, "codex: app");
        assert_eq!(root.input.as_ref().unwrap()["source"], json!(source));
        assert_eq!(root.input.as_ref().unwrap()["model"], json!("gpt-5.5"));
        assert_eq!(root.input.as_ref().unwrap()["cwd"], json!("/x/app"));
        assert_eq!(root.metadata.as_ref().unwrap()["source"], json!("codex"));
        assert_eq!(
            root.metadata.as_ref().unwrap()["session_source"],
            json!(source)
        );
    }
}

#[test]
fn codex_trailing_injected_user_row_does_not_replace_hook_prompt() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let records = [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "session-1", "cwd": "/test/project" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg",
                "payload": { "type": "user_message", "message": "fix the timestamps" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item",
                "payload": { "type": "message", "role": "user",
                             "content": [{ "type": "input_text", "text": REVIEW_SKILL_ROW }] } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "event_msg",
                "payload": { "type": "task_complete", "turn_id": "t1" } }),
    ];
    let mut file = std::fs::File::create(&transcript).unwrap();
    for record in records {
        writeln!(file, "{}", line(record)).unwrap();
    }

    let path = transcript.to_str().unwrap();
    let reg = Registry::default_agents();
    let mut translator = reg.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let rows = reduce(
        translator
            .handle(&envelope("s", "SessionStart", path, json!({})), &ctx)
            .unwrap(),
    );

    // The injected row records the skill Codex resolved, but never becomes
    // the turn's prompt.
    let turn = find(&rows, SpanType::Task, "turn: t1");
    assert_eq!(turn.input, Some(json!("fix the timestamps")));
    assert_eq!(
        turn.metadata.as_ref().unwrap()["loaded_skill_names"],
        json!(["review"])
    );
}

#[test]
fn codex_native_prompt_ignores_surrounding_injected_user_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let records = [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "session-1", "cwd": "/test/project" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "response_item",
                "payload": { "type": "message", "role": "user",
                             "content": [{ "type": "input_text", "text": "<environment_context>injected before</environment_context>" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item",
                "payload": { "type": "message", "role": "user",
                             "content": [{ "type": "input_text", "text": "$review fix the timestamps" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "response_item",
                "payload": { "type": "message", "role": "user",
                             "content": [{ "type": "input_text", "text": REVIEW_SKILL_ROW }] } }),
        json!({ "timestamp": "2026-01-01T00:00:06Z", "type": "event_msg",
                "payload": { "type": "task_complete", "turn_id": "t1" } }),
    ];
    let mut file = std::fs::File::create(&transcript).unwrap();
    for record in records {
        writeln!(file, "{}", line(record)).unwrap();
    }

    let path = transcript.to_str().unwrap();
    let reg = Registry::default_agents();
    let mut translator = reg.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let rows = reduce(
        translator
            .handle(&envelope("s", "SessionStart", path, json!({})), &ctx)
            .unwrap(),
    );

    let turn = find(&rows, SpanType::Task, "turn: t1");
    assert_eq!(turn.input, Some(json!("$review fix the timestamps")));
    assert_eq!(
        turn.metadata.as_ref().unwrap()["loaded_skill_names"],
        json!(["review"])
    );
}

#[test]
fn codex_incremental_reads_advance_offset() {
    // Two reads: the second only sees records appended after the first.
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let tpath = transcript.to_str().unwrap();

    let reg = Registry::default_agents();
    let mut tr = reg.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };

    let mut f = std::fs::File::create(&transcript).unwrap();
    writeln!(f, "{}", line(json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta", "payload": { "id": "s", "cwd": "/x/app" } }))).unwrap();
    f.flush().unwrap();

    let first = tr
        .handle(&envelope("s", "SessionStart", tpath, json!({})), &ctx)
        .unwrap();
    assert_eq!(first.len(), 1, "first read: just the root insert");

    writeln!(f, "{}", line(json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "t1" } }))).unwrap();
    f.flush().unwrap();

    let second = tr
        .handle(&envelope("s", "UserPromptSubmit", tpath, json!({})), &ctx)
        .unwrap();
    assert_eq!(second.len(), 1, "second read: only the new turn insert");
    match &second[0] {
        SpanOp::Insert(r) => assert_eq!(r.name, "turn: t1"),
        _ => panic!("expected a turn insert"),
    }
}

/// Reproduction for a large rollout first observed through one `SessionStart`
/// hook. The source transcript stays modest, but each LLM span snapshots the
/// growing conversation history. The translator must emit bounded batches
/// instead of retaining every clone from the catch-up at once.
#[test]
fn codex_large_catch_up_emits_bounded_batches() {
    // Several catch-up budgets of transcript; output still grows
    // quadratically because each LLM span snapshots the history.
    const CALLS: usize = 64;
    const USER_BYTES: usize = 8 * 1024;

    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("large-rollout.jsonl");
    let tpath = transcript.to_str().unwrap();
    let mut file = std::fs::File::create(&transcript).unwrap();
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta", "payload": { "id": "large", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "turn_context", "payload": { "model": "gpt-test" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "large-turn" } }),
    ] {
        writeln!(file, "{}", line(record)).unwrap();
    }
    let user_text = "x".repeat(USER_BYTES);
    for index in 0..CALLS {
        let timestamp = |offset: usize| {
            let seconds = 4 + index * 3 + offset;
            format!("2026-01-01T00:{:02}:{:02}Z", seconds / 60, seconds % 60)
        };
        writeln!(file, "{}", line(json!({
            "timestamp": timestamp(0),
            "type": "response_item",
            "payload": { "type": "message", "role": "user", "content": [{ "type": "output_text", "text": user_text }] }
        }))).unwrap();
        writeln!(file, "{}", line(json!({
            "timestamp": timestamp(1),
            "type": "response_item",
            "payload": { "type": "message", "role": "assistant", "content": [{ "type": "output_text", "text": "ok" }] }
        }))).unwrap();
        writeln!(file, "{}", line(json!({
            "timestamp": timestamp(2),
            "type": "event_msg",
            "payload": { "type": "token_count", "info": { "last_token_usage": { "input_tokens": 1, "output_tokens": 1 } } }
        }))).unwrap();
    }
    file.flush().unwrap();

    let reg = Registry::default_agents();
    let mut translator = reg.create("codex", "large");
    let ctx = SessionCtx {
        session_id: "large".into(),
        config: None,
    };
    let mut next = Some(
        translator
            .handle(&envelope("large", "SessionStart", tpath, json!({})), &ctx)
            .unwrap(),
    );
    let mut batches = 0;
    let mut total_llms = 0;
    let mut total_llm_inputs = 0;
    let mut largest_batch_inputs = 0;
    while let Some(ops) = next {
        batches += 1;
        let batch_inputs = ops
            .iter()
            .filter_map(|op| match op {
                SpanOp::Insert(row) if row.span_type == SpanType::Llm => row.input.as_ref(),
                _ => None,
            })
            .map(|input| serde_json::to_vec(input).unwrap().len())
            .sum::<usize>();
        total_llms += ops
            .iter()
            .filter(|op| matches!(op, SpanOp::Insert(row) if row.span_type == SpanType::Llm))
            .count();
        total_llm_inputs += batch_inputs;
        largest_batch_inputs = largest_batch_inputs.max(batch_inputs);
        next = translator.drain_pending(&ctx).unwrap();
    }

    eprintln!(
        "reproduction: rollout={} bytes, {batches} batches, total llm inputs={} bytes, largest batch={} bytes",
        std::fs::metadata(&transcript).unwrap().len(),
        total_llm_inputs,
        largest_batch_inputs,
    );
    assert_eq!(total_llms, CALLS);
    assert!(batches > 4, "large rollout must be drained incrementally");
    assert!(
        largest_batch_inputs * 3 < total_llm_inputs,
        "each emitted batch must stay a small fraction of the catch-up"
    );
}

#[test]
fn codex_import_checkpoints_preserve_native_turn_boundaries() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let tpath = transcript.to_str().unwrap();
    for value in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta", "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg", "payload": { "type": "task_complete", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "t2" } }),
    ] {
        append(&transcript, value);
    }

    let reg = Registry::default_agents();
    let mut translator = reg.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let first = translator
        .handle(
            &envelope(
                "s",
                "ImportCheckpoint",
                tpath,
                json!({ "_bt_import_through_ms": 1_767_225_603_000_i64 }),
            ),
            &ctx,
        )
        .unwrap();
    assert!(first
        .iter()
        .any(|op| matches!(op, SpanOp::Insert(row) if row.name == "turn: t1")));
    assert!(!first
        .iter()
        .any(|op| matches!(op, SpanOp::Insert(row) if row.name == "turn: t2")));

    let second = translator
        .handle(
            &envelope(
                "s",
                "ImportCheckpoint",
                tpath,
                json!({ "_bt_import_through_ms": 1_767_225_604_000_i64 }),
            ),
            &ctx,
        )
        .unwrap();
    assert!(second
        .iter()
        .any(|op| matches!(op, SpanOp::Insert(row) if row.name == "turn: t2")));
}

#[test]
fn codex_stop_closes_turn_before_late_task_complete() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let tpath = transcript.to_str().unwrap();
    for v in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg",
                "payload": { "type": "user_message", "message": "say done" } }),
    ] {
        append(&transcript, v);
    }

    let reg = Registry::default_agents();
    let mut tr = reg.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let mut stop = envelope(
        "s",
        "Stop",
        tpath,
        json!({ "last_assistant_message": "done" }),
    );
    stop.ts_ms = 1_767_225_604_000;
    let mut ops = tr.handle(&stop, &ctx).unwrap();
    ops.extend(tr.flush(&ctx).unwrap());
    let rows = reduce(ops);

    let turn = find(&rows, SpanType::Task, "turn: t1");
    assert_eq!(
        turn.end_ms,
        Some(stop.ts_ms),
        "Stop hook closes the active turn"
    );
    assert_eq!(turn.output, Some(json!("done")));
}

#[test]
fn codex_stop_preserves_reply_when_end_precedes_start() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    append(
        &transcript,
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
    );
    let mut stop = envelope(
        "s",
        "Stop",
        transcript.to_str().unwrap(),
        json!({ "last_assistant_message": "done" }),
    );
    stop.ts_ms = 1_767_225_601_999;
    let mut translator = Registry::default_agents().create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let rows = reduce(translator.handle(&stop, &ctx).unwrap());
    let turn = find(&rows, SpanType::Task, "turn: t1");
    assert_eq!(turn.start_ms, Some(1_767_225_602_000));
    assert_eq!(turn.end_ms, None);
    assert_eq!(turn.output, Some(json!("done")));
}

fn write_transcript_with_unanswered_turn(path: &std::path::Path, thread_id: &str) {
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": thread_id, "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "answered" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg",
                "payload": { "type": "task_complete", "turn_id": "answered",
                             "last_agent_message": "done" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "unanswered" } }),
    ] {
        append(path, record);
    }
}

#[test]
fn codex_finalize_omits_end_for_turn_started_after_last_reply() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    write_transcript_with_unanswered_turn(&transcript, "s");
    let mut translator = Registry::default_agents().create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let start = envelope("s", "SessionStart", transcript.to_str().unwrap(), json!({}));
    let mut ops = translator.handle(&start, &ctx).unwrap();
    ops.extend(translator.finalize(&ctx).unwrap());
    let rows = reduce(ops);

    assert_eq!(
        find(&rows, SpanType::Task, "turn: answered").end_ms,
        Some(1_767_225_603_000)
    );
    let unanswered = find(&rows, SpanType::Task, "turn: unanswered");
    assert_eq!(unanswered.start_ms, Some(1_767_225_604_000));
    assert_eq!(unanswered.end_ms, None);
}

#[test]
fn codex_later_stop_extends_session_root_through_resumed_turn() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let path = transcript.to_str().unwrap();
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg",
                "payload": { "type": "task_complete", "turn_id": "t1" } }),
    ] {
        append(&transcript, record);
    }

    let reg = Registry::default_agents();
    let mut translator = reg.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let mut ops = translator
        .handle(&envelope("s", "Stop", path, json!({})), &ctx)
        .unwrap();

    for record in [
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t2" } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "event_msg",
                "payload": { "type": "task_complete", "turn_id": "t2" } }),
    ] {
        append(&transcript, record);
    }
    ops.extend(
        translator
            .handle(&envelope("s", "Stop", path, json!({})), &ctx)
            .unwrap(),
    );
    ops.extend(translator.flush(&ctx).unwrap());

    let root_refresh_keys = ops
        .iter()
        .filter_map(|op| match op {
            SpanOp::Insert(row) | SpanOp::Merge(row) => row.late_merge_key.as_deref(),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        root_refresh_keys,
        ["session:stop:1767225603000", "session:stop:1767225605000"]
    );

    let rows = reduce(ops);
    let root = find(&rows, SpanType::Task, "codex: app");
    assert_eq!(root.end_ms, Some(1_767_225_605_000));
}

// ---- compaction & subagent coverage --------------------------------------

fn append(path: &std::path::Path, v: Value) {
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    writeln!(f, "{}", line(v)).unwrap();
}

fn configured_ctx(session_id: &str, additional_metadata: Value) -> SessionCtx {
    SessionCtx {
        session_id: session_id.into(),
        config: Some(SessionConfig {
            auth: BackendAuth {
                token: "test-token".into(),
                api_url: None,
                app_url: None,
                org_name: None,
                org_id: None,
            },
            destination: Some(bt_daemon::wire::TraceDestination::ProjectLogs {
                project_id: None,
                project_name: Some("team-project".into()),
            }),
            flush_mode: FlushMode::FireAndForget,
            additional_metadata: Some(additional_metadata),
            tags: ["ci".into(), "docs".into()].into_iter().collect(),
            span_plugins: Vec::new(),
        }),
    }
}

#[test]
fn codex_attached_root_uses_the_external_trace_root() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("attached.jsonl");
    write_transcript(&transcript);
    let path = transcript.to_str().unwrap();

    let mut translator = Registry::default_agents().create("codex", "attached");
    let mut ctx = configured_ctx("attached", json!({}));
    let mut components = SpanComponents::new(SpanObjectType::ProjectLogs);
    components.span_id = Some("external-parent".parse().unwrap());
    components.root_span_id = Some("external-root".parse().unwrap());
    ctx.config.as_mut().unwrap().destination = Some(TraceDestination::ParentSpan { components });

    let rows = reduce(
        translator
            .handle(&envelope("attached", "SessionStart", path, json!({})), &ctx)
            .unwrap(),
    );
    let root = find(&rows, SpanType::Task, "codex: myapp");
    assert_ne!(root.span_id, root.root_span_id);
    assert_eq!(root.root_span_id, "external-root");
    assert_eq!(root.parent_span_ids, vec!["external-parent"]);
    assert!(rows.values().all(|row| row.root_span_id == "external-root"));
}

#[test]
fn late_task_complete_is_correlated_by_turn_id() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let path = transcript.to_str().unwrap();
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
    ] {
        append(&transcript, record);
    }

    let reg = Registry::default_agents();
    let mut translator = reg.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let mut ops = translator
        .handle(&envelope("s", "SessionStart", path, json!({})), &ctx)
        .unwrap();
    let mut stop = envelope(
        "s",
        "Stop",
        path,
        json!({ "turn_id": "t1", "last_assistant_message": "one" }),
    );
    stop.ts_ms = 1_767_225_602_500;
    ops.extend(translator.handle(&stop, &ctx).unwrap());

    // t2 begins before Codex appends t1's delayed task_complete.
    append(
        &transcript,
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t2" } }),
    );
    append(
        &transcript,
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "event_msg",
                "payload": { "type": "task_complete", "turn_id": "t1",
                             "last_agent_message": "one" } }),
    );
    ops.extend(
        translator
            .handle(&envelope("s", "UserPromptSubmit", path, json!({})), &ctx)
            .unwrap(),
    );

    assert_merges_preserve_insert_identity(&ops);
    let rows = reduce(ops);
    let t1 = find(&rows, SpanType::Task, "turn: t1");
    let t2 = find(&rows, SpanType::Task, "turn: t2");
    assert!(t1.end_ms.is_some());
    assert_eq!(t1.output, Some(json!("one")));
    assert_eq!(t2.end_ms, None, "late t1 completion must not close t2");
}

#[test]
fn root_preserves_config_input_and_git_metadata() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    std::fs::create_dir(&repo).unwrap();
    let git = |args: &[&str]| {
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(args)
            .status()
            .unwrap();
        assert!(status.success(), "git command failed: {args:?}");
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

    let transcript = tmp.path().join("rollout.jsonl");
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "s", "cwd": repo, "cli_version": "1.2.3" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "turn_context",
                "payload": { "model": "gpt-5.5", "cwd": repo } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item",
                "payload": { "type": "message", "role": "assistant",
                             "content": [{ "type": "output_text", "text": "working" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "event_msg",
                "payload": { "type": "token_count", "info": { "last_token_usage": {
                    "input_tokens": 1, "output_tokens": 1
                } } } }),
    ] {
        append(&transcript, record);
    }

    let reg = Registry::default_agents();
    let mut translator = reg.create("codex", "s");
    let ctx = configured_ctx("s", json!({ "team": "platform", "model": "wrong" }));
    let rows = reduce(
        translator
            .handle(
                &envelope(
                    "s",
                    "SessionStart",
                    transcript.to_str().unwrap(),
                    json!({ "source": "resume", "permission_mode": "acceptEdits" }),
                ),
                &ctx,
            )
            .unwrap(),
    );
    let root = find(&rows, SpanType::Task, "codex: repo");
    let metadata = root.metadata.as_ref().unwrap();
    assert_eq!(metadata["team"], json!("platform"));
    assert_eq!(metadata["model"], json!("gpt-5.5"));
    assert_eq!(metadata["project"], json!("team-project"));
    assert_eq!(
        metadata["git_origin_url"],
        json!("https://example.com/acme/app.git")
    );
    assert_eq!(metadata["git_branch"], json!("main"));
    assert_eq!(metadata["git_commit_sha"], json!(commit));
    assert_eq!(root.input.as_ref().unwrap()["model"], json!("gpt-5.5"));
    assert_eq!(root.input.as_ref().unwrap()["source"], json!("resume"));
    assert_eq!(root.input.as_ref().unwrap()["cwd"], json!(repo));
    assert_eq!(root.tags, Some(vec!["ci".into(), "docs".into()]));
    assert!(rows.values().all(|row| {
        let metadata = row.metadata.as_ref().and_then(Value::as_object).unwrap();
        metadata.get("git_origin_url") == Some(&json!("https://example.com/acme/app.git"))
            && metadata.get("git_branch") == Some(&json!("main"))
            && metadata.get("git_commit_sha") == Some(&json!(commit))
    }));
}

#[test]
fn tool_and_llm_payloads_preserve_original_contract() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let path = transcript.to_str().unwrap();
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "turn_context",
                "payload": { "model": "gpt-5.5" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "event_msg",
                "payload": { "type": "user_message", "message": "$review inspect this" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item",
                "payload": { "type": "message", "role": "user",
                             "content": [{ "type": "input_text", "text": "$review inspect this" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item",
                "payload": { "type": "message", "role": "user",
                             "content": [{ "type": "input_text", "text": REVIEW_SKILL_ROW }] } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "response_item",
                "payload": { "type": "function_call", "call_id": "c1", "name": "exec_command",
                             "arguments": "{\"cmd\":\"cat /tmp/review/SKILL.md\",\"sandbox_permissions\":\"require_escalated\",\"justification\":\"Need access\",\"prefix_rule\":[\"cat\"]}",
                             "metadata": { "turn_id": "t1" } } }),
        json!({ "timestamp": "2026-01-01T00:00:06Z", "type": "event_msg",
                "payload": { "type": "token_count", "info": { "last_token_usage": {
                    "input_tokens": 10, "output_tokens": 2, "cost": 0.25
                } } } }),
        json!({ "timestamp": "2026-01-01T00:00:07Z", "type": "response_item",
                "payload": { "type": "function_call_output", "call_id": "c1",
                             "output": { "status": "failed", "error": "boom" } } }),
        json!({ "timestamp": "2026-01-01T00:00:08Z", "type": "response_item",
                "payload": { "type": "message", "role": "assistant",
                             "content": [{ "type": "output_text", "text": "Recovered" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:09Z", "type": "event_msg",
                "payload": { "type": "token_count", "info": { "last_token_usage": {} } } }),
        json!({ "timestamp": "2026-01-01T00:00:10Z", "type": "event_msg",
                "payload": { "type": "task_complete", "turn_id": "t1",
                             "last_agent_message": "done" } }),
    ] {
        append(&transcript, record);
    }

    let reg = Registry::default_agents();
    let mut translator = reg.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let rows = reduce(
        translator
            .handle(&envelope("s", "SessionStart", path, json!({})), &ctx)
            .unwrap(),
    );

    let turn = find(&rows, SpanType::Task, "turn: t1");
    assert_eq!(turn.input, Some(json!("$review inspect this")));
    assert_eq!(
        turn.metadata.as_ref().unwrap()["loaded_skill_names"],
        json!(["review"])
    );

    let tool = find(&rows, SpanType::Tool, "exec_command");
    assert!(tool.input.as_ref().unwrap().is_string());
    let metadata = tool.metadata.as_ref().unwrap();
    assert_eq!(metadata["tool_name"], json!("exec_command"));
    assert_eq!(metadata["call_id"], json!("c1"));
    assert_eq!(metadata["turn_id"], json!("t1"));
    assert!(metadata.get("tool_kind").is_none());
    assert!(metadata.get("skill_name").is_none());
    assert!(metadata.get("skill_path").is_none());
    assert!(metadata.get("skill_load_trigger").is_none());
    assert_eq!(
        metadata["permission"]["sandbox_permissions"],
        json!("require_escalated")
    );
    assert_eq!(
        metadata["permission"]["justification"],
        json!("Need access")
    );
    assert_eq!(metadata["permission"]["prefix_rule"], json!(["cat"]));
    assert_eq!(metadata["tool_approval"], json!("approved"));
    assert_eq!(tool.tags, Some(vec!["permission-request".into()]));
    assert_eq!(tool.error.as_deref(), Some("boom"));

    let llms: Vec<&SpanRow> = rows
        .values()
        .filter(|row| row.span_type == SpanType::Llm)
        .collect();
    assert_eq!(llms.len(), 2);
    let first = llms
        .iter()
        .copied()
        .find(|row| {
            row.output
                .as_ref()
                .and_then(|output| output.get("tool_calls"))
                .is_some()
        })
        .expect("LLM that emitted the tool call");
    let second = llms
        .iter()
        .copied()
        .find(|row| {
            row.input
                .as_ref()
                .and_then(Value::as_array)
                .is_some_and(|input| {
                    input
                        .iter()
                        .any(|message| message.get("tool_calls").is_some())
                })
        })
        .expect("LLM that received the tool call result");
    assert_ne!(first.span_id, second.span_id);
    assert!(first
        .input
        .as_ref()
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .all(|message| message.get("tool_calls").is_none()));
    assert_eq!(
        first.output.as_ref().unwrap()["tool_calls"][0]["function"]["arguments"],
        json!("{\"cmd\":\"cat /tmp/review/SKILL.md\",\"sandbox_permissions\":\"require_escalated\",\"justification\":\"Need access\",\"prefix_rule\":[\"cat\"]}")
    );
    assert_eq!(first.metrics.as_ref().unwrap()["cost"], json!(0.25));
    assert_eq!(
        first.metrics.as_ref().unwrap()["estimated_cost"],
        json!(0.25)
    );
    let second_input = second.input.as_ref().unwrap().as_array().unwrap();
    assert_eq!(second_input.last().unwrap()["role"], json!("tool"));
    assert_eq!(second_input.last().unwrap()["tool_call_id"], json!("c1"));
    assert_eq!(
        second.metadata.as_ref().unwrap()["usage_unavailable_reason"],
        json!("codex_token_count_missing_usage")
    );
}

#[test]
fn codex_successful_structured_tool_outputs_do_not_populate_error() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "response_item",
                "payload": { "type": "function_call", "call_id": "c1", "name": "first_tool",
                             "arguments": "{}", "metadata": { "turn_id": "t1" } } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item",
                "payload": { "type": "function_call_output", "call_id": "c1",
                             "output": { "result": "ok", "error": null } } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "response_item",
                "payload": { "type": "function_call", "call_id": "c2", "name": "second_tool",
                             "arguments": "{}", "metadata": { "turn_id": "t1" } } }),
        json!({ "timestamp": "2026-01-01T00:00:06Z", "type": "response_item",
                "payload": { "type": "function_call_output", "call_id": "c2",
                             "output": { "result": "ok", "error": "" } } }),
        json!({ "timestamp": "2026-01-01T00:00:07Z", "type": "response_item",
                "payload": { "type": "function_call", "call_id": "c3", "name": "third_tool",
                             "arguments": "{}", "metadata": { "turn_id": "t1" } } }),
        json!({ "timestamp": "2026-01-01T00:00:08Z", "type": "response_item",
                "payload": { "type": "function_call_output", "call_id": "c3",
                             "output": { "result": "ok", "error": false } } }),
        json!({ "timestamp": "2026-01-01T00:00:09Z", "type": "response_item",
                "payload": { "type": "function_call", "call_id": "c4", "name": "fourth_tool",
                             "arguments": "{}", "metadata": { "turn_id": "t1" } } }),
        json!({ "timestamp": "2026-01-01T00:00:10Z", "type": "response_item",
                "payload": { "type": "function_call_output", "call_id": "c4",
                             "output": { "error": true } } }),
        json!({ "timestamp": "2026-01-01T00:00:11Z", "type": "event_msg",
                "payload": { "type": "task_complete", "turn_id": "t1",
                             "last_agent_message": "done" } }),
    ] {
        append(&transcript, record);
    }
    let registry = Registry::default_agents();
    let mut translator = registry.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let rows = reduce(
        translator
            .handle(
                &envelope("s", "SessionStart", transcript.to_str().unwrap(), json!({})),
                &ctx,
            )
            .unwrap(),
    );

    for name in ["first_tool", "second_tool", "third_tool"] {
        let tool = find(&rows, SpanType::Tool, name);
        assert_eq!(tool.error, None, "{name} should be successful");
        assert_eq!(tool.output.as_ref().unwrap()["result"], json!("ok"));
    }
    assert_eq!(
        find(&rows, SpanType::Tool, "fourth_tool").error.as_deref(),
        Some("Tool execution failed")
    );
}

/// Exercise the public translator with the native code-mode output shape.
fn exec_output(result: Value) -> Value {
    json!([
        {"type":"input_text","text":"Script completed\nWall time 0.2 seconds\nOutput:\n"},
        {"type":"input_text","text":result.to_string()}
    ])
}

fn translate_tool_output(name: &str, output: Value) -> SpanRow {
    let rows = translate_rollout(vec![
        json!({"timestamp":"2026-01-01T00:00:01Z","type":"session_meta","payload":{"id":"s","cwd":"/x/app"}}),
        json!({"timestamp":"2026-01-01T00:00:02Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}),
        json!({"timestamp":"2026-01-01T00:00:03Z","type":"response_item","payload":{"type":"custom_tool_call","name":name,"call_id":"c1","input":"text(await tools.exec_command({cmd:'git commit'}));"}}),
        json!({"timestamp":"2026-01-01T00:00:04Z","type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"c1","output":output}}),
        json!({"timestamp":"2026-01-01T00:00:05Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t1"}}),
    ]);
    find(&rows, SpanType::Tool, name).clone()
}

#[test]
fn codex_nested_command_failures_survive_wrapper_success() {
    // Sanitized shape of SDK-708's completed write_stdin result, Codex 0.158.
    let output = exec_output(json!({
        "chunk_id":"a1b8b4", "wall_time_seconds":0.00001,
        "exit_code":1, "original_token_count":291,
        "output":"Passed\nDetect hardcoded secrets........Failed\n- hook id: gitleaks\n- exit code: 1\n"
    }));
    let tool = translate_tool_output("exec", output.clone());
    assert_eq!(tool.error.as_deref(), Some("Command exited with code 1"));
    assert_eq!(tool.output, Some(output));
    let metadata = tool.metadata.unwrap();
    assert_eq!(metadata["wrapper_outcome"], "completed");
    assert_eq!(
        metadata["command_outcomes"],
        json!([{"outcome":"nonzero_exit","exit_code":1}])
    );
}

#[test]
fn codex_command_result_formats_preserve_outcomes() {
    let failed = json!([{"outcome":"nonzero_exit","exit_code":2}]);
    let success = json!([{"outcome":"success","exit_code":0}]);
    let mut multiple = exec_output(Value::Null);
    multiple[1]["text"] = json!(format!(
        "{}\n{}\n{}",
        json!({"status":"fulfilled","value":{"exit_code":2,"output":"no matches"}}),
        json!({"result":{"exit_code":0,"output":"ok"}}),
        json!({"status":"rejected","reason":"command launch failed"}),
    ));
    // Each case covers a different native envelope or a false-positive boundary.
    // PR #71's test above already covers null, blank, and false error members.
    for (name, output, error, commands) in [
        ("functions.exec_command", json!({"exit_code":2,"output":"bad command"}), Some("Command exited with code 2"), failed.clone()),
        ("shell", json!(r#"{"exitCode":2,"output":"bad command"}"#), Some("Command exited with code 2"), failed.clone()),
        ("exec_command", json!("Chunk ID: abc\nWall time: 0.1 seconds\nProcess exited with code 2\nFinal output:\nbad command"), Some("Command exited with code 2"), failed.clone()),
        ("exec_command", json!("Exit code 2\nbad command"), Some("Command exited with code 2"), failed.clone()),
        ("exec", json!("Script completed\nWall time 0.1 seconds\nOutput:\n{\"exit_code\":2,\"output\":\"bad command\"}"), Some("Command exited with code 2"), failed),
        ("exec", multiple, Some("Command exited with code 2"), json!([{"outcome":"nonzero_exit","exit_code":2},{"outcome":"success","exit_code":0},{"outcome":"rejected"}])),
        ("exec", exec_output(json!([{"status":"rejected","reason":{"message":"command launch failed"}},{"status":"fulfilled","value":{"exit_code":0,"output":"ok"}}])), Some("command launch failed"), json!([{"outcome":"rejected"},{"outcome":"success","exit_code":0}])),
        ("exec", exec_output(json!({"status":"rejected","reason":{}})), Some("Tool promise rejected"), json!([{"outcome":"rejected"}])),
        ("exec", exec_output(json!({"exit_code":0,"error":null,"output":"{\"exit_code\":1,\"error\":\"example\"}","stderr":"Error: harmless diagnostic"})), None, success.clone()),
        ("exec_command", json!("Chunk ID: abc\nProcess exited with code 0\nFinal output:\nProcess exited with code 1\n{\"exit_code\":1}"), None, success),
        ("exec_command", json!("Chunk ID: abc\nFinal output:\n{\"exit_code\":1}"), None, Value::Null),
        ("exec_command", json!("Chunk ID: abc\nOutput:\nProcess exited with code 1\n{\"exit_code\":1}"), None, Value::Null),
        ("read_document", json!({"content":[{"type":"text","text":"{\"exit_code\":1}"}]}), None, Value::Null),
        ("read_document", json!(r#"{"exit_code":1,"output":"an example"}"#), None, Value::Null),
        ("exec_command", json!({"status":"cancelled","exit_code":130,"output":"user cancelled"}), None, json!([{"outcome":"interrupted","exit_code":130}])),
        ("exec", exec_output(json!({"status":"interrupted","output":"user interrupted"})), None, json!([{"outcome":"interrupted"}])),
        ("exec_command", json!({"session_id":77,"exit_code":null,"output":""}), None, json!([{"outcome":"running","session_id":77}])),
        ("exec_command", json!("Error: sandbox denied execution"), Some("Error: sandbox denied execution"), Value::Null),
    ] {
        let tool = translate_tool_output(name, output.clone());
        assert_eq!(tool.error.as_deref(), error, "{name}: {output}");
        assert_eq!(tool.output, Some(output));
        let metadata = tool.metadata.unwrap();
        assert_eq!(metadata["command_outcomes"], commands, "{name}");
        let interrupted = commands.as_array().is_some_and(|values| values.iter().any(|v| v["outcome"]=="interrupted"));
        assert_eq!(metadata.get("outcome").and_then(Value::as_str), interrupted.then_some("interrupted"));
    }
}

#[test]
fn codex_command_polling_records_the_terminal_result() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let path = transcript.to_str().unwrap();
    let initial_output = exec_output(json!({"session_id":38764,"output":""}));
    for record in [
        json!({"timestamp":"2026-01-01T00:00:01Z","type":"session_meta","payload":{"id":"s","cwd":"/x/app"}}),
        json!({"timestamp":"2026-01-01T00:00:02Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}),
        json!({"timestamp":"2026-01-01T00:00:03Z","type":"response_item","payload":{"type":"custom_tool_call","name":"exec","call_id":"start","input":"text(await tools.exec_command({cmd:'git commit'}));"}}),
        json!({"timestamp":"2026-01-01T00:00:04Z","type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"start","output":initial_output}}),
        json!({"timestamp":"2026-01-01T00:00:05Z","type":"response_item","payload":{"type":"custom_tool_call","name":"exec","call_id":"poll","input":"text(await tools.write_stdin({session_id:38764,chars:''}));"}}),
    ] {
        append(&transcript, record);
    }
    let mut translator = Registry::default_agents().create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let mut ops = translator
        .handle(&envelope("s", "SessionStart", path, json!({})), &ctx)
        .unwrap();
    let before = reduce(ops.clone());
    let start = before
        .values()
        .find(|r| r.metadata.as_ref().is_some_and(|m| m["call_id"] == "start"))
        .unwrap();
    assert_eq!(start.error, None);
    assert_eq!(
        start.metadata.as_ref().unwrap()["command_outcomes"][0]["outcome"],
        "running"
    );
    let output = exec_output(json!({"chunk_id":"a1b8b4","exit_code":1,"output":"gitleaks failed"}));
    append(
        &transcript,
        json!({"timestamp":"2026-01-01T00:00:06Z","type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"poll","output":output}}),
    );
    append(
        &transcript,
        json!({"timestamp":"2026-01-01T00:00:07Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t1"}}),
    );
    ops.extend(translator.checkpoint(&ctx).unwrap());
    // A repeated checkpoint must neither duplicate results nor lose the failure.
    ops.extend(translator.checkpoint(&ctx).unwrap());
    let after = reduce(ops);
    let poll = after
        .values()
        .find(|r| r.metadata.as_ref().is_some_and(|m| m["call_id"] == "poll"))
        .unwrap();
    assert_eq!(poll.error.as_deref(), Some("Command exited with code 1"));
    assert_eq!(poll.output, Some(output));
    assert_eq!(
        poll.metadata.as_ref().unwrap()["wrapper_outcome"],
        "completed"
    );
    assert_eq!(
        poll.metadata.as_ref().unwrap()["command_outcomes"],
        json!([{"outcome":"nonzero_exit","exit_code":1}])
    );
    assert_eq!(
        after
            .values()
            .filter(|r| r.span_type == SpanType::Tool)
            .count(),
        2
    );
    // Replaying the full durable transcript gives the same outcome and span IDs.
    let mut replay = Registry::default_agents().create("codex", "s");
    let replayed = reduce(
        replay
            .handle(&envelope("s", "SessionStart", path, json!({})), &ctx)
            .unwrap(),
    );
    let replayed_poll = &replayed[&poll.span_id];
    assert_eq!(replayed_poll.error, poll.error);
    assert_eq!(replayed_poll.metadata, poll.metadata);
}

#[test]
fn codex_mcp_error_results_keep_the_content_text() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "response_item",
                "payload": { "type": "function_call", "call_id": "c1", "name": "mcp_tool",
                             "arguments": "{}", "metadata": { "turn_id": "t1" } } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item",
                "payload": { "type": "function_call_output", "call_id": "c1",
                             "output": { "isError": true, "content": [
                                 { "type": "text", "text": "Could not resolve to an issue or pull request with the number of 355." }
                             ] } } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "event_msg",
                "payload": { "type": "task_complete", "turn_id": "t1",
                             "last_agent_message": "done" } }),
    ] {
        append(&transcript, record);
    }
    let registry = Registry::default_agents();
    let mut translator = registry.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let rows = reduce(
        translator
            .handle(
                &envelope("s", "SessionStart", transcript.to_str().unwrap(), json!({})),
                &ctx,
            )
            .unwrap(),
    );
    assert_eq!(
        find(&rows, SpanType::Tool, "mcp_tool").error.as_deref(),
        Some("Could not resolve to an issue or pull request with the number of 355.")
    );
}

#[test]
fn missing_tool_output_is_an_error() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "response_item",
                "payload": { "type": "function_call", "call_id": "c1", "name": "shell",
                             "arguments": "{}", "metadata": { "turn_id": "t1" } } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "event_msg",
                "payload": { "type": "task_complete", "turn_id": "t1",
                             "last_agent_message": "done" } }),
    ] {
        append(&transcript, record);
    }
    let reg = Registry::default_agents();
    let mut translator = reg.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let rows = reduce(
        translator
            .handle(
                &envelope("s", "SessionStart", transcript.to_str().unwrap(), json!({})),
                &ctx,
            )
            .unwrap(),
    );
    let tool = find(&rows, SpanType::Tool, "shell");
    assert_eq!(
        tool.error.as_deref(),
        Some("Tool output missing before turn ended")
    );
    assert_eq!(
        tool.metadata.as_ref().unwrap()["tool_approval"],
        json!("approved")
    );
    assert!(
        tool.metadata.as_ref().unwrap().get("outcome").is_none(),
        "missing output does not establish cancellation"
    );
}

#[test]
fn codex_compaction_relabels_turn_and_adds_compaction_llm() {
    let tmp = tempfile::tempdir().unwrap();
    let t = tmp.path().join("rollout.jsonl");
    let tpath = t.to_str().unwrap();
    for v in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta", "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "turn_context", "payload": { "model": "gpt-5.5" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "compacted", "payload": {
            "window_id": "w1",
            "replacement_history": [
                { "role": "user", "content": "kept" },
                { "type": "compaction", "encrypted_content": "opaque" }
            ]
        } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "event_msg", "payload": { "type": "token_count", "info": { "last_token_usage": { "input_tokens": 5000, "output_tokens": 50 } } } }),
    ] {
        append(&t, v);
    }

    let reg = Registry::default_agents();
    let mut tr = reg.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };

    let mut ops = Vec::new();
    ops.extend(
        tr.handle(&envelope("s", "SessionStart", tpath, json!({})), &ctx)
            .unwrap(),
    );
    // PostCompact closes the compaction turn and supplies the trigger.
    let mut post_compact = envelope(
        "s",
        "PostCompact",
        tpath,
        json!({ "turn_id": "t1", "trigger": "auto" }),
    );
    post_compact.ts_ms = 1_767_225_606_000;
    ops.extend(tr.handle(&post_compact, &ctx).unwrap());
    assert_merges_preserve_insert_identity(&ops);
    // Compaction discovered only during catch-up opened as a turn, so its
    // synthetic llm span follows that turn's ownership.
    assert!(assert_turn_lineage(&ops, |row| row.is_turn) >= 2);
    let rows = reduce(ops);

    let compaction = find(&rows, SpanType::Task, "compaction");
    assert!(compaction
        .tags
        .as_ref()
        .unwrap()
        .contains(&"compaction".to_string()));
    assert_eq!(
        compaction.metadata.as_ref().unwrap()["compaction"]["trigger"],
        json!("auto")
    );
    assert!(
        compaction.end_ms.is_some(),
        "compaction turn closed by PostCompact"
    );

    // The synthetic compaction llm span carries before/after context + metrics.
    let llm = find(&rows, SpanType::Llm, "gpt-5.5");
    assert_eq!(llm.parent_span_ids, vec![compaction.span_id.clone()]);
    assert!(llm.output.as_ref().unwrap()["kept_messages"].is_array());
    assert_eq!(
        llm.output.as_ref().unwrap()["summary"],
        json!("[summary unavailable — encrypted by Codex]")
    );
    assert_eq!(
        llm.output.as_ref().unwrap()["kept_messages"]
            .as_array()
            .unwrap()
            .len(),
        1,
        "encrypted compaction entry should not be exposed as a kept message"
    );
    assert_eq!(
        llm.metrics.as_ref().unwrap()["prompt_tokens"],
        json!(5000.0)
    );
    assert!(llm.end_ms.is_some());
}

#[test]
fn codex_hook_identified_compaction_is_not_a_user_turn() {
    let tmp = tempfile::tempdir().unwrap();
    let t = tmp.path().join("rollout.jsonl");
    let tpath = t.to_str().unwrap();
    for v in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta", "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "turn_context", "payload": { "model": "gpt-5.5" } }),
    ] {
        append(&t, v);
    }

    let reg = Registry::default_agents();
    let mut tr = reg.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };

    let mut ops = Vec::new();
    ops.extend(
        tr.handle(&envelope("s", "SessionStart", tpath, json!({})), &ctx)
            .unwrap(),
    );
    // PreCompact arrives before the compaction turn reaches the transcript.
    ops.extend(
        tr.handle(
            &envelope(
                "s",
                "PreCompact",
                tpath,
                json!({ "turn_id": "c1", "trigger": "auto" }),
            ),
            &ctx,
        )
        .unwrap(),
    );
    for v in [
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "c1" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "compacted", "payload": {
            "window_id": "w1",
            "replacement_history": [{ "role": "user", "content": "kept" }]
        } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "event_msg", "payload": { "type": "token_count", "info": { "last_token_usage": { "input_tokens": 5000, "output_tokens": 50 } } } }),
    ] {
        append(&t, v);
    }
    ops.extend(
        tr.handle(
            &envelope(
                "s",
                "PostCompact",
                tpath,
                json!({ "turn_id": "c1", "trigger": "auto" }),
            ),
            &ctx,
        )
        .unwrap(),
    );

    assert_merges_preserve_insert_identity(&ops);
    // Maintenance compaction must not create a chargeable user turn.
    assert_eq!(assert_turn_lineage(&ops, |row| row.is_turn), 0);
    let llm_inserted = ops
        .iter()
        .any(|op| matches!(op, SpanOp::Insert(row) if row.span_type == SpanType::Llm));
    assert!(
        llm_inserted,
        "fixture should emit the synthetic compaction llm"
    );
}

#[test]
fn codex_user_image_parts_are_preserved_in_turn_and_llm_inputs() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let inline_image = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";
    let file_id = "file-codex-image-123";
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta", "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "turn_context", "payload": { "model": "gpt-5.5" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:03.500Z", "type": "event_msg", "payload": { "type": "user_message", "message": "Describe this" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item", "payload": { "type": "message", "role": "user", "content": [
            { "type": "input_text", "text": "Describe this" },
            { "type": "input_image", "image_url": inline_image, "detail": "high" },
            { "type": "image_url", "image_url": { "url": inline_image, "detail": "low" } }
        ] } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "response_item", "payload": { "type": "message", "role": "assistant", "content": [{ "type": "output_text", "text": "A test image." }] } }),
        json!({ "timestamp": "2026-01-01T00:00:06Z", "type": "event_msg", "payload": { "type": "token_count", "info": { "last_token_usage": { "input_tokens": 10, "output_tokens": 2 } } } }),
        json!({ "timestamp": "2026-01-01T00:00:07Z", "type": "event_msg", "payload": { "type": "task_complete", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:08Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "t2" } }),
        json!({ "timestamp": "2026-01-01T00:00:09Z", "type": "response_item", "payload": { "type": "message", "role": "user", "content": [
            { "type": "input_image", "file_id": file_id }
        ] } }),
        json!({ "timestamp": "2026-01-01T00:00:10Z", "type": "response_item", "payload": { "type": "message", "role": "assistant", "content": [{ "type": "output_text", "text": "I can see the image." }] } }),
        json!({ "timestamp": "2026-01-01T00:00:11Z", "type": "event_msg", "payload": { "type": "token_count", "info": { "last_token_usage": { "input_tokens": 10, "output_tokens": 3 } } } }),
    ] {
        append(&transcript, record);
    }

    let registry = Registry::default_agents();
    let mut translator = registry.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let rows = reduce(
        translator
            .handle(
                &envelope("s", "SessionStart", transcript.to_str().unwrap(), json!({})),
                &ctx,
            )
            .unwrap(),
    );

    let first_turn = find(&rows, SpanType::Task, "turn: t1");
    assert_eq!(
        first_turn.input,
        Some(json!([
            { "type": "text", "text": "Describe this" },
            { "type": "image_url", "image_url": { "url": inline_image, "detail": "high" } },
            { "type": "image_url", "image_url": { "url": inline_image, "detail": "low" } }
        ]))
    );
    let first_llm = rows
        .values()
        .find(|row| {
            row.span_type == SpanType::Llm
                && row
                    .metadata
                    .as_ref()
                    .is_some_and(|metadata| metadata["turn_id"] == json!("t1"))
        })
        .unwrap();
    assert!(first_llm
        .input
        .as_ref()
        .unwrap()
        .to_string()
        .contains(inline_image));

    let second_turn = find(&rows, SpanType::Task, "turn: t2");
    assert_eq!(
        second_turn.input,
        Some(json!([{ "type": "input_image", "file_id": file_id }]))
    );
    let second_llm = rows
        .values()
        .find(|row| {
            row.span_type == SpanType::Llm
                && row
                    .metadata
                    .as_ref()
                    .is_some_and(|metadata| metadata["turn_id"] == json!("t2"))
        })
        .unwrap();
    assert!(second_llm
        .input
        .as_ref()
        .unwrap()
        .to_string()
        .contains(file_id));

    let replay = translator
        .handle(
            &envelope("s", "Stop", transcript.to_str().unwrap(), json!({})),
            &ctx,
        )
        .unwrap();
    assert!(
        !replay
            .iter()
            .any(|op| matches!(op, SpanOp::Insert(row) if row.span_type == SpanType::Llm)),
        "re-reading the unchanged rollout must not re-emit media-bearing LLM spans"
    );
}

#[test]
fn codex_compaction_replaces_history_for_following_llms() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta", "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "turn_context", "payload": { "model": "gpt-5.5" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item", "payload": { "type": "message", "role": "assistant", "content": [{ "type": "output_text", "text": "discard me" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "event_msg", "payload": { "type": "token_count", "info": { "last_token_usage": { "input_tokens": 10, "output_tokens": 2 } } } }),
        json!({ "timestamp": "2026-01-01T00:00:06Z", "type": "compacted", "payload": { "replacement_history": [
            { "role": "developer", "content": "retained preamble" },
            { "type": "compaction", "encrypted_content": "opaque-summary" }
        ] } }),
        json!({ "timestamp": "2026-01-01T00:00:07Z", "type": "event_msg", "payload": { "type": "token_count", "info": { "last_token_usage": { "input_tokens": 5, "output_tokens": 1 } } } }),
        json!({ "timestamp": "2026-01-01T00:00:08Z", "type": "event_msg", "payload": { "type": "task_complete", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:09Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "t2" } }),
        json!({ "timestamp": "2026-01-01T00:00:09.500Z", "type": "response_item", "payload": { "type": "message", "role": "user", "content": [{ "type": "input_text", "text": "after compaction" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:10Z", "type": "response_item", "payload": { "type": "message", "role": "assistant", "content": [{ "type": "output_text", "text": "after" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:11Z", "type": "event_msg", "payload": { "type": "token_count", "info": { "last_token_usage": { "input_tokens": 6, "output_tokens": 1 } } } }),
    ] {
        append(&transcript, record);
    }

    let registry = Registry::default_agents();
    let mut translator = registry.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let rows = reduce(
        translator
            .handle(
                &envelope("s", "SessionStart", transcript.to_str().unwrap(), json!({})),
                &ctx,
            )
            .unwrap(),
    );
    let following = rows
        .values()
        .find(|row| {
            row.span_type == SpanType::Llm
                && row
                    .metadata
                    .as_ref()
                    .is_some_and(|metadata| metadata["turn_id"] == json!("t2"))
        })
        .unwrap();
    let input = following.input.as_ref().unwrap().as_array().unwrap();
    assert_eq!(
        input,
        &[
            json!({ "type": "compaction", "encrypted_content": "opaque-summary" }),
            json!({ "role": "developer", "content": "retained preamble" }),
            json!({ "role": "user", "content": "after compaction" })
        ]
    );
}

#[test]
fn codex_tool_result_json_images_are_structured_in_following_llm_inputs() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let image = "data:image/jpeg;base64,c3ludGhldGljLWltYWdl";
    let encoded_result = serde_json::to_string(&json!([{
        "type": "input_image",
        "image_url": image,
    }]))
    .unwrap();
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta", "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "turn_context", "payload": { "model": "gpt-5.5" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item", "payload": { "type": "function_call", "call_id": "c1", "name": "screenshot", "arguments": "{}", "metadata": { "turn_id": "t1" } } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "response_item", "payload": { "type": "function_call_output", "call_id": "c1", "output": encoded_result } }),
        json!({ "timestamp": "2026-01-01T00:00:06Z", "type": "event_msg", "payload": { "type": "token_count", "info": { "last_token_usage": { "input_tokens": 10, "output_tokens": 2 } } } }),
        json!({ "timestamp": "2026-01-01T00:00:07Z", "type": "response_item", "payload": { "type": "message", "role": "assistant", "content": [{ "type": "output_text", "text": "I see the screenshot." }] } }),
        json!({ "timestamp": "2026-01-01T00:00:08Z", "type": "event_msg", "payload": { "type": "token_count", "info": { "last_token_usage": { "input_tokens": 20, "output_tokens": 4 } } } }),
    ] {
        append(&transcript, record);
    }

    let registry = Registry::default_agents();
    let mut translator = registry.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let rows = reduce(
        translator
            .handle(
                &envelope("s", "SessionStart", transcript.to_str().unwrap(), json!({})),
                &ctx,
            )
            .unwrap(),
    );
    let next_llm = rows
        .values()
        .find(|row| {
            row.span_type == SpanType::Llm
                && row
                    .metadata
                    .as_ref()
                    .is_some_and(|metadata| metadata["turn_id"] == json!("t1"))
                && row
                    .input
                    .as_ref()
                    .is_some_and(|input| input.to_string().contains(image))
                && row.end_ms.is_some()
        })
        .unwrap();
    let history = next_llm.input.as_ref().unwrap().as_array().unwrap();
    assert!(
        history.iter().any(|message| message["role"] == "tool"
            && message["content"] == json!([{"type":"input_image", "image_url":image}])),
        "JSON encoded tool results with images should remain structured in conversation history: {history:?}"
    );
}

#[test]
fn codex_untagged_replacement_history_preserves_native_order() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    for record in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta", "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "turn_context", "payload": { "model": "gpt-5.5" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "compacted", "payload": { "replacement_history": [
            { "role": "developer", "content": "first retained message" },
            { "role": "user", "content": "second retained message" },
            { "role": "assistant", "content": "third retained message" }
        ] } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "event_msg", "payload": { "type": "task_complete", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:06Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "t2" } }),
        json!({ "timestamp": "2026-01-01T00:00:07Z", "type": "response_item", "payload": { "type": "message", "role": "user", "content": [{ "type": "input_text", "text": "after compaction" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:08Z", "type": "response_item", "payload": { "type": "message", "role": "assistant", "content": [{ "type": "output_text", "text": "after" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:09Z", "type": "event_msg", "payload": { "type": "token_count", "info": { "last_token_usage": { "input_tokens": 6, "output_tokens": 1 } } } }),
    ] {
        append(&transcript, record);
    }

    let registry = Registry::default_agents();
    let mut translator = registry.create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let rows = reduce(
        translator
            .handle(
                &envelope("s", "SessionStart", transcript.to_str().unwrap(), json!({})),
                &ctx,
            )
            .unwrap(),
    );
    let following = rows
        .values()
        .find(|row| {
            row.span_type == SpanType::Llm
                && row
                    .metadata
                    .as_ref()
                    .is_some_and(|metadata| metadata["turn_id"] == json!("t2"))
        })
        .unwrap();
    assert_eq!(
        following.input.as_ref().unwrap(),
        &json!([
            { "role": "developer", "content": "first retained message" },
            { "role": "user", "content": "second retained message" },
            { "role": "assistant", "content": "third retained message" },
            { "role": "user", "content": "after compaction" }
        ])
    );
}

#[test]
fn codex_subagent_with_malformed_optional_type_nests_under_spawning_turn() {
    let tmp = tempfile::tempdir().unwrap();
    let main_t = tmp.path().join("main.jsonl");
    let sub_t = tmp.path().join("sub.jsonl");
    let main_p = main_t.to_str().unwrap();
    let sub_p = sub_t.to_str().unwrap();
    let original_sub_p = "/rollouts/subagent-a1.jsonl";
    let mirrored_subagent = || {
        json!({
            "path": original_sub_p,
            "mirror": sub_p,
            "through": std::fs::metadata(&sub_t).map(|meta| meta.len()).unwrap_or(0),
        })
    };

    // Main session opens a turn and runs a spawn_agent tool.
    for v in [
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta", "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:02Z", "type": "turn_context", "payload": { "model": "gpt-5.5" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item", "payload": { "type": "function_call", "call_id": "c1", "name": "spawn_agent", "arguments": "{}" } }),
    ] {
        append(&main_t, v);
    }

    let reg = Registry::default_agents();
    let mut tr = reg.create("codex", "s");
    let ctx = configured_ctx("s", json!({"team":"pipeline"}));

    let mut ops = Vec::new();
    // The spawn_agent transcript record is first observed on this same
    // PostToolUse. Catch-up must establish call -> turn before mapping agent_id.
    ops.extend(
        tr.handle(
            &envelope("s", "PostToolUse", main_p, json!({ "tool_name": "spawn_agent", "tool_use_id": "c1", "tool_response": { "agent_id": "a1" } })),
            &ctx,
        )
        .unwrap(),
    );
    // SubagentStart registers the subagent scope (its own transcript).
    ops.extend(
        tr.handle(
            &envelope(
                "s",
                "SubagentStart",
                main_p,
                json!({
                    "agent_id": "a1",
                    "transcript_path": original_sub_p,
                    "agent_type": { "name": "reviewer" },
                    "_bt_transcript_mirror": mirrored_subagent(),
                }),
            ),
            &ctx,
        )
        .unwrap(),
    );

    // The subagent runs and writes its own transcript.
    for v in [
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "session_meta", "payload": { "id": "a1", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:06Z", "type": "turn_context", "payload": { "model": "gpt-5.5-mini" } }),
        json!({ "timestamp": "2026-01-01T00:00:07Z", "type": "event_msg", "payload": { "type": "task_started", "turn_id": "st1" } }),
        json!({ "timestamp": "2026-01-01T00:00:08Z", "type": "response_item", "payload": { "type": "message", "role": "assistant", "content": [{ "type": "output_text", "text": "reviewed" }] } }),
        json!({ "timestamp": "2026-01-01T00:00:09Z", "type": "event_msg", "payload": { "type": "token_count", "info": { "last_token_usage": { "input_tokens": 10, "output_tokens": 3 } } } }),
        json!({ "timestamp": "2026-01-01T00:00:10Z", "type": "event_msg", "payload": { "type": "task_complete", "last_agent_message": "done" } }),
    ] {
        append(&sub_t, v);
    }

    // A subagent-scoped event (carries agent_id + its transcript_path) drives
    // the subagent catch-up, then SubagentStop closes it.
    ops.extend(
        tr.handle(
            &envelope(
                "s",
                "PostToolUse",
                main_p,
                json!({
                    "agent_id": "a1",
                    "transcript_path": original_sub_p,
                    "_bt_transcript_mirror": mirrored_subagent(),
                }),
            ),
            &ctx,
        )
        .unwrap(),
    );
    ops.extend(
        tr.handle(
            &envelope(
                "s",
                "SubagentStop",
                main_p,
                json!({
                    "agent_id": "a1",
                    "agent_transcript_path": original_sub_p,
                    "_bt_transcript_mirror": mirrored_subagent(),
                }),
            ),
            &ctx,
        )
        .unwrap(),
    );

    assert_merges_preserve_insert_identity(&ops);
    // The subagent's own turn and model call roll up to the spawning user turn.
    assert!(assert_turn_lineage(&ops, |row| row.name.starts_with("turn: ")) >= 5);
    let rows = reduce(ops);

    let root = find(&rows, SpanType::Task, "codex: app");
    let main_turn = find(&rows, SpanType::Task, "turn: t1");
    let subagent = find(&rows, SpanType::Task, "subagent: a1");
    let sub_turn = find(&rows, SpanType::Task, "turn: st1");
    assert_eq!(root.tags.as_ref().unwrap(), &["ci", "docs"]);
    assert_eq!(subagent.tags.as_ref().unwrap(), &["ci", "docs"]);
    assert!(sub_turn.tags.is_none(), "agent tags must not tag its turns");

    // Whole thing is one trace under the main root.
    for r in [main_turn, subagent, sub_turn] {
        assert_eq!(
            r.root_span_id, root.span_id,
            "span {:?} not in main trace",
            r.name
        );
    }
    // subagent root is a sibling of the spawn_agent tool, under the spawning turn.
    assert_eq!(subagent.parent_span_ids, vec![main_turn.span_id.clone()]);
    assert_eq!(
        subagent.metadata.as_ref().unwrap()["agent_type"],
        Value::Null
    );
    assert!(
        subagent.end_ms.is_some(),
        "subagent root closed by SubagentStop"
    );
    // subagent turn hangs under the subagent root.
    assert_eq!(sub_turn.parent_span_ids, vec![subagent.span_id.clone()]);
    assert_eq!(sub_turn.output, Some(json!("done")));
    // subagent's llm is its own model, under its turn.
    let sub_llm = find(&rows, SpanType::Llm, "gpt-5.5-mini");
    assert_eq!(sub_llm.parent_span_ids, vec![sub_turn.span_id.clone()]);
}

#[test]
fn codex_subagent_stop_omits_end_for_turn_started_after_last_reply() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("subagent.jsonl");
    write_transcript_with_unanswered_turn(&transcript, "a1");
    let path = transcript.to_str().unwrap();
    let mut translator = Registry::default_agents().create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let start = envelope("s", "SubagentStart", path, json!({ "agent_id": "a1" }));
    let mut ops = translator.handle(&start, &ctx).unwrap();
    let mut stop = envelope(
        "s",
        "SubagentStop",
        path,
        json!({ "agent_id": "a1", "agent_transcript_path": path }),
    );
    stop.ts_ms = 1_767_225_605_000;
    ops.extend(translator.handle(&stop, &ctx).unwrap());
    let rows = reduce(ops);

    let subagent = find(&rows, SpanType::Task, "subagent: a1");
    assert_eq!(subagent.end_ms, Some(1_767_225_603_000));
    let unanswered = find(&rows, SpanType::Task, "turn: unanswered");
    assert_eq!(unanswered.parent_span_ids, vec![subagent.span_id.clone()]);
    assert_eq!(unanswered.start_ms, Some(1_767_225_604_000));
    assert_eq!(unanswered.end_ms, None);
}

#[test]
fn codex_rollout_routing_ignores_future_fields() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let records = [
        json!({
            "timestamp": "2026-01-01T00:00:01Z",
            "type": "session_meta",
            "future_record_field": { "preserve": true },
            "payload": { "id": "session-1", "cwd": "/work/app", "future_payload_field": [1, 2] },
        }),
        json!({
            "timestamp": 1_704_067_202_000_i64,
            "type": "event_msg",
            "payload": { "type": "task_started", "turn_id": "t1", "future_event_field": {} },
        }),
        json!({
            "timestamp": "2026-01-01T00:00:03Z",
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "call_id": "c1",
                "name": "shell",
                "arguments": "{\"command\":\"pwd\"}",
                "future_response_field": "new Codex field",
            },
        }),
        json!({
            "timestamp": "2026-01-01T00:00:04Z",
            "type": "response_item",
            "payload": { "type": "function_call_output", "call_id": "c1", "output": "/work/app" },
        }),
        json!({
            "timestamp": "2026-01-01T00:00:05Z",
            "type": "event_msg",
            "payload": { "type": "task_complete", "last_agent_message": "done" },
        }),
    ];
    let mut file = std::fs::File::create(&transcript).unwrap();
    for record in records {
        writeln!(file, "{}", line(record)).unwrap();
    }

    let reg = Registry::default_agents();
    let mut translator = reg.create("codex", "sess-1");
    let ctx = SessionCtx {
        session_id: "sess-1".into(),
        config: None,
    };
    let ops = translator
        .handle(
            &envelope(
                "sess-1",
                "SessionStart",
                transcript.to_str().unwrap(),
                json!({ "source": "startup" }),
            ),
            &ctx,
        )
        .unwrap();

    let rows = reduce(ops);
    let tool = find(&rows, SpanType::Tool, "shell");
    assert_eq!(tool.input, Some(json!("{\"command\":\"pwd\"}")));
    assert_eq!(tool.output, Some(json!("/work/app")));
}

/// `end_main_root` closes the root handle on every main-scope Stop, so a later
/// `SessionStart` (resume/compact) re-merges the root through the sink's
/// stateless path. That merge must still carry the attached parent.
#[test]
fn codex_root_source_merge_after_stop_keeps_external_parent() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    write_transcript(&transcript);
    let path = transcript.to_str().unwrap();
    let mut components = SpanComponents::new(SpanObjectType::ProjectLogs);
    components.span_id = Some("external-parent".parse().unwrap());
    components.root_span_id = Some("external-root".parse().unwrap());
    let ctx = SessionCtx {
        session_id: "attached-session".into(),
        config: Some(SessionConfig {
            auth: BackendAuth {
                token: "test".into(),
                api_url: None,
                app_url: None,
                org_name: None,
                org_id: None,
            },
            destination: Some(TraceDestination::ParentSpan { components }),
            flush_mode: FlushMode::FireAndForget,
            additional_metadata: None,
            tags: Default::default(),
            span_plugins: Vec::new(),
        }),
    };
    let registry = Registry::default_agents();
    let mut translator = registry.create("codex", "attached-session");
    let mut ops = translator
        .handle(
            &envelope("attached-session", "SessionStart", path, json!({})),
            &ctx,
        )
        .unwrap();
    ops.extend(
        translator
            .handle(&envelope("attached-session", "Stop", path, json!({})), &ctx)
            .unwrap(),
    );
    // Resume in the same live session: the root handle is already closed.
    ops.extend(
        translator
            .handle(
                &envelope(
                    "attached-session",
                    "SessionStart",
                    path,
                    json!({ "source": "resume" }),
                ),
                &ctx,
            )
            .unwrap(),
    );
    ops.extend(translator.flush(&ctx).unwrap());

    let root_span_id = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.name.starts_with("codex:") => Some(row.span_id.clone()),
            _ => None,
        })
        .expect("root insert");
    let source_merge = ops
        .iter()
        .filter_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == root_span_id => Some(row),
            _ => None,
        })
        .find(|row| {
            row.metadata
                .as_ref()
                .and_then(|m| m.get("session_source"))
                .is_some()
        })
        .expect("post-Stop root source merge");
    assert_eq!(
        source_merge.parent_span_ids,
        ["external-parent"],
        "post-Stop root merge dropped the external parent"
    );
    assert_merges_preserve_insert_identity(&ops);
}

#[test]
fn codex_root_records_last_turn_output_on_stop() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    write_transcript(&transcript);
    let tpath = transcript.to_str().unwrap();

    let reg = Registry::default_agents();
    let mut tr = reg.create("codex", "sess-outcome");
    let ctx = SessionCtx {
        session_id: "sess-outcome".into(),
        config: None,
    };

    let mut ops = Vec::new();
    ops.extend(
        tr.handle(
            &envelope(
                "sess-outcome",
                "SessionStart",
                tpath,
                json!({ "source": "startup" }),
            ),
            &ctx,
        )
        .unwrap(),
    );
    ops.extend(
        tr.handle(&envelope("sess-outcome", "Stop", tpath, json!({})), &ctx)
            .unwrap(),
    );
    ops.extend(tr.flush(&ctx).unwrap());

    let rows = reduce(ops);
    let turn = find(&rows, SpanType::Task, "turn: t1");
    assert_eq!(turn.output, Some(json!("Here are the files.")));
    let root = find(&rows, SpanType::Task, "codex: myapp");
    assert_eq!(
        root.output,
        Some(json!("Here are the files.")),
        "the session outcome must land on the root span"
    );
}

#[test]
fn codex_steering_and_interleaved_tools_replay_deterministically() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    for record in [
        json!({"timestamp":"2026-01-01T00:00:01Z","type":"session_meta","payload":{"id":"s","cwd":"/x/app"}}),
        json!({"timestamp":"2026-01-01T00:00:02Z","type":"event_msg","payload":{"type":"task_started","turn_id":"t1"}}),
        json!({"timestamp":"2026-01-01T00:00:03Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Inspect files"}]}}),
        json!({"timestamp":"2026-01-01T00:00:04Z","type":"response_item","payload":{"type":"function_call","call_id":"a","name":"read_a","arguments":"{}"}}),
        json!({"timestamp":"2026-01-01T00:00:05Z","type":"response_item","payload":{"type":"function_call","call_id":"b","name":"read_b","arguments":"{}"}}),
        json!({"timestamp":"2026-01-01T00:00:05.500Z","type":"event_msg","payload":{"type":"token_count","info":{"last_token_usage":{"input_tokens":10,"output_tokens":2,"total_tokens":12}}}}),
        json!({"timestamp":"2026-01-01T00:00:06Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Also inspect tests"}]}}),
        json!({"timestamp":"2026-01-01T00:00:07Z","type":"response_item","payload":{"type":"function_call_output","call_id":"b","output":"B result"}}),
        json!({"timestamp":"2026-01-01T00:00:08Z","type":"response_item","payload":{"type":"function_call_output","call_id":"a","output":"A result"}}),
        json!({"timestamp":"2026-01-01T00:00:09Z","type":"response_item","payload":{"type":"custom_tool_call","call_id":"c","name":"exec","input":"text(await tools.exec_command({cmd:'ls'}))"}}),
        json!({"timestamp":"2026-01-01T00:00:10Z","type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"c","output":exec_output(json!({"status":"interrupted","output":"cancelled"}))}}),
        json!({"timestamp":"2026-01-01T00:00:10.500Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Done"}]}}),
        json!({"timestamp":"2026-01-01T00:00:11Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"t1"}}),
    ] {
        append(&transcript, record);
    }
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let replay = || {
        let mut translator = Registry::default_agents().create("codex", "s");
        let mut ops = translator
            .handle(
                &envelope("s", "SessionStart", transcript.to_str().unwrap(), json!({})),
                &ctx,
            )
            .unwrap();
        ops.extend(translator.flush(&ctx).unwrap());
        assert_merges_preserve_insert_identity(&ops);
        reduce(ops)
    };
    let rows = replay();
    let replayed = replay();
    assert_eq!(
        rows.keys().collect::<std::collections::HashSet<_>>(),
        replayed.keys().collect()
    );
    let turn = find(&rows, SpanType::Task, "turn: t1");
    assert_eq!(turn.input, Some(json!("Inspect files")));
    assert!(rows
        .values()
        .filter(|row| row.span_type == SpanType::Llm)
        .any(|row| row
            .input
            .as_ref()
            .is_some_and(|input| input.to_string().contains("Also inspect tests"))));
    assert!(turn.end_ms.is_some());
    for (name, output) in [("read_a", "A result"), ("read_b", "B result")] {
        let tool = find(&rows, SpanType::Tool, name);
        assert!(tool.end_ms.is_some());
        assert_eq!(tool.output, Some(json!(output)));
        assert!(
            tool.parent_span_ids.contains(&turn.span_id)
                || tool.parent_span_ids.iter().any(|id| rows
                    .get(id)
                    .is_some_and(|parent| parent.parent_span_ids.contains(&turn.span_id)))
        );
    }
    let nested = find(&rows, SpanType::Tool, "exec");
    assert!(nested.end_ms.is_some());
    assert_eq!(nested.metadata.as_ref().unwrap()["outcome"], "interrupted");
    assert_eq!(
        rows.values()
            .filter(|row| row.span_type == SpanType::Tool)
            .count(),
        3
    );
}

fn translate_rollout(records: Vec<Value>) -> HashMap<String, SpanRow> {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    for record in records {
        append(&transcript, record);
    }
    let mut translator = Registry::default_agents().create("codex", "s");
    let ctx = SessionCtx {
        session_id: "s".into(),
        config: None,
    };
    let mut ops = translator
        .handle(
            &envelope("s", "SessionStart", transcript.to_str().unwrap(), json!({})),
            &ctx,
        )
        .unwrap();
    ops.extend(translator.flush(&ctx).unwrap());
    assert_merges_preserve_insert_identity(&ops);
    reduce(ops)
}

fn prompt_records(prompt: &str) -> Vec<Value> {
    vec![
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "s", "cwd": "/x/app" } }),
        json!({ "timestamp": "2026-01-01T00:00:03Z", "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": "t1" } }),
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "event_msg",
                "payload": { "type": "user_message", "message": prompt } }),
        json!({ "timestamp": "2026-01-01T00:00:05Z", "type": "event_msg",
                "payload": { "type": "task_complete", "turn_id": "t1" } }),
    ]
}

fn loaded_skill_names(rows: &HashMap<String, SpanRow>) -> Value {
    find(rows, SpanType::Task, "turn: t1")
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("loaded_skill_names"))
        .cloned()
        .unwrap_or(json!([]))
}

#[test]
fn codex_explicit_skills_come_from_injected_skill_rows() {
    // Shell variables and an unresolved `$review` are just prompt text: only
    // the `<skill>` row Codex injects on resolving a mention requests a skill.
    let prompt = "$review this, then run `cd $base && ls` and check $HOME and $CODEX_HOME/skills";
    let rows = translate_rollout(prompt_records(prompt));
    assert_eq!(loaded_skill_names(&rows), json!([]));

    let mut records = prompt_records(prompt);
    let complete = records.pop().unwrap();
    records.push(
        json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item",
        "payload": { "type": "message", "role": "user",
                     "content": [{ "type": "input_text", "text": REVIEW_SKILL_ROW }] } }),
    );
    records.push(complete);
    let rows = translate_rollout(records);
    assert_eq!(loaded_skill_names(&rows), json!(["review"]));
}

#[test]
fn codex_script_paths_are_skills_only_inside_a_skill_directory() {
    let mut records = prompt_records("run the scripts");
    let complete = records.pop().unwrap();
    for (index, command) in [
        "bash runtime/scripts/build.sh",
        "python3 tools/scripts/scripts/gen.py",
        "python3 agent_runtime/scripts/run.py",
        "python3 /home/u/.codex/skills/.system/skill-creator/scripts/init_skill.py demo",
        "cd /repo && bash .agents/skills/release/scripts/publish.sh",
        "cat /repo/skills/review/SKILL.md && echo done",
        "echo 'example && cat /repo/skills/quoted/SKILL.md'",
        "find . -name SKILL.md",
        "echo /repo/skills/review/SKILL.md",
        "sed -i s/a/b/ /repo/skills/review/SKILL.md",
    ]
    .into_iter()
    .enumerate()
    {
        records.push(
            json!({ "timestamp": "2026-01-01T00:00:04Z", "type": "response_item",
            "payload": { "type": "function_call", "call_id": format!("c{index}"),
                         "name": "exec_command",
                         "arguments": json!({ "cmd": command }).to_string(),
                         "metadata": { "turn_id": "t1" } } }),
        );
        records.push(json!({"timestamp":"2026-01-01T00:00:05Z", "type":"response_item",
            "payload":{"type":"function_call_output","call_id":format!("c{index}"),"output":{"exit_code":0,"output":"result"}}}));
    }
    records.push(complete);
    let rows = translate_rollout(records);
    let mut skills: Vec<_> = rows
        .values()
        .filter(|row| row.span_type == SpanType::Tool)
        .filter_map(|row| {
            let metadata = row.metadata.as_ref()?;
            (metadata.get("tool_kind") == Some(&json!("skill")))
                .then(|| metadata["skill_name"].as_str().unwrap().to_string())
        })
        .collect();
    skills.sort();
    assert_eq!(skills, vec!["release", "review", "skill-creator"]);
}

#[test]
fn codex_counts_async_skill_once_on_confirmed_completion() {
    let mut records = prompt_records("run the scripts");
    let complete = records.pop().unwrap();
    for (name, id, args, output) in [
        (
            "exec_command",
            "original",
            json!({"cmd":"bash /repo/skills/async-review/scripts/run.sh"}),
            json!("Process running with session ID 123\nOutput:\nstarting"),
        ),
        (
            "exec_command",
            "unknown",
            json!({"cmd":"cat /repo/skills/unknown/SKILL.md"}),
            json!("Chunk ID: abc\nFinal output:\nunconfirmed"),
        ),
        (
            "write_stdin",
            "waiting",
            json!({"session_id":123,"chars":""}),
            json!({"session_id":123,"output":"still running"}),
        ),
        (
            "write_stdin",
            "done",
            json!({"session_id":123,"chars":""}),
            json!({"exit_code":0,"output":"finished"}),
        ),
        (
            "write_stdin",
            "again",
            json!({"session_id":123,"chars":""}),
            json!({"exit_code":0,"output":"duplicate"}),
        ),
    ] {
        records.push(json!({"timestamp":"2026-01-01T00:00:04Z","type":"response_item",
            "payload":{"type":"function_call","call_id":id,"name":name,"arguments":args.to_string(),"metadata":{"turn_id":"t1"}}}));
        records.push(
            json!({"timestamp":"2026-01-01T00:00:05Z","type":"response_item",
            "payload":{"type":"function_call_output","call_id":id,"output":output}}),
        );
    }
    records.push(complete);
    let rows = translate_rollout(records);
    let skills: Vec<_> = rows
        .values()
        .filter_map(|row| {
            let fields = row.metadata.as_ref()?;
            (fields["tool_kind"] == "skill").then_some((row, fields))
        })
        .collect();
    assert_eq!(skills.len(), 1);
    assert_eq!(skills[0].0.name, "skill: async-review");
    assert_eq!(skills[0].1["call_id"], "original");
    assert_eq!(skills[0].1["tool_name"], "exec_command");
}

// ---- idle retirement ------------------------------------------------------

fn retirement_turn_start(turn_id: &str, second: u32) -> Vec<Value> {
    vec![
        json!({ "timestamp": format!("2026-01-01T00:00:{second:02}Z"), "type": "event_msg",
                "payload": { "type": "task_started", "turn_id": turn_id } }),
        json!({ "timestamp": format!("2026-01-01T00:00:{second:02}Z"), "type": "turn_context",
                "payload": { "turn_id": turn_id, "model": "gpt-5.5" } }),
        json!({ "timestamp": format!("2026-01-01T00:00:{second:02}Z"), "type": "response_item",
                "payload": { "type": "message", "role": "user",
                             "content": [{ "type": "input_text", "text": "think, then answer" }] } }),
    ]
}

/// Records that open an LLM span: model output before its `token_count`.
fn retirement_llm_output(second: u32) -> Vec<Value> {
    vec![
        json!({ "timestamp": format!("2026-01-01T00:00:{second:02}Z"), "type": "response_item",
                "payload": { "type": "reasoning",
                             "summary": [{ "type": "summary_text", "text": "thinking" }] } }),
        json!({ "timestamp": format!("2026-01-01T00:00:{second:02}Z"), "type": "response_item",
                "payload": { "type": "message", "role": "assistant",
                             "content": [{ "type": "output_text", "text": "done" }] } }),
    ]
}

fn retirement_llm_close(second: u32) -> Vec<Value> {
    vec![
        json!({ "timestamp": format!("2026-01-01T00:00:{second:02}Z"), "type": "event_msg",
                "payload": { "type": "token_count",
                             "info": { "last_token_usage": { "input_tokens": 10, "output_tokens": 2, "total_tokens": 12 } } } }),
    ]
}

fn retirement_turn_end(second: u32) -> Vec<Value> {
    vec![
        json!({ "timestamp": format!("2026-01-01T00:00:{second:02}Z"), "type": "event_msg",
                "payload": { "type": "task_complete", "last_agent_message": "done" } }),
    ]
}

fn handle_and_drain(
    translator: &mut Box<dyn bt_daemon::AgentTranslator>,
    ctx: &SessionCtx,
    event: &Envelope,
    ops: &mut Vec<SpanOp>,
) {
    ops.extend(translator.handle(event, ctx).unwrap());
    while let Some(batch) = translator.drain_pending(ctx).unwrap() {
        ops.extend(batch);
    }
}

/// Replays Codex around one daemon retirement, mirroring
/// `ControlKind::Retire`: `hooked` records are read by a hook, `unhooked`
/// records land in the rollout after that hook, then retirement saves the
/// continuation and runs a bounded finalize catch-up. Later captured work
/// resumes from the saved state, reads `after`, and ends with a `Stop` hook.
fn replay_codex_retirement(
    hooked: Vec<Value>,
    unhooked: Vec<Value>,
    after: Vec<Value>,
) -> HashMap<String, SpanRow> {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let path = transcript.to_str().unwrap();
    let registry = Registry::default_agents();
    let ctx = SessionCtx {
        session_id: "retired".into(),
        config: None,
    };
    let mut ops = Vec::new();

    append(
        &transcript,
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "retired", "cwd": "/x/app" } }),
    );
    for record in hooked {
        append(&transcript, record);
    }
    let mut translator = registry.create("codex", "retired");
    handle_and_drain(
        &mut translator,
        &ctx,
        &envelope("retired", "UserPromptSubmit", path, json!({})),
        &mut ops,
    );
    for record in unhooked {
        append(&transcript, record);
    }

    translator.prepare_retirement();
    let state = translator.save_state().unwrap();
    let bounds = HashMap::from([(
        path.to_owned(),
        std::fs::metadata(&transcript).unwrap().len(),
    )]);
    ops.extend(translator.finalize_at(&ctx, &bounds).unwrap());
    while let Some(batch) = translator.drain_pending(&ctx).unwrap() {
        ops.extend(batch);
    }

    let mut translator = registry.create("codex", "retired");
    translator.restore_state(&state).unwrap();
    for record in after {
        append(&transcript, record);
    }
    handle_and_drain(
        &mut translator,
        &ctx,
        &envelope("retired", "Stop", path, json!({})),
        &mut ops,
    );
    reduce(ops)
}

fn llm_rows(rows: &HashMap<String, SpanRow>) -> Vec<&SpanRow> {
    let mut llms: Vec<_> = rows
        .values()
        .filter(|row| row.span_type == SpanType::Llm)
        .collect();
    llms.sort_by_key(|row| row.start_ms);
    llms
}

fn llm_metadata(row: &SpanRow) -> &serde_json::Map<String, Value> {
    row.metadata.as_ref().and_then(Value::as_object).unwrap()
}

#[test]
fn codex_token_count_after_retirement_clears_the_missing_usage_note() {
    // The LLM was open when the last hook read the rollout; retirement's
    // finalize marked it missing usage before its token_count arrived.
    let hooked = [retirement_turn_start("t1", 2), retirement_llm_output(3)].concat();
    let after = [retirement_llm_close(4), retirement_turn_end(5)].concat();
    let rows = replay_codex_retirement(hooked, Vec::new(), after);

    let llms = llm_rows(&rows);
    assert_eq!(llms.len(), 1, "{llms:?}");
    let llm = llms[0];
    assert_eq!(llm.metrics.as_ref().unwrap()["prompt_tokens"], json!(10.0));
    assert!(
        llm_metadata(llm)["usage_unavailable_reason"].is_null(),
        "{:?}",
        llm.metadata
    );
}

#[test]
fn codex_llm_opened_by_the_retirement_catch_up_is_reinserted_after_resume() {
    // The saved state never saw this LLM, so resuming re-reads its records
    // and the new insert replaces the row finalize marked.
    let hooked = retirement_turn_start("t1", 2);
    let unhooked = retirement_llm_output(3);
    let after = [retirement_llm_close(4), retirement_turn_end(5)].concat();
    let rows = replay_codex_retirement(hooked, unhooked, after);

    let llms = llm_rows(&rows);
    assert_eq!(llms.len(), 1, "{llms:?}");
    let llm = llms[0];
    assert_eq!(llm.metrics.as_ref().unwrap()["prompt_tokens"], json!(10.0));
    assert!(
        !llm_metadata(llm).contains_key("usage_unavailable_reason"),
        "{:?}",
        llm.metadata
    );
}

#[test]
fn codex_retired_llm_without_token_count_keeps_the_missing_usage_note() {
    let hooked = [retirement_turn_start("t1", 2), retirement_llm_output(3)].concat();
    let rows = replay_codex_retirement(hooked, Vec::new(), retirement_turn_end(5));

    let llms = llm_rows(&rows);
    assert_eq!(llms.len(), 1, "{llms:?}");
    assert!(llms[0].metrics.is_none());
    assert_eq!(
        llm_metadata(llms[0])["usage_unavailable_reason"],
        "codex_transcript_missing_token_count"
    );
}

#[test]
fn codex_llms_closed_normally_get_no_usage_note() {
    let completed_turn = |turn: &str, second: u32| {
        [
            retirement_turn_start(turn, second),
            retirement_llm_output(second + 1),
            retirement_llm_close(second + 2),
            retirement_turn_end(second + 3),
        ]
        .concat()
    };

    // An LLM opened after resuming is not affected by the retirement.
    let rows = replay_codex_retirement(
        completed_turn("t1", 2),
        Vec::new(),
        completed_turn("t2", 10),
    );
    let llms = llm_rows(&rows);
    assert_eq!(llms.len(), 2, "{llms:?}");
    for llm in llms {
        assert!(llm.metrics.is_some());
        assert!(
            !llm_metadata(llm).contains_key("usage_unavailable_reason"),
            "{:?}",
            llm.metadata
        );
    }

    // Without any retirement, the token_count close adds no usage note.
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    let path = transcript.to_str().unwrap();
    append(
        &transcript,
        json!({ "timestamp": "2026-01-01T00:00:01Z", "type": "session_meta",
                "payload": { "id": "plain", "cwd": "/x/app" } }),
    );
    for record in completed_turn("t1", 2) {
        append(&transcript, record);
    }
    let ctx = SessionCtx {
        session_id: "plain".into(),
        config: None,
    };
    let mut translator = Registry::default_agents().create("codex", "plain");
    let mut ops = Vec::new();
    handle_and_drain(
        &mut translator,
        &ctx,
        &envelope("plain", "Stop", path, json!({})),
        &mut ops,
    );
    let rows = reduce(ops);
    let llms = llm_rows(&rows);
    assert_eq!(llms.len(), 1, "{llms:?}");
    assert!(!llm_metadata(llms[0]).contains_key("usage_unavailable_reason"));
}

fn named(session: &str, event: &str, path: &str, thread_id: &str, name: &str) -> Envelope {
    envelope(
        session,
        event,
        path,
        json!({ "_bt_codex_thread_name": { "thread_id": thread_id, "name": name } }),
    )
}

/// Names written to the root by each op batch: the Insert's name or a Merge
/// that renames it.
fn root_names(ops: &[SpanOp], root_span_id: &str) -> Vec<String> {
    ops.iter()
        .filter_map(|op| match op {
            SpanOp::Insert(row) | SpanOp::Merge(row)
                if row.span_id == root_span_id && !row.name.is_empty() =>
            {
                Some(row.name.clone())
            }
            _ => None,
        })
        .collect()
}

#[test]
fn codex_thread_name_renames_the_session_root_and_the_last_name_wins() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    write_transcript(&transcript);
    let path = transcript.to_str().unwrap();
    let registry = Registry::default_agents();
    let mut translator = registry.create("codex", "thread-a");
    let ctx = SessionCtx {
        session_id: "thread-a".into(),
        config: None,
    };

    // A name captured before the root opens becomes its initial name.
    let mut ops = Vec::new();
    handle_and_drain(
        &mut translator,
        &ctx,
        &named(
            "thread-a",
            "SessionStart",
            path,
            "thread-a",
            "Can you review",
        ),
        &mut ops,
    );
    let root_span_id = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row)
                if row.span_type == SpanType::Task && row.parent_span_ids.is_empty() =>
            {
                Some(row.span_id.clone())
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(root_names(&ops, &root_span_id), ["Can you review"]);

    // The generated title replaces the placeholder with a merge on the root.
    let mut batch = Vec::new();
    handle_and_drain(
        &mut translator,
        &ctx,
        &named(
            "thread-a",
            "UserPromptSubmit",
            path,
            "thread-a",
            "Review update failure",
        ),
        &mut batch,
    );
    let renames: Vec<&SpanRow> = batch
        .iter()
        .filter_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == root_span_id && !row.name.is_empty() => Some(row),
            _ => None,
        })
        .collect();
    assert_eq!(renames.len(), 1);
    assert_eq!(renames[0].name, "Review update failure");
    assert!(renames[0].input.is_none() && renames[0].metadata.is_none());
    assert!(renames[0].end_ms.is_none() && renames[0].output.is_none());
    ops.extend(batch);

    // Repeating the emitted name, omitting a capture, or capturing another
    // thread's name leaves the root alone.
    for event in [
        named(
            "thread-a",
            "PostToolUse",
            path,
            "thread-a",
            "Review update failure",
        ),
        envelope("thread-a", "PreToolUse", path, json!({})),
        named(
            "thread-a",
            "SubagentStart",
            path,
            "child-thread",
            "Subagent title",
        ),
    ] {
        let mut batch = Vec::new();
        handle_and_drain(&mut translator, &ctx, &event, &mut batch);
        assert!(root_names(&batch, &root_span_id).is_empty(), "{batch:?}");
        ops.extend(batch);
    }

    // An explicit rename back to an earlier name is still the latest name.
    // The duplicate check survives retirement and restore.
    let mut batch = Vec::new();
    handle_and_drain(
        &mut translator,
        &ctx,
        &named(
            "thread-a",
            "UserPromptSubmit",
            path,
            "thread-a",
            "Can you review",
        ),
        &mut batch,
    );
    assert_eq!(root_names(&batch, &root_span_id), ["Can you review"]);
    ops.extend(batch);
    let state = translator.save_state().unwrap();
    let mut translator = registry.create("codex", "thread-a");
    translator.restore_state(&state).unwrap();
    let mut batch = Vec::new();
    handle_and_drain(
        &mut translator,
        &ctx,
        &named("thread-a", "Stop", path, "thread-a", "Can you review"),
        &mut batch,
    );
    assert!(root_names(&batch, &root_span_id).is_empty(), "{batch:?}");
    ops.extend(batch);

    assert_merges_preserve_insert_identity(&ops);
    let rows = reduce(ops);
    let root = &rows[&root_span_id];
    assert_eq!(root.name, "Can you review");
    assert_eq!(
        root.metadata.as_ref().unwrap()["session_id"],
        json!("session-1")
    );
}

#[test]
fn codex_thread_name_after_the_root_opens_renames_it() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    write_transcript(&transcript);
    let path = transcript.to_str().unwrap();
    let mut translator = Registry::default_agents().create("codex", "thread-a");
    let ctx = SessionCtx {
        session_id: "thread-a".into(),
        config: None,
    };
    let mut ops = Vec::new();
    handle_and_drain(
        &mut translator,
        &ctx,
        &envelope("thread-a", "SessionStart", path, json!({})),
        &mut ops,
    );
    // The automatic title is written after the first turn and seen by the
    // next hook.
    handle_and_drain(
        &mut translator,
        &ctx,
        &named("thread-a", "Stop", path, "thread-a", "List project files"),
        &mut ops,
    );
    let rows = reduce(ops);
    find(&rows, SpanType::Task, "List project files");
    assert!(!rows.values().any(|row| row.name == "codex: myapp"));
}

#[test]
fn codex_thread_name_applies_to_an_imported_session() {
    // Imports run under `<thread>\u{1f}import\u{1f}<run>`; the captured name
    // still carries the native thread id.
    let session = "thread-a\u{1f}import\u{1f}run-1";
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    write_transcript(&transcript);
    let path = transcript.to_str().unwrap();
    let mut translator = Registry::default_agents().create("codex", session);
    let ctx = SessionCtx {
        session_id: session.into(),
        config: None,
    };
    let mut ops = Vec::new();
    handle_and_drain(
        &mut translator,
        &ctx,
        &named(session, "SessionStart", path, "thread-a", "Imported title"),
        &mut ops,
    );
    handle_and_drain(
        &mut translator,
        &ctx,
        &named(session, "Stop", path, "thread-a", "Imported title"),
        &mut ops,
    );
    let rows = reduce(ops);
    find(&rows, SpanType::Task, "Imported title");
    assert!(!rows.values().any(|row| row.name == "codex: myapp"));
}
