#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "Integration test assertions and fixtures fail immediately on unexpected values."
)]

use braintrust_sdk_rust::{SpanComponents, SpanObjectType};
use bt_daemon::wire::{BackendAuth, FlushMode, SessionConfig, TraceDestination};
use bt_daemon::{import_transcript, import_transcripts, ImportSource};

#[allow(
    dead_code,
    reason = "Shared import helpers are used by different suites."
)]
#[path = "support/import_daemon.rs"]
mod import_daemon;
use serde_json::{json, Value};
use std::io::Write;

fn write_jsonl(path: &std::path::Path, records: &[Value]) {
    let mut file = std::fs::File::create(path).unwrap();
    for record in records {
        writeln!(file, "{}", serde_json::to_string(record).unwrap()).unwrap();
    }
}

#[tokio::test]
async fn importing_muse_export_uses_the_production_translator() {
    let tmp = tempfile::tempdir().unwrap();
    let export = tmp.path().join("muse-export.json");
    std::fs::write(&export, serde_json::to_vec(&json!({
        "export_schema_version": 1,
        "exporter_version": "1.1.1",
        "sessions": [{
            "session_id": "muse-import",
            "trajectory_id": "trajectory-muse-import",
            "root_session_id": "muse-import",
            "session_end": {"exit_reason": "clean"}
        }],
        "events": [
            {"recorded_at": 1_000_000, "envelope": {"payload": {"kind":"run", "run_id":"run-1", "event":{"kind":"started", "prompt":"trace this"}}}},
            {"recorded_at": 1_001_000, "envelope": {"payload": {"kind":"run", "run_id":"run-1", "event":{"kind":"model_input_trace_recorded", "request_record_id":"request-1", "bounded":{"request_digest":"sha256:test"}}}}},
            {"recorded_at": 1_002_000, "envelope": {"payload": {"kind":"run", "run_id":"run-1", "event":{"kind":"model_completed", "usage":{"input_tokens":3, "output_tokens":2}}}}},
            {"recorded_at": 1_003_000, "envelope": {"payload": {"kind":"run", "run_id":"run-1", "event":{"kind":"assistant_message_committed", "text":"traced"}}}},
            {"recorded_at": 1_004_000, "envelope": {"payload": {"kind":"run", "run_id":"run-1", "event":{"kind":"terminal","terminal":"completed"}}}},
            {"recorded_at": 1_005_000, "envelope": {"payload": {"kind":"session_end"}}}
        ]
    })).unwrap()).unwrap();
    let output = tmp.path().join("spans");
    import_transcript(
        &export,
        ImportSource::Muse,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();
    let output_rows = rows(&output.join("muse-import.ndjson"));
    assert_eq!(inserted(&output_rows, "llm"), 1);
    assert!(output_rows
        .iter()
        .any(|row| { row.pointer("/Merge/output").and_then(Value::as_str) == Some("traced") }));
    assert!(output_rows.iter().any(|row| {
        row.pointer("/Merge/metrics/prompt_tokens")
            .and_then(Value::as_i64)
            == Some(3)
    }));
}

#[tokio::test]
async fn attaching_muse_export_waits_for_native_end_without_reinserting_root() {
    let tmp = tempfile::tempdir().unwrap();
    let export = tmp.path().join("muse-export.json");
    let output = tmp.path().join("spans");
    let started = json!({"recorded_at":1_000_000,"envelope":{"payload":{"kind":"run","run_id":"run-1","event":{"kind":"started","prompt":"hello"}}}});
    let write_export = |events: Vec<Value>| {
        std::fs::write(
            &export,
            serde_json::to_vec(&json!({
                "export_schema_version":1,
                "sessions":[{"session_id":"muse-follow"}],
                "events":events,
            }))
            .unwrap(),
        )
        .unwrap();
    };
    write_export(vec![started.clone()]);
    let export_for_attach = export.clone();
    let output_for_attach = output.clone();
    let attach = tokio::spawn(async move {
        import_transcript(
            &export_for_attach,
            ImportSource::Muse,
            import_daemon::target(&output_for_attach, None).await,
            true,
        )
        .await
    });
    let rows_path = output.join("muse-follow.ndjson");
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if std::fs::read_to_string(&rows_path)
                .is_ok_and(|contents| contents.contains("Muse Code"))
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!attach.is_finished());
    write_export(vec![
        started,
        json!({"recorded_at":1_001_000,"envelope":{"payload":{"kind":"run","run_id":"run-1","event":{"kind":"terminal","terminal":"completed"}}}}),
        json!({"recorded_at":1_002_000,"envelope":{"payload":{"kind":"session_end"}}}),
    ]);
    let summaries = tokio::time::timeout(std::time::Duration::from_secs(4), attach)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(summaries.len(), 1);
    assert!(summaries[0].finalized);
    let output_rows = rows(&rows_path);
    assert_eq!(
        output_rows
            .iter()
            .filter(|row| row.pointer("/Insert/name").and_then(Value::as_str) == Some("Muse Code"))
            .count(),
        1
    );
    assert_eq!(
        output_rows
            .iter()
            .filter(|row| row.pointer("/Merge/end_ms").and_then(Value::as_i64) == Some(1002))
            .count(),
        1
    );
}

#[tokio::test]
async fn importing_sparse_failed_muse_export_preserves_model_and_error() {
    let tmp = tempfile::tempdir().unwrap();
    let export = tmp.path().join("muse-sparse-export.json");
    std::fs::write(&export, serde_json::to_vec(&json!({
        "export_schema_version": 1,
        "exporter_version": {"semver":"1.1.1"},
        "sessions": [{"session_id":"muse-sparse", "session_end":{"exit_reason":"error"}}],
        "events": [
            {"recorded_at": 1_000_000, "envelope":{"payload":{"kind":"run", "run_id":"run-1", "event":{"kind":"assistant_message_committed", "text":"partial"}}}},
            {"recorded_at": 1_001_000, "envelope":{"payload":{"kind":"run", "run_id":"run-1", "event":{"kind":"resource_usage_sampled", "usage":{"cpu_time_ms":3, "peak_rss_bytes":4096}}}}},
            {"recorded_at": 1_002_000, "envelope":{"payload":{"kind":"run", "run_id":"run-1", "event":{"kind":"terminal", "terminal":"failed", "reason":"provider failed"}}}},
            {"recorded_at": 1_009_000, "envelope":{"payload":{"kind":"session_end"}}}
        ]
    })).unwrap()).unwrap();
    let output = tmp.path().join("spans");
    import_transcript(
        &export,
        ImportSource::Muse,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();
    let output_rows = rows(&output.join("muse-sparse.ndjson"));
    assert_eq!(inserted(&output_rows, "llm"), 1);
    assert!(output_rows.iter().any(|row| {
        row.pointer("/Merge/metrics/prompt_tokens").is_none()
            && row.pointer("/Merge/error").and_then(Value::as_str) == Some("provider failed")
    }));
    assert!(output_rows
        .iter()
        .any(|row| { row.pointer("/Merge/end_ms").and_then(Value::as_i64) == Some(1009) }));
}

#[tokio::test]
async fn importing_large_codex_rollout_drains_translator_continuations() {
    const CALLS: usize = 32;
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("large-codex.jsonl");
    let mut records = vec![
        json!({"timestamp":"2026-01-01T00:00:01Z","type":"session_meta","payload":{"id":"codex-large-import","cwd":"/tmp/demo"}}),
        json!({"timestamp":"2026-01-01T00:00:02Z","type":"turn_context","payload":{"model":"gpt-test"}}),
        json!({"timestamp":"2026-01-01T00:00:03Z","type":"event_msg","payload":{"type":"task_started","turn_id":"large-turn"}}),
    ];
    let prompt = "x".repeat(4 * 1024);
    for _ in 0..CALLS {
        records.push(json!({"timestamp":"2026-01-01T00:00:04Z","type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"output_text","text":prompt}]}}));
        records.push(json!({"timestamp":"2026-01-01T00:00:05Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}}));
        records.push(json!({"timestamp":"2026-01-01T00:00:06Z","type":"event_msg","payload":{"type":"token_count","info":{"last_token_usage":{"input_tokens":1,"output_tokens":1}}}}));
    }
    records.push(json!({"timestamp":"2026-01-01T00:01:00Z","type":"event_msg","payload":{"type":"task_complete","last_agent_message":"done"}}));
    write_jsonl(&transcript, &records);

    let output = tmp.path().join("spans");
    import_transcript(
        &transcript,
        ImportSource::Codex,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();

    let output_rows = rows(&output.join("codex-large-import.ndjson"));
    assert_eq!(inserted(&output_rows, "llm"), CALLS);
}

#[tokio::test]
async fn importing_antigravity_transcript_uses_the_production_translator() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp
        .path()
        .join("brain/antigravity-import/.system_generated/logs/transcript_full.jsonl");
    std::fs::create_dir_all(transcript.parent().unwrap()).unwrap();
    write_jsonl(
        &transcript,
        &[
            json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-01-01T00:00:01Z","content":"<USER_REQUEST>\ntrace this\n</USER_REQUEST>"}),
            json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-01-01T00:00:02Z","tool_calls":[{"name":"list_dir","args":{"DirectoryPath":"/tmp"}}]}),
            json!({"step_index":2,"source":"MODEL","type":"ERROR_MESSAGE","status":"DONE","created_at":"2026-01-01T00:00:03Z","content":"tool call denied"}),
            json!({"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-01-01T00:00:04Z","content":"done"}),
        ],
    );
    let output = tmp.path().join("spans");
    import_transcript(
        &transcript,
        ImportSource::Antigravity,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();
    let output_rows = rows(&output.join("antigravity-import.ndjson"));
    assert_eq!(inserted(&output_rows, "task"), 2);
    assert_eq!(inserted(&output_rows, "llm"), 2);
    assert!(output_rows
        .iter()
        .any(|row| { row.pointer("/Insert/input").and_then(Value::as_str) == Some("trace this") }));
    assert!(output_rows
        .iter()
        .any(|row| { row.pointer("/Insert/name").and_then(Value::as_str) == Some("list_dir") }));
    assert!(output_rows.iter().any(|row| {
        row.pointer("/Merge/metadata/tool_approval")
            .and_then(Value::as_str)
            == Some("denied")
    }));
}

#[tokio::test]
async fn antigravity_import_applies_checkpoint_only_to_following_llms() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp
        .path()
        .join("brain/antigravity-compact-import/.system_generated/logs/transcript_full.jsonl");
    std::fs::create_dir_all(transcript.parent().unwrap()).unwrap();
    write_jsonl(
        &transcript,
        &[
            json!({"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-01-01T00:00:01Z","content":"old request"}),
            json!({"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-01-01T00:00:02Z","content":"old response"}),
            json!({"step_index":2,"source":"SYSTEM","type":"CHECKPOINT","status":"DONE","created_at":"2026-01-01T00:00:03Z","content":"summary of old context"}),
            json!({"step_index":3,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-01-01T00:00:04Z","content":"new request"}),
            json!({"step_index":4,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-01-01T00:00:05Z","content":"new response"}),
            json!({"step_index":5,"source":"SYSTEM","type":"CHECKPOINT","status":"DONE","created_at":"2026-01-01T00:00:06Z","content":"newer summary"}),
            json!({"step_index":6,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-01-01T00:00:07Z","content":"newest request"}),
            json!({"step_index":7,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-01-01T00:00:08Z","content":"newest response"}),
        ],
    );
    let output = tmp.path().join("spans");
    import_transcript(
        &transcript,
        ImportSource::Antigravity,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();

    let output_rows = rows(&output.join("antigravity-compact-import.ndjson"));
    let llm_inputs = output_rows
        .iter()
        .filter(|row| row.pointer("/Insert/span_type").and_then(Value::as_str) == Some("llm"))
        .filter_map(|row| row.pointer("/Insert/input"))
        .collect::<Vec<_>>();
    assert_eq!(llm_inputs.len(), 3);
    assert_eq!(
        llm_inputs[0],
        &json!([{"role":"user","content":"old request","step_type":"USER_INPUT"}])
    );
    assert_eq!(
        llm_inputs[1],
        &json!([
            {"role":"system","content":"summary of old context","step_type":"CHECKPOINT","message_type":"compaction_summary"},
            {"role":"user","content":"new request","step_type":"USER_INPUT"}
        ])
    );
    assert_eq!(
        llm_inputs[2],
        &json!([
            {"role":"system","content":"newer summary","step_type":"CHECKPOINT","message_type":"compaction_summary"},
            {"role":"user","content":"newest request","step_type":"USER_INPUT"}
        ])
    );
    assert!(output_rows.iter().any(|row| {
        row.pointer("/Merge/output/0/content")
            .and_then(Value::as_str)
            == Some("old response")
    }));
    assert!(output_rows.iter().any(|row| {
        row.pointer("/Merge/output/0/content")
            .and_then(Value::as_str)
            == Some("new response")
    }));
    assert!(output_rows.iter().any(|row| {
        row.pointer("/Merge/output/0/content")
            .and_then(Value::as_str)
            == Some("newest response")
    }));
}

fn rows(path: &std::path::Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn inserted(rows: &[Value], span_type: &str) -> usize {
    rows.iter()
        .filter(|row| row.pointer("/Insert/span_type").and_then(Value::as_str) == Some(span_type))
        .count()
}

#[tokio::test]
async fn attached_import_summary_reports_the_effective_parent_root() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("attached.jsonl");
    write_jsonl(
        &transcript,
        &[
            json!({"timestamp":"2026-01-01T00:00:01Z","type":"session_meta","payload":{"id":"codex-attached","cwd":"/tmp/demo"}}),
            json!({"timestamp":"2026-01-01T00:00:02Z","type":"turn_context","payload":{"model":"gpt-test"}}),
            json!({"timestamp":"2026-01-01T00:00:03Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-1"}}),
            json!({"timestamp":"2026-01-01T00:00:04Z","type":"event_msg","payload":{"type":"task_complete","last_agent_message":"done"}}),
        ],
    );
    let parent_root = "0123456789abcdef0123456789abcdef";
    let config = SessionConfig {
        auth: BackendAuth {
            token: "test-token".into(),
            api_url: None,
            app_url: None,
            org_name: None,
            org_id: None,
        },
        destination: Some(TraceDestination::ParentSpan {
            components: SpanComponents {
                object_type: SpanObjectType::ProjectLogs,
                object_id: Some("project-id".into()),
                compute_object_metadata_args: None,
                row_id: None,
                span_id: Some("0123456789abcdef".into()),
                root_span_id: Some(parent_root.into()),
                span_parents: None,
                propagated_event: None,
            },
        }),
        flush_mode: FlushMode::FireAndForget,
        additional_metadata: None,
        tags: Default::default(),
        span_plugins: Vec::new(),
    };

    let summaries = import_transcript(
        &transcript,
        ImportSource::Codex,
        import_daemon::target(&tmp.path().join("spans"), Some(config)).await,
        false,
    )
    .await
    .unwrap();

    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].root_span_id.as_deref(), Some(parent_root));
}

#[tokio::test]
async fn import_uses_the_same_span_plugin_stage() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("plugin-import.jsonl");
    write_jsonl(
        &transcript,
        &[
            json!({"timestamp":"2026-01-01T00:00:01Z","type":"session_meta","payload":{"id":"plugin-import","cwd":"/tmp/demo"}}),
            json!({"timestamp":"2026-01-01T00:00:02Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn"}}),
            json!({"timestamp":"2026-01-01T00:00:03Z","type":"event_msg","payload":{"type":"task_complete","last_agent_message":"done"}}),
        ],
    );
    let plugin = tmp.path().join("import.mjs");
    std::fs::write(
        &plugin,
        "export default span => ({...span, name: `imported:${span.name}`})",
    )
    .unwrap();
    let output = tmp.path().join("spans");
    import_transcript(
        &transcript,
        ImportSource::Codex,
        import_daemon::target(
            &output,
            Some(SessionConfig {
                auth: BackendAuth {
                    token: String::new(),
                    api_url: None,
                    app_url: None,
                    org_name: None,
                    org_id: None,
                },
                destination: None,
                flush_mode: FlushMode::FireAndForget,
                additional_metadata: None,
                tags: Default::default(),
                span_plugins: vec![plugin],
            }),
        )
        .await,
        false,
    )
    .await
    .unwrap();

    let output = rows(&output.join("plugin-import.ndjson"));
    assert!(output
        .iter()
        .filter_map(|op| op.get("Insert"))
        .all(|row| row["name"]
            .as_str()
            .is_some_and(|name| name.starts_with("imported:"))));
}

#[tokio::test]
async fn imports_multiple_transcripts_in_one_invocation() {
    let tmp = tempfile::tempdir().unwrap();
    let first = tmp.path().join("first.jsonl");
    let second = tmp.path().join("second.jsonl");
    for (path, session_id) in [(&first, "claude-first"), (&second, "claude-second")] {
        write_jsonl(
            path,
            &[
                json!({"type":"user","timestamp":"2026-01-01T00:00:01Z","sessionId":session_id,"message":{"role":"user","content":"hello"}}),
                json!({"type":"assistant","timestamp":"2026-01-01T00:00:02Z","sessionId":session_id,"message":{"id":format!("message-{session_id}"),"model":"claude-test","role":"assistant","content":[{"type":"text","text":"hi"}],"usage":{"input_tokens":1,"output_tokens":1}}}),
            ],
        );
    }

    let output = tmp.path().join("spans");
    let summaries = import_transcripts(
        &[first, second],
        ImportSource::Claude,
        import_daemon::target(&output, None).await,
    )
    .await
    .unwrap();

    assert_eq!(
        summaries
            .iter()
            .map(|summary| summary.session_id.as_str())
            .collect::<Vec<_>>(),
        ["claude-first", "claude-second"]
    );
    assert!(summaries.iter().all(|summary| {
        summary.span_count == 3 && summary.root_span_id.is_some() && summary.finalized
    }));

    for session_id in ["claude-first", "claude-second"] {
        let rows = rows(&output.join(format!("{session_id}.ndjson")));
        assert_eq!(inserted(&rows, "task"), 2, "session and one turn");
        assert_eq!(inserted(&rows, "llm"), 1);
    }
}

#[tokio::test]
async fn importing_claude_attributes_a_confirmed_slash_skill_request() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("claude-skill.jsonl");
    let output = tmp.path().join("out");
    write_jsonl(
        &transcript,
        &[
            json!({"type":"user","sessionId":"claude-skill","promptId":"p1","timestamp":"2026-01-01T00:00:01Z","message":{"content":"<command-message>review</command-message>\n<command-name>/review</command-name>\n<command-args>this patch</command-args>"}}),
            json!({"type":"user","sessionId":"claude-skill","promptId":"p1","isMeta":true,"timestamp":"2026-01-01T00:00:02Z","message":{"content":"Base directory for this skill: /repo/skills/review\n\nInstructions"}}),
            json!({"type":"assistant","sessionId":"claude-skill","timestamp":"2026-01-01T00:00:03Z","message":{"id":"m1","model":"claude-test","content":[{"type":"text","text":"done"}]}}),
        ],
    );
    import_transcript(
        &transcript,
        ImportSource::Claude,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();
    let rows = rows(&output.join("claude-skill.ndjson"));
    assert!(rows
        .iter()
        .any(|row| row.pointer("/Insert/input") == Some(&json!("/review this patch"))));
    assert!(rows.iter().any(
        |row| row.pointer("/Merge/metadata/loaded_skills") == Some(&json!([{"name":"review"}]))
    ));
}

#[tokio::test]
async fn importing_claude_desktop_fork_preserves_context_without_recounting_parent() {
    let tmp = tempfile::tempdir().unwrap();
    let parent = tmp.path().join("parent.jsonl");
    let fork = tmp.path().join("fork.jsonl");
    let old = vec![
        json!({"type":"user","timestamp":"2026-01-01T00:00:01Z","sessionId":"parent","message":{"role":"user","content":"old question"}}),
        json!({"type":"assistant","timestamp":"2026-01-01T00:00:02Z","sessionId":"parent","message":{"id":"old-call","model":"claude-test","role":"assistant","content":[{"type":"text","text":"old answer"}],"usage":{"input_tokens":2,"output_tokens":1}}}),
    ];
    write_jsonl(&parent, &old);
    let mut fork_records = old;
    fork_records.extend([
        json!({"type":"user","timestamp":"2026-01-01T00:00:03Z","sessionId":"fork","message":{"role":"user","content":"new question"}}),
        json!({"type":"assistant","timestamp":"2026-01-01T00:00:04Z","sessionId":"fork","message":{"id":"new-call","model":"claude-test","role":"assistant","content":[{"type":"text","text":"new answer"}],"usage":{"input_tokens":3,"output_tokens":1}}}),
    ]);
    write_jsonl(&fork, &fork_records);
    let output = tmp.path().join("spans");
    let summaries = import_transcripts(
        &[parent, fork],
        ImportSource::Claude,
        import_daemon::target(&output, None).await,
    )
    .await
    .unwrap();
    assert_eq!(
        summaries
            .iter()
            .map(|s| s.session_id.as_str())
            .collect::<Vec<_>>(),
        ["parent", "fork"]
    );
    assert_ne!(summaries[0].root_span_id, summaries[1].root_span_id);
    let fork_rows = rows(&output.join("fork.ndjson"));
    assert_eq!(inserted(&fork_rows, "task"), 2);
    assert_eq!(inserted(&fork_rows, "llm"), 1);
    let llm = fork_rows
        .iter()
        .filter_map(|row| row.get("Insert"))
        .find(|row| row.get("span_type").and_then(Value::as_str) == Some("llm"));
    // The fork's model input contains the copied conversation as context.
    assert!(llm
        .expect("fork model call")
        .to_string()
        .contains("old answer"));
}

#[tokio::test]
async fn importing_claude_nested_and_workflow_agents_preserves_parentage() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("claude-nested.jsonl");
    let dir = tmp.path().join("claude-nested/subagents");
    let workflow = dir.join("workflows/wf-1");
    std::fs::create_dir_all(&workflow).unwrap();
    write_jsonl(
        &transcript,
        &[
            json!({"type":"user","sessionId":"claude-nested","timestamp":"2026-01-01T00:00:01Z","message":{"content":"delegate"}}),
            json!({"type":"assistant","sessionId":"claude-nested","timestamp":"2026-01-01T00:00:02Z","message":{"id":"m1","model":"claude-test","content":[{"type":"tool_use","id":"outer-call","name":"Agent","input":{}},{"type":"tool_use","id":"workflow-call","name":"Workflow","input":{}}]}}),
            json!({"type":"user","sessionId":"claude-nested","timestamp":"2026-01-01T00:00:03Z","toolUseResult":{"agentId":"outer"},"message":{"content":[{"type":"tool_result","tool_use_id":"outer-call","content":"started"}]}}),
            json!({"type":"user","sessionId":"claude-nested","timestamp":"2026-01-01T00:00:04Z","toolUseResult":{"runId":"wf-1"},"message":{"content":[{"type":"tool_result","tool_use_id":"workflow-call","content":"started"}]}}),
            json!({"type":"assistant","sessionId":"claude-nested","timestamp":"2026-01-01T00:00:10Z","message":{"id":"m2","model":"claude-test","content":[{"type":"text","text":"done"}]}}),
        ],
    );
    write_jsonl(
        &dir.join("agent-outer.jsonl"),
        &[
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:05Z","message":{"id":"outer-llm","model":"claude-test","content":[{"type":"tool_use","id":"inner-call","name":"Agent","input":{}}]}}),
            json!({"type":"user","timestamp":"2026-01-01T00:00:08Z","message":{"content":[{"type":"tool_result","tool_use_id":"inner-call","content":"done"}]}}),
        ],
    );
    write_jsonl(
        &dir.join("agent-inner.jsonl"),
        &[
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:06Z","message":{"id":"inner-llm","model":"claude-test","content":[{"type":"tool_use","id":"deep-call","name":"Agent","input":{}}]}}),
        ],
    );
    std::fs::write(
        dir.join("agent-inner.meta.json"),
        json!({"parentAgentId":"outer","toolUseId":"inner-call","agentType":"general-purpose"})
            .to_string(),
    )
    .unwrap();
    write_jsonl(
        &dir.join("agent-deep.jsonl"),
        &[
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:07Z","message":{"id":"deep-llm","model":"claude-test","content":[{"type":"text","text":"deep"}]}}),
        ],
    );
    std::fs::write(
        dir.join("agent-deep.meta.json"),
        json!({"parentAgentId":"inner","toolUseId":"deep-call","agentType":"general-purpose"})
            .to_string(),
    )
    .unwrap();
    write_jsonl(
        &dir.join("agent-stale.jsonl"),
        &[
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:07Z","message":{"id":"stale-llm","model":"claude-test","content":[{"type":"text","text":"stale"}]}}),
        ],
    );
    std::fs::write(
        dir.join("agent-stale.meta.json"),
        json!({"parentAgentId":"missing","toolUseId":"deep-call"}).to_string(),
    )
    .unwrap();
    write_jsonl(
        &workflow.join("agent-worker.jsonl"),
        &[
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:06Z","message":{"id":"worker-llm","model":"claude-test","content":[{"type":"text","text":"working"},{"type":"tool_use","id":"return-value","name":"StructuredOutput","input":{"files":["src/a.txt"]}}]}}),
            json!({"type":"user","timestamp":"2026-01-01T00:00:07Z","message":{"content":[{"type":"tool_result","tool_use_id":"return-value","content":"Structured output submitted"}]}}),
        ],
    );
    std::fs::write(
        workflow.join("agent-worker.meta.json"),
        json!({"agentType":"workflow-subagent"}).to_string(),
    )
    .unwrap();
    let output = tmp.path().join("spans");
    import_transcript(
        &transcript,
        ImportSource::Claude,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();
    let rows = rows(&output.join("claude-nested.ndjson"));
    let inserts = rows
        .iter()
        .filter_map(|row| row.get("Insert"))
        .collect::<Vec<_>>();
    let agent = |id: &str| {
        inserts
            .iter()
            .find(|row| row.pointer("/metadata/agent_id").and_then(Value::as_str) == Some(id))
            .unwrap()
    };
    let outer = agent("outer");
    let inner = agent("inner");
    let worker = agent("worker");
    assert_eq!(inner["parent_span_ids"][0], outer["span_id"]);
    assert_eq!(agent("deep")["parent_span_ids"][0], inner["span_id"]);
    assert!(!inserts
        .iter()
        .any(|row| row.pointer("/metadata/agent_id").and_then(Value::as_str) == Some("stale")));
    let workflow_tool = inserts
        .iter()
        .find(|row| row.get("name").and_then(Value::as_str) == Some("Workflow"))
        .unwrap();
    assert_eq!(worker["parent_span_ids"][0], workflow_tool["span_id"]);
    let latest_end = |id: &Value| {
        rows.iter()
            .filter_map(|op| op.get("Insert").or_else(|| op.get("Merge")))
            .filter(|row| &row["span_id"] == id)
            .filter_map(|row| row["end_ms"].as_i64())
            .next_back()
            .unwrap()
    };
    assert_eq!(
        latest_end(&workflow_tool["span_id"]),
        latest_end(&worker["span_id"])
    );

    assert!(rows.iter().filter_map(|row| row.get("Merge")).any(|row| {
        row["span_id"] == worker["span_id"] && row["output"] == json!({"files":["src/a.txt"]})
    }));
    assert_eq!(inserted(&rows, "llm"), 6);
}

#[tokio::test]
async fn importing_claude_parent_also_imports_its_subagent_into_the_same_trace() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("claude-parent.jsonl");
    let subagent = tmp
        .path()
        .join("claude-parent/subagents/agent-child-a.jsonl");
    std::fs::create_dir_all(subagent.parent().unwrap()).unwrap();
    write_jsonl(
        &transcript,
        &[
            json!({"type":"user","timestamp":"2026-01-01T00:00:01Z","sessionId":"claude-parent","message":{"content":"delegate"}}),
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:02Z","sessionId":"claude-parent","message":{"id":"main-call","model":"claude-test","content":[{"type":"tool_use","id":"spawn-call","name":"Agent","input":{"subagent_type":"reviewer"}}],"usage":{"input_tokens":3,"output_tokens":1}}}),
            json!({"type":"user","timestamp":"2026-01-01T00:00:05Z","sessionId":"claude-parent","toolUseResult":{"agentId":"child-a"},"message":{"content":[{"type":"tool_result","tool_use_id":"spawn-call","content":"reviewed"}]}}),
            json!({"type":"api-request-blob","sessionId":"claude-parent","message":{"id":"main-call","content":[{"type":"tool_use","id":"spawn-call","name":"Agent","input":{"subagent_type":"reviewer"}}]}}),
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:06Z","sessionId":"claude-parent","message":{"id":"main-final","model":"claude-test","content":[{"type":"text","text":"done"}],"usage":{"input_tokens":4,"output_tokens":1}}}),
        ],
    );
    write_jsonl(
        &subagent,
        &[
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:03Z","sessionId":"claude-parent","message":{"id":"child-handback","model":"claude-test","content":[{"type":"tool_use","id":"handback-call","name":"SubagentHandback","input":{"message":"The review report delivered to the caller."}}],"usage":{"input_tokens":2,"output_tokens":1}}}),
            json!({"type":"user","timestamp":"2026-01-01T00:00:04Z","sessionId":"claude-parent","message":{"content":[{"type":"tool_result","tool_use_id":"handback-call","content":"Report delivered"}]}}),
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:04.500Z","sessionId":"claude-parent","message":{"id":"child-message","model":"claude-test","content":[{"type":"text","text":"Handback complete."}],"usage":{"input_tokens":2,"output_tokens":1}}}),
        ],
    );

    let output = tmp.path().join("spans");
    import_transcript(
        &transcript,
        ImportSource::Claude,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();

    let rows = rows(&output.join("claude-parent.ndjson"));
    assert_eq!(inserted(&rows, "task"), 3, "session, turn, and subagent");
    // The subagent transcript is read in full: its handback and final reply
    // are both model calls, alongside the parent's two.
    assert_eq!(inserted(&rows, "llm"), 4, "parent and child model calls");
    assert_eq!(
        inserted(&rows, "tool"),
        2,
        "agent and handback remain tool spans"
    );
    let inserts = rows
        .iter()
        .filter_map(|op| op.get("Insert"))
        .collect::<Vec<_>>();
    let root = inserts
        .iter()
        .find(|row| {
            row.pointer("/metadata/session_id").and_then(Value::as_str) == Some("claude-parent")
                && row.pointer("/metadata/source").and_then(Value::as_str) == Some("claude-code")
        })
        .unwrap();
    let turn = inserts
        .iter()
        .find(|row| row.get("name").and_then(Value::as_str) == Some("Turn 1"))
        .unwrap();
    let child = inserts
        .iter()
        .find(|row| row.get("name").and_then(Value::as_str) == Some("subagent: reviewer"))
        .unwrap();
    assert_eq!(child["root_span_id"], root["span_id"]);
    assert_eq!(child["parent_span_ids"][0], turn["span_id"]);
    let child_merge = rows
        .iter()
        .find(|op| {
            op.pointer("/Merge/span_id").and_then(Value::as_str) == child["span_id"].as_str()
        })
        .unwrap();
    assert_eq!(
        child_merge.pointer("/Merge/output").and_then(Value::as_str),
        Some("The review report delivered to the caller.")
    );
    assert!(child_merge.pointer("/Merge/end_ms").is_some());
    let handback_tool = inserts
        .iter()
        .find(|row| row.get("name").and_then(Value::as_str) == Some("SubagentHandback"))
        .unwrap();
    assert_eq!(handback_tool["parent_span_ids"][0], child["span_id"]);
}

#[tokio::test]
async fn importing_codex_parent_also_imports_its_subagent_into_the_same_trace() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout-parent.jsonl");
    let subagent = tmp.path().join("rollout-child-a.jsonl");
    write_jsonl(
        &transcript,
        &[
            json!({"timestamp":"2026-01-01T00:00:01Z","type":"session_meta","payload":{"id":"codex-parent","cwd":"/tmp/demo"}}),
            json!({"timestamp":"2026-01-01T00:00:02Z","type":"turn_context","payload":{"model":"gpt-test"}}),
            json!({"timestamp":"2026-01-01T00:00:03Z","type":"event_msg","payload":{"type":"task_started","turn_id":"main-turn"}}),
            json!({"timestamp":"2026-01-01T00:00:04Z","type":"response_item","payload":{"type":"function_call","call_id":"spawn-call","name":"spawn_agent","arguments":"{\"agent_type\":\"reviewer\"}"}}),
            json!({"timestamp":"2026-01-01T00:00:05Z","type":"response_item","payload":{"type":"function_call_output","call_id":"spawn-call","output":"{\"agent_id\":\"child-a\"}"}}),
            json!({"timestamp":"2026-01-01T00:00:10Z","type":"event_msg","payload":{"type":"task_complete","last_agent_message":"done"}}),
        ],
    );
    write_jsonl(
        &subagent,
        &[
            json!({"timestamp":"2026-01-01T00:00:05Z","type":"session_meta","payload":{"id":"child-a","cwd":"/tmp/demo","source":{"subagent":{"thread_spawn":{"parent_thread_id":"codex-parent"}}}}}),
            json!({"timestamp":"2026-01-01T00:00:06Z","type":"turn_context","payload":{"model":"gpt-test-mini"}}),
            json!({"timestamp":"2026-01-01T00:00:07Z","type":"event_msg","payload":{"type":"task_started","turn_id":"child-turn"}}),
            json!({"timestamp":"2026-01-01T00:00:08Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"reviewed"}]}}),
            json!({"timestamp":"2026-01-01T00:00:09Z","type":"event_msg","payload":{"type":"task_complete","last_agent_message":"reviewed"}}),
        ],
    );

    let output = tmp.path().join("spans");
    import_transcript(
        &transcript,
        ImportSource::Codex,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();

    let rows = rows(&output.join("codex-parent.ndjson"));
    assert_eq!(
        inserted(&rows, "task"),
        4,
        "session, two turns, and subagent"
    );
    assert_eq!(inserted(&rows, "tool"), 1, "spawn_agent call");
    let inserts = rows
        .iter()
        .filter_map(|op| op.get("Insert"))
        .collect::<Vec<_>>();
    let root = inserts
        .iter()
        .find(|row| row.get("name").and_then(Value::as_str) == Some("codex: demo"))
        .unwrap();
    let turn = inserts
        .iter()
        .find(|row| row.get("name").and_then(Value::as_str) == Some("turn: main-turn"))
        .unwrap();
    let child = inserts
        .iter()
        .find(|row| row.get("name").and_then(Value::as_str) == Some("subagent: child-a"))
        .unwrap();
    assert_eq!(child["root_span_id"], root["span_id"]);
    assert_eq!(child["parent_span_ids"][0], turn["span_id"]);
}

#[tokio::test]
async fn imports_native_codex_rollout_through_codex_translator() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    write_jsonl(
        &transcript,
        &[
            json!({"timestamp":"2026-01-01T00:00:01Z","type":"session_meta","payload":{"id":"codex-past","cwd":"/tmp/demo","cli_version":"1.2.3"}}),
            json!({"timestamp":"2026-01-01T00:00:02Z","type":"turn_context","payload":{"model":"gpt-test"}}),
            json!({"timestamp":"2026-01-01T00:00:03Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-1"}}),
            json!({"timestamp":"2026-01-01T00:00:04Z","type":"event_msg","payload":{"type":"user_message","message":"list files"}}),
            json!({"timestamp":"2026-01-01T00:00:05Z","type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Working"}]}}),
            json!({"timestamp":"2026-01-01T00:00:06Z","type":"response_item","payload":{"type":"function_call","call_id":"call-1","name":"shell","arguments":"{\"command\":\"sleep 10\"}"}}),
            json!({"timestamp":"2026-01-01T00:00:07Z","type":"event_msg","payload":{"type":"turn_aborted","turn_id":"turn-1","reason":"interrupted"}}),
            json!({"timestamp":"2026-01-01T00:00:08Z","type":"turn_context","payload":{"model":"gpt-test"}}),
            json!({"timestamp":"2026-01-01T00:00:09Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-2"}}),
            json!({"timestamp":"2026-01-01T00:00:10Z","type":"event_msg","payload":{"type":"user_message","message":"show status"}}),
            json!({"timestamp":"2026-01-01T00:00:11Z","type":"event_msg","payload":{"type":"task_complete","turn_id":"turn-2","last_agent_message":"Clean"}}),
        ],
    );

    let output = tmp.path().join("spans");
    import_transcript(
        &transcript,
        ImportSource::Codex,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();

    let rows = rows(&output.join("codex-past.ndjson"));
    assert_eq!(inserted(&rows, "task"), 3, "session and two turns");
    assert_eq!(inserted(&rows, "tool"), 1);
    assert!(rows.iter().any(|row| {
        row.pointer("/Insert/metadata/source")
            .and_then(Value::as_str)
            == Some("codex")
            && row
                .pointer("/Insert/metadata/session_source")
                .and_then(Value::as_str)
                == Some("import")
    }));
    let turn_ids = rows
        .iter()
        .filter_map(|row| {
            row.pointer("/Insert/metadata/turn_id")
                .and_then(Value::as_str)
        })
        .collect::<Vec<_>>();
    assert!(turn_ids.contains(&"turn-1"));
    assert!(turn_ids.contains(&"turn-2"));
    let interrupted_turn_id = rows
        .iter()
        .find(|row| row.pointer("/Insert/name").and_then(Value::as_str) == Some("turn: turn-1"))
        .and_then(|row| row.pointer("/Insert/span_id"))
        .and_then(Value::as_str)
        .unwrap();
    let interrupted_turn = rows
        .iter()
        .find(|row| {
            row.pointer("/Merge/span_id").and_then(Value::as_str) == Some(interrupted_turn_id)
                && row
                    .pointer("/Merge/metadata/outcome")
                    .and_then(Value::as_str)
                    == Some("interrupted")
        })
        .unwrap();
    assert_eq!(
        interrupted_turn
            .pointer("/Merge/metadata/outcome")
            .and_then(Value::as_str),
        Some("interrupted")
    );
    assert_eq!(
        interrupted_turn
            .pointer("/Merge/metadata/termination_reason")
            .and_then(Value::as_str),
        Some("interrupted")
    );
    assert!(
        rows.iter().any(|row| {
            row.pointer("/Merge/metadata/outcome")
                .and_then(Value::as_str)
                == Some("interrupted")
                && row.pointer("/Merge/end_ms").and_then(Value::as_i64) == Some(1_767_225_607_000)
                && row.pointer("/Merge/error").is_none()
        }),
        "open model/tool work should close at the native abort boundary without an error"
    );
}

/// Two `bt trace import` invocations for the same session id, each headed to
/// a different destination, must not interfere: every field the daemon's
/// per-route dispatch protects (accepted events, span counts) belongs to an
/// in-process `ImportProcessor` with no shared state, so running them
/// concurrently must produce two complete, independent copies rather than one
/// import starving or corrupting the other.
#[tokio::test]
async fn concurrent_imports_of_the_same_session_reach_independent_destinations() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    write_jsonl(
        &transcript,
        &[
            json!({"timestamp":"2026-01-01T00:00:01Z","type":"session_meta","payload":{"id":"codex-concurrent","cwd":"/tmp/demo","cli_version":"1.2.3"}}),
            json!({"timestamp":"2026-01-01T00:00:02Z","type":"turn_context","payload":{"model":"gpt-test"}}),
            json!({"timestamp":"2026-01-01T00:00:03Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-1"}}),
            json!({"timestamp":"2026-01-01T00:00:04Z","type":"event_msg","payload":{"type":"user_message","message":"list files"}}),
            json!({"timestamp":"2026-01-01T00:00:05Z","type":"response_item","payload":{"type":"function_call","call_id":"call-1","name":"shell","arguments":"{\"command\":\"ls\"}"}}),
            json!({"timestamp":"2026-01-01T00:00:06Z","type":"response_item","payload":{"type":"function_call_output","call_id":"call-1","output":"README.md"}}),
            json!({"timestamp":"2026-01-01T00:00:07Z","type":"event_msg","payload":{"type":"task_complete","last_agent_message":"Done"}}),
        ],
    );

    let project_a = tmp.path().join("spans-a");
    let project_b = tmp.path().join("spans-b");
    let (result_a, result_b) = tokio::join!(
        import_transcript(
            &transcript,
            ImportSource::Codex,
            import_daemon::target(&project_a, None).await,
            false
        ),
        import_transcript(
            &transcript,
            ImportSource::Codex,
            import_daemon::target(&project_b, None).await,
            false
        ),
    );
    result_a.unwrap();
    result_b.unwrap();

    for project in [&project_a, &project_b] {
        let rows = rows(&project.join("codex-concurrent.ndjson"));
        assert_eq!(inserted(&rows, "task"), 2, "session and one turn");
        assert_eq!(inserted(&rows, "tool"), 1);
    }
}

#[tokio::test]
async fn imports_native_claude_transcript_with_multiple_turns_and_tools() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("claude.jsonl");
    write_jsonl(
        &transcript,
        &[
            json!({"type":"user","timestamp":"2026-01-01T00:00:01Z","sessionId":"claude-past","cwd":"/tmp/demo","version":"2.0.0","message":{"role":"user","content":"run it"}}),
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:02Z","sessionId":"claude-past","requestId":"req-1","message":{"id":"msg-1","model":"claude-test","role":"assistant","content":[{"type":"tool_use","id":"tool-1","name":"Bash","input":{"command":"true"}}],"usage":{"input_tokens":10,"output_tokens":3}}}),
            json!({"type":"user","timestamp":"2026-01-01T00:00:03Z","sessionId":"claude-past","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tool-1","content":"ok","is_error":false}]}}),
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:04Z","sessionId":"claude-past","requestId":"req-2","message":{"id":"msg-2","model":"claude-test","role":"assistant","content":[{"type":"text","text":"done"}],"usage":{"input_tokens":12,"output_tokens":2}}}),
            json!({"type":"user","timestamp":"2026-01-01T00:00:05Z","sessionId":"claude-past","message":{"role":"user","content":"again"}}),
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:06Z","sessionId":"claude-past","requestId":"req-3","message":{"id":"msg-3","model":"claude-test","role":"assistant","content":[{"type":"text","text":"again done"}],"usage":{"input_tokens":14,"output_tokens":2}}}),
        ],
    );

    let output = tmp.path().join("spans");
    import_transcript(
        &transcript,
        ImportSource::Claude,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();

    let rows = rows(&output.join("claude-past.ndjson"));
    assert_eq!(inserted(&rows, "task"), 3, "session and two turns");
    assert_eq!(inserted(&rows, "llm"), 3);
    assert_eq!(inserted(&rows, "tool"), 1);
    assert!(rows.iter().any(|row| {
        row.pointer("/Insert/metadata/recovered_from_transcript")
            .and_then(Value::as_bool)
            == Some(true)
    }));
}

#[tokio::test]
async fn importing_claude_preserves_the_turn_limit_with_a_missing_counter() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("claude.jsonl");
    write_jsonl(
        &transcript,
        &[
            json!({"type":"user","sessionId":"claude-limit","timestamp":"2026-01-01T00:00:01Z","message":{"role":"user","content":"run it"}}),
            json!({"type":"assistant","sessionId":"claude-limit","timestamp":"2026-01-01T00:00:02Z","message":{"id":"message","model":"claude-test","content":[{"type":"text","text":"working"}]}}),
            json!({"type":"attachment","sessionId":"claude-limit","timestamp":"2026-01-01T00:00:03Z","attachment":{"type":"max_turns_reached","maxTurns":1,"turnCount":null}}),
        ],
    );

    let output = tmp.path().join("spans");
    import_transcript(
        &transcript,
        ImportSource::Claude,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();

    let rows = rows(&output.join("claude-limit.ndjson"));
    let turn = rows
        .iter()
        .filter_map(|op| op.get("Insert"))
        .find(|row| row["name"] == "Turn 1")
        .unwrap();
    for (id, field) in [
        (&turn["span_id"], "outcome"),
        (&turn["parent_span_ids"][0], "session_status"),
    ] {
        let metadata = rows
            .iter()
            .filter_map(|op| op.get("Merge"))
            .filter(|row| &row["span_id"] == id)
            .filter_map(|row| row.get("metadata"))
            .rfind(|metadata| metadata.get(field).is_some())
            .unwrap();
        assert_eq!(metadata[field], "interrupted");
        assert_eq!(metadata["termination_reason"], "max_turns");
        assert_eq!(metadata["max_turns"], 1);
        assert!(metadata.get("turn_count").is_none());
    }
}

#[tokio::test]
async fn imports_claude_followups_as_sequential_turns_after_a_compact_summary() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("claude.jsonl");
    write_jsonl(
        &transcript,
        &[
            json!({"type":"user","timestamp":"2026-01-01T00:00:01Z","sessionId":"claude-followup","cwd":"/tmp/demo","message":{"content":"first request"}}),
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:02Z","sessionId":"claude-followup","requestId":"first-response","message":{"id":"first-response","model":"claude-test","content":[{"type":"text","text":"first response"}],"usage":{"input_tokens":1,"output_tokens":1}}}),
            json!({"type":"user","timestamp":"2026-01-01T00:00:03Z","sessionId":"claude-followup","isCompactSummary":true,"message":{"content":"internal summary"}}),
            json!({"type":"user","timestamp":"2026-01-01T00:00:04Z","sessionId":"claude-followup","message":{"content":"follow up"}}),
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:05Z","sessionId":"claude-followup","requestId":"second-response","message":{"id":"second-response","model":"claude-test","content":[{"type":"text","text":"second response"}],"usage":{"input_tokens":1,"output_tokens":1}}}),
        ],
    );
    let subagents = tmp.path().join("claude/subagents");
    std::fs::create_dir_all(&subagents).unwrap();
    write_jsonl(
        &subagents.join("agent-orphan-followup.jsonl"),
        &[
            json!({"type":"user","isSidechain":true,"agentId":"orphan-followup","timestamp":"2026-01-01T00:00:04Z","sessionId":"claude-followup","message":{"content":"follow up"}}),
            json!({"type":"assistant","isSidechain":true,"agentId":"orphan-followup","timestamp":"2026-01-01T00:00:04Z","sessionId":"claude-followup","message":{"content":[{"type":"text","text":"follow up"}]}}),
        ],
    );
    write_jsonl(
        &subagents.join("agent-orphan-summary.jsonl"),
        &[
            json!({"type":"user","isSidechain":true,"agentId":"orphan-summary","timestamp":"2026-01-01T00:00:05Z","sessionId":"claude-followup","message":{"content":"summarize the session"}}),
            json!({"type":"assistant","isSidechain":true,"agentId":"orphan-summary","timestamp":"2026-01-01T00:00:05Z","sessionId":"claude-followup","message":{"content":[{"type":"text","text":"internal summary"}]}}),
        ],
    );

    let output = tmp.path().join("spans");
    import_transcript(
        &transcript,
        ImportSource::Claude,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();

    let rows = rows(&output.join("claude-followup.ndjson"));
    let task_inserts = rows
        .iter()
        .filter_map(|op| op.get("Insert"))
        .filter(|row| row.get("span_type").and_then(Value::as_str) == Some("task"))
        .collect::<Vec<_>>();
    assert_eq!(
        task_inserts.len(),
        3,
        "unlinked child transcripts must not become subagents"
    );
    assert!(task_inserts.iter().all(|row| !row["name"]
        .as_str()
        .unwrap_or_default()
        .starts_with("subagent:")));
    assert!(task_inserts.iter().any(|row| row["name"] == "Turn 1"));
    assert!(task_inserts.iter().any(|row| row["name"] == "Turn 2"));
}

#[tokio::test]
async fn imports_non_monotonic_claude_records_into_their_native_turns() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("claude.jsonl");
    write_jsonl(
        &transcript,
        &[
            json!({"type":"user","uuid":"user-1","timestamp":"2026-01-01T00:00:01Z","sessionId":"claude-non-monotonic","cwd":"/tmp/demo","version":"2.0.0","message":{"role":"user","content":"first"}}),
            json!({"type":"assistant","uuid":"assistant-1","parentUuid":"user-1","timestamp":"2026-01-01T00:00:02Z","sessionId":"claude-non-monotonic","isApiErrorMessage":true,"apiErrorStatus":404,"error":"model_not_found","message":{"id":"msg-1","model":"<synthetic>","role":"assistant","content":[{"type":"text","text":"model unavailable"}],"usage":{"input_tokens":0,"output_tokens":0}}}),
            // Claude may append queue bookkeeping before conversation records
            // whose native timestamps are earlier.
            json!({"type":"queue-operation","operation":"enqueue","timestamp":"2026-01-01T00:00:10Z","sessionId":"claude-non-monotonic","content":"third"}),
            json!({"type":"queue-operation","operation":"dequeue","timestamp":"2026-01-01T00:00:10Z","sessionId":"claude-non-monotonic"}),
            json!({"type":"user","uuid":"user-2","parentUuid":"assistant-1","timestamp":"2026-01-01T00:00:05Z","sessionId":"claude-non-monotonic","message":{"role":"user","content":[{"type":"text","text":"second"}]}}),
            json!({"type":"assistant","uuid":"assistant-2","parentUuid":"user-2","timestamp":"2026-01-01T00:00:06Z","sessionId":"claude-non-monotonic","isApiErrorMessage":false,"message":{"id":"msg-2","model":"claude-test","role":"assistant","content":[{"type":"text","text":"second response"}],"usage":{"input_tokens":4,"output_tokens":2}}}),
            json!({"type":"user","uuid":"user-3","parentUuid":"assistant-2","timestamp":"2026-01-01T00:00:11Z","sessionId":"claude-non-monotonic","message":{"role":"user","content":"third"}}),
            json!({"type":"assistant","uuid":"assistant-3","parentUuid":"user-3","timestamp":"2026-01-01T00:00:12Z","sessionId":"claude-non-monotonic","isApiErrorMessage":true,"apiErrorStatus":429,"error":"rate_limit_error","message":{"id":"msg-3","model":"<synthetic>","role":"assistant","content":[{"type":"text","text":"rate limited"}],"usage":{"input_tokens":0,"output_tokens":0}}}),
        ],
    );

    let output = tmp.path().join("spans");
    import_transcript(
        &transcript,
        ImportSource::Claude,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();

    let rows = rows(&output.join("claude-non-monotonic.ndjson"));
    assert_eq!(inserted(&rows, "task"), 4, "session and three turns");
    assert_eq!(inserted(&rows, "llm"), 3);

    let insert_named = |name: &str| {
        rows.iter()
            .filter_map(|op| op.get("Insert"))
            .find(|row| row.get("name").and_then(Value::as_str) == Some(name))
            .unwrap()
    };
    let turn_1 = insert_named("Turn 1");
    let turn_2 = insert_named("Turn 2");
    let turn_3 = insert_named("Turn 3");
    let merged_turn = |turn: &Value| {
        let span_id = turn.get("span_id").and_then(Value::as_str).unwrap();
        rows.iter()
            .filter_map(|op| op.get("Merge"))
            .find(|row| row.get("span_id").and_then(Value::as_str) == Some(span_id))
            .unwrap()
    };
    assert_eq!(
        merged_turn(turn_1).get("end_ms").and_then(Value::as_i64),
        Some(1_767_225_602_000)
    );
    assert_eq!(
        merged_turn(turn_1).get("error").and_then(Value::as_str),
        Some("model_not_found")
    );
    assert_eq!(
        merged_turn(turn_2).get("end_ms").and_then(Value::as_i64),
        Some(1_767_225_606_000)
    );
    assert!(merged_turn(turn_2).get("error").is_none());
    assert_eq!(
        merged_turn(turn_3).get("error").and_then(Value::as_str),
        Some("rate_limit_error")
    );
    let llm = |request_id: &str| {
        rows.iter()
            .filter_map(|op| op.get("Insert"))
            .find(|row| {
                row.pointer("/metadata/request_id").and_then(Value::as_str) == Some(request_id)
            })
            .unwrap()
    };
    for (request_id, turn) in [("msg-1", turn_1), ("msg-2", turn_2), ("msg-3", turn_3)] {
        assert_eq!(
            llm(request_id)
                .pointer("/parent_span_ids/0")
                .and_then(Value::as_str),
            turn.get("span_id").and_then(Value::as_str)
        );
    }
    assert_eq!(
        llm("msg-1").get("error").and_then(Value::as_str),
        Some("model_not_found")
    );
    assert_eq!(
        llm("msg-1")
            .pointer("/metadata/api_error_status")
            .and_then(Value::as_u64),
        Some(404)
    );
    assert_eq!(
        llm("msg-3").get("error").and_then(Value::as_str),
        Some("rate_limit_error")
    );
}

fn project(id: &str) -> SessionConfig {
    SessionConfig {
        auth: BackendAuth {
            token: "test-token".into(),
            api_url: None,
            app_url: None,
            org_name: None,
            org_id: None,
        },
        destination: Some(TraceDestination::ProjectLogs {
            project_id: Some(id.into()),
            project_name: None,
        }),
        flush_mode: FlushMode::FireAndForget,
        additional_metadata: None,
        tags: Default::default(),
        span_plugins: Vec::new(),
    }
}

/// Span and trace ids of every delivered row.
fn identities(rows: &[Value]) -> std::collections::BTreeSet<(String, String)> {
    rows.iter()
        .filter_map(|row| {
            let row = row.get("Insert").or_else(|| row.get("Merge"))?;
            Some((
                row["span_id"].as_str()?.to_string(),
                row["root_span_id"].as_str()?.to_string(),
            ))
        })
        .collect()
}

/// A session already imported into one destination is translated again from
/// its start for another, so the second destination receives every span
/// rather than only what the first import left undelivered.
#[tokio::test]
async fn importing_into_another_destination_delivers_the_whole_session() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("rollout.jsonl");
    write_jsonl(
        &transcript,
        &[
            json!({"timestamp":"2026-01-01T00:00:01Z","type":"session_meta","payload":{"id":"codex-second-destination","cwd":"/tmp/demo","cli_version":"1.2.3"}}),
            json!({"timestamp":"2026-01-01T00:00:02Z","type":"turn_context","payload":{"model":"gpt-test"}}),
            json!({"timestamp":"2026-01-01T00:00:03Z","type":"event_msg","payload":{"type":"task_started","turn_id":"turn-1"}}),
            json!({"timestamp":"2026-01-01T00:00:04Z","type":"event_msg","payload":{"type":"user_message","message":"list files"}}),
            json!({"timestamp":"2026-01-01T00:00:05Z","type":"response_item","payload":{"type":"function_call","call_id":"call-1","name":"shell","arguments":"{\"command\":\"ls\"}"}}),
            json!({"timestamp":"2026-01-01T00:00:06Z","type":"response_item","payload":{"type":"function_call_output","call_id":"call-1","output":"README.md"}}),
            json!({"timestamp":"2026-01-01T00:00:07Z","type":"event_msg","payload":{"type":"task_complete","last_agent_message":"Done"}}),
        ],
    );
    // One daemon serves both imports.
    let output = tmp.path().join("spans");
    let path = output.join("codex-second-destination.ndjson");
    import_transcript(
        &transcript,
        ImportSource::Codex,
        import_daemon::target(&output, Some(project("project-a"))).await,
        false,
    )
    .await
    .unwrap();
    let first = rows(&path);
    import_transcript(
        &transcript,
        ImportSource::Codex,
        import_daemon::target(&output, Some(project("project-b"))).await,
        false,
    )
    .await
    .unwrap();
    let second = rows(&path)[first.len()..].to_vec();
    assert_eq!(inserted(&second, "task"), 2, "session and one turn");
    assert_eq!(inserted(&second, "tool"), 1);
    assert_eq!(identities(&second), identities(&first));
}

/// Repeating a completed import translates it from fresh state again, so it
/// reproduces the original span ids instead of opening new turns and a new
/// trace for the same work.
#[tokio::test]
async fn repeating_a_claude_import_reuses_its_span_ids() {
    let tmp = tempfile::tempdir().unwrap();
    let transcript = tmp.path().join("claude.jsonl");
    write_jsonl(
        &transcript,
        &[
            json!({"type":"user","timestamp":"2026-01-01T00:00:01Z","sessionId":"claude-repeat","cwd":"/tmp/demo","version":"2.0.0","message":{"role":"user","content":"run it"}}),
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:02Z","sessionId":"claude-repeat","requestId":"req-1","message":{"id":"msg-1","model":"claude-test","role":"assistant","content":[{"type":"text","text":"done"}],"usage":{"input_tokens":10,"output_tokens":3}}}),
            json!({"type":"user","timestamp":"2026-01-01T00:00:03Z","sessionId":"claude-repeat","message":{"role":"user","content":"again"}}),
            json!({"type":"assistant","timestamp":"2026-01-01T00:00:04Z","sessionId":"claude-repeat","requestId":"req-2","message":{"id":"msg-2","model":"claude-test","role":"assistant","content":[{"type":"text","text":"again done"}],"usage":{"input_tokens":12,"output_tokens":2}}}),
        ],
    );
    let output = tmp.path().join("spans");
    let path = output.join("claude-repeat.ndjson");
    let import = || async {
        import_transcript(
            &transcript,
            ImportSource::Claude,
            import_daemon::target(&output, None).await,
            false,
        )
        .await
        .unwrap()
    };
    import().await;
    let first = rows(&path);
    import().await;
    let second = rows(&path)[first.len()..].to_vec();
    assert_eq!(inserted(&second, "task"), 3, "session and two turns");
    assert_eq!(identities(&second), identities(&first));
}

#[tokio::test]
async fn github_agentic_workflows_import_uses_the_same_source_for_both_names() {
    use bt_daemon::{run_import, ImportArgs};
    use clap::Parser;

    #[derive(Parser)]
    struct Cli {
        #[command(flatten)]
        import: ImportArgs,
    }

    let tmp = tempfile::tempdir().unwrap();
    let original = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/github-agentic-workflows/agent-session.jsonl");
    let transcript = tmp.path().join("agent session.jsonl");
    std::fs::copy(original, &transcript).unwrap();
    let output = tmp.path().join("spans");
    let mut target = import_daemon::target(&output, None).await;
    target.route.tags.insert("ci".into());
    target.route.additional_metadata = Some(json!({"repo":"owner/demo"}));
    let parse_import = |source| {
        Cli::parse_from([
            "import",
            source,
            transcript.to_str().unwrap(),
            "--parent-span-id",
            "test-parent",
            "--parent-root-span-id",
            "test-root",
            "--parent-object-type",
            "project_logs",
            "--parent-object-id",
            "test-project",
        ])
        .import
    };
    let summaries = run_import(parse_import("github-agentic-workflows"), target.clone())
        .await
        .unwrap();
    assert_eq!(summaries.len(), 1);
    assert_eq!(summaries[0].session_id, "workflow-copilot");
    assert_eq!(summaries[0].root_span_id.as_deref(), Some("test-root"));
    assert!(summaries[0].finalized);

    let output_rows = rows(&output.join("workflow-copilot.ndjson"));
    assert_eq!(inserted(&output_rows, "task"), 3);
    assert_eq!(inserted(&output_rows, "tool"), 7);
    assert_eq!(inserted(&output_rows, "llm"), 2);
    let inserts = output_rows
        .iter()
        .filter_map(|op| op.get("Insert"))
        .collect::<Vec<_>>();
    let root = inserts
        .iter()
        .find(|row| row["name"] == "GitHub Agentic Workflows session")
        .unwrap();
    assert_eq!(root["parent_span_ids"], json!(["test-parent"]));
    assert_eq!(root["metadata"]["engine"], "copilot");
    assert_eq!(root["metadata"]["agent_version"], "1.2.3");
    assert_eq!(root["metadata"]["repo"], "owner/demo");
    assert_eq!(root["tags"], json!(["ci"]));
    assert_eq!(root["start_ms"], 1790848800000_i64);
    assert!(root["metadata"].get("apiKeySource").is_none());

    let root_end = output_rows
        .iter()
        .filter_map(|op| op.get("Merge"))
        .find(|row| row["span_id"] == root["span_id"] && row.get("end_ms").is_some())
        .unwrap();
    assert_eq!(root_end["output"][0]["content"], "Found it.\n");
    assert_eq!(
        root_end["metrics"],
        json!({
            "prompt_tokens":10.0, "completion_tokens":5.0, "tokens":15.0,
            "prompt_cached_tokens":4.0,
        })
    );
    assert_eq!(root_end["metadata"]["total_cost_usd"], 0.0);
    assert!(root_end.get("error").is_none());
    let read = inserts.iter().find(|row| row["name"] == "Read").unwrap();
    assert_eq!(read.get("input"), Some(&Value::Null));
    assert_eq!(read["start_ms"], 1790848804000_i64);
    assert_eq!(read["output"], false);
    assert_eq!(read["error"], r#"{"message":"Report unavailable"}"#);
    assert_eq!(read["metadata"]["structured_content"]["lines"], 0);
    let first_turn = inserts
        .iter()
        .find(|row| row["input"] == "Check the report.\n")
        .unwrap();
    assert_eq!(read["parent_span_ids"], json!([first_turn["span_id"]]));
    assert_eq!(read["metadata"]["turn_span_id"], first_turn["span_id"]);
    let child = inserts.iter().find(|row| row["name"] == "Child").unwrap();
    assert_eq!(child["parent_span_ids"], json!([read["span_id"]]));
    assert_eq!(child["metadata"]["turn_span_id"], first_turn["span_id"]);
    let grandchild = inserts
        .iter()
        .find(|row| row["name"] == "Grandchild")
        .unwrap();
    assert_eq!(grandchild["parent_span_ids"], json!([child["span_id"]]));
    assert_eq!(
        grandchild["metadata"]["turn_span_id"],
        first_turn["span_id"]
    );
    let nested_model = inserts
        .iter()
        .find(|row| row["name"] == "child-model")
        .unwrap();
    assert_eq!(nested_model["span_type"], "llm");
    assert_eq!(nested_model["parent_span_ids"], json!([child["span_id"]]));
    assert_eq!(
        nested_model["metadata"]["turn_span_id"],
        first_turn["span_id"]
    );
    let second_turn = inserts
        .iter()
        .find(|row| row["input"] == "Check again, please.")
        .unwrap();
    let ambiguous = inserts
        .iter()
        .find(|row| row["name"] == "Ambiguous launcher")
        .unwrap();
    assert_eq!(
        ambiguous["parent_span_ids"],
        json!([second_turn["span_id"]])
    );
    assert_eq!(
        ambiguous["metadata"]["turn_span_id"],
        second_turn["span_id"]
    );
    let find = inserts.iter().find(|row| row["name"] == "Find").unwrap();
    assert_eq!(find["output"], 0);
    assert_eq!(
        find["end_ms"].as_i64().unwrap() - find["start_ms"].as_i64().unwrap(),
        200
    );
    let dangling = inserts.iter().find(|row| row["name"] == "List").unwrap();
    assert!(dangling.get("end_ms").is_none());
    let llm = inserts
        .iter()
        .find(|row| row["span_type"] == "llm")
        .unwrap();
    assert_eq!(llm["metrics"]["tokens"], 11.0);
    assert!(llm.get("input").is_none());

    let second = run_import(parse_import("gh-aw"), target).await.unwrap();
    assert_eq!(second[0].root_span_id, summaries[0].root_span_id);
    let ids = |rows: &[Value]| -> Vec<Value> {
        rows.iter()
            .filter_map(|row| row.pointer("/Insert/span_id").cloned())
            .collect()
    };
    let replay = rows(&output.join("workflow-copilot.ndjson"));
    assert_eq!(ids(&replay[output_rows.len()..]), ids(&output_rows));
}

#[tokio::test]
async fn github_agentic_workflows_import_preserves_claude_final_answers_without_duplicates() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("agent-session.jsonl");
    let output = tmp.path().join("spans");
    write_jsonl(
        &file,
        &[
            json!({"type":"session.init","data":{"sourceEngine":"claude","sessionId":"workflow-claude"}}),
            json!({"type":"user.message","data":{"content":"First question"}}),
            json!({"type":"assistant.message","data":{"content":"An answer already in the transcript."}}),
            json!({"type":"session.result","data":{"result":"An answer already in the transcript."}}),
            json!({"type":"user.message","data":{"content":"Second question"}}),
            json!({"type":"assistant.message","data":{"content":"I'll check."}}),
            json!({"type":"session.result","data":{"result":"The final answer."}}),
            json!({"type":"session.result","data":{"result":"The final answer."}}),
        ],
    );
    import_transcript(
        &file,
        ImportSource::GitHubAgenticWorkflows,
        import_daemon::target(&output, None).await,
        false,
    )
    .await
    .unwrap();

    let output_rows = rows(&output.join("workflow-claude.ndjson"));
    let outputs = output_rows
        .iter()
        .filter_map(|row| row.pointer("/Merge/output"))
        .collect::<Vec<_>>();
    let first_answer =
        json!([{"role":"assistant","content":"An answer already in the transcript."}]);
    let final_answer = json!([
        {"role":"assistant","content":"I'll check."},
        {"role":"assistant","content":"The final answer."},
    ]);
    // The outputs are the first turn, second turn, and session.
    assert_eq!(outputs, vec![&first_answer, &final_answer, &final_answer]);
}

#[tokio::test]
async fn github_agentic_workflows_import_accepts_partial_sessions_and_reports_bad_lines() {
    let tmp = tempfile::tempdir().unwrap();
    let file = tmp.path().join("agent-session.jsonl");
    let output = tmp.path().join("spans");
    let target = import_daemon::target(&output, None).await;
    std::fs::write(
        &file,
        "\n{\"type\":\"assistant.message\",\"data\":{\"content\":\"partial\"}}\n{\"type\":",
    )
    .unwrap();
    let error = import_transcript(
        &file,
        ImportSource::GitHubAgenticWorkflows,
        target.clone(),
        false,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("agent-session.jsonl line 3"));
    assert!(!output.exists());

    std::fs::write(&file, "\n").unwrap();
    let error = import_transcript(
        &file,
        ImportSource::GitHubAgenticWorkflows,
        target.clone(),
        false,
    )
    .await
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("contains no supported GitHub Agentic Workflows agent events"));

    // Headerless artifacts can be untimed and may have no native session ID.
    write_jsonl(
        &file,
        &[json!({"type":"assistant.refusal","data":{"reason":"content_filter","content":null}})],
    );
    let first = import_transcript(
        &file,
        ImportSource::GitHubAgenticWorkflows,
        target.clone(),
        false,
    )
    .await
    .unwrap();
    let renamed = tmp.path().join("renamed.jsonl");
    std::fs::rename(&file, &renamed).unwrap();
    let second = import_transcript(
        &renamed,
        ImportSource::GitHubAgenticWorkflows,
        target,
        false,
    )
    .await
    .unwrap();
    assert_eq!(first[0].session_id, second[0].session_id);
    assert!(first[0].session_id.starts_with("artifact-"));
    let rows = rows(&output.join(format!("{}.ndjson", first[0].session_id)));
    assert_eq!(inserted(&rows, "llm"), 0);
    assert!(rows
        .iter()
        .all(|row| row.pointer("/Insert/start_ms").is_none()
            && row.pointer("/Merge/end_ms").is_none()));
}
