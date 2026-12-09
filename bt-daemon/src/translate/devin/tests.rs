use crate::translate::{AgentTranslator, Registry, SessionCtx, SpanOp, SpanType};
use crate::wire::Envelope;
use serde_json::{json, Value};

fn send(
    translator: &mut dyn AgentTranslator,
    event: &str,
    ts_ms: i64,
    fields: Value,
) -> Vec<SpanOp> {
    send_with_invocation(translator, event, ts_ms, fields, None)
}

fn send_with_invocation(
    translator: &mut dyn AgentTranslator,
    event: &str,
    ts_ms: i64,
    fields: Value,
    invocation: Option<&str>,
) -> Vec<SpanOp> {
    let mut payload = json!({"hook_event_name": event, "session_id": "devin-fixture"});
    payload
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    translator
        .handle(
            &Envelope {
                source: "devin".into(),
                source_version: Some("3000.15.14".into()),
                session_id: "devin-fixture".into(),
                event: event.into(),
                ts_ms,
                payload,
                plugin_version: None,
                managed_run_id: invocation.map(str::to_owned),
                capture: None,
                route: None,
                config: None,
            },
            &SessionCtx {
                session_id: "devin-fixture".into(),
                config: None,
            },
        )
        .unwrap()
}

#[test]
fn correlates_overlapping_tools_and_captures_the_final_reply_after_restore() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("devin", "devin-fixture");
    let start = send(
        &mut *translator,
        "SessionStart",
        10,
        json!({"source": "startup"}),
    );
    let root = start[0].row();
    let submit = send(
        &mut *translator,
        "UserPromptSubmit",
        20,
        json!({"prompt_id": "p", "prompt": "Read both files", "source": "user"}),
    );
    let turn = submit[0].row();
    assert_eq!(turn.name, "Turn 1");
    assert_eq!(turn.metadata.as_ref().unwrap()["turn_number"], 1);
    assert_eq!(turn.parent_span_ids, [root.span_id.as_str()]);
    assert_eq!(
        turn.input,
        Some(json!([{"role": "user", "content": "Read both files"}]))
    );

    let pre = |id: &str, command: &str| {
        json!({
            "prompt_id": "p", "tool_name": "exec", "tool_input": {"command": command}, "tool_use_id": id
        })
    };
    let first = send(
        &mut *translator,
        "PreToolUse",
        30,
        pre("exec:0#a", "cat a.txt"),
    );
    let second = send(
        &mut *translator,
        "PreToolUse",
        31,
        pre("exec:1#b", "cat missing.txt"),
    );
    assert_ne!(first[0].row().span_id, second[0].row().span_id);
    assert_eq!(second[0].row().parent_span_ids, [turn.span_id.as_str()]);
    assert_eq!(second[0].row().span_type, SpanType::Tool);

    let state = translator.save_state().unwrap();
    let mut restored = registry.create("devin", "devin-fixture");
    restored.restore_state(&state).unwrap();

    // Devin reports successful tool transport even when the shell command fails.
    let mut post = pre("exec:1#b", "cat missing.txt");
    post["tool_response"] = json!({"success": true, "output": "Output from command in shell sample:\ncat: missing.txt\n\nExit code: 1", "error": null});
    let finish = send(&mut *restored, "PostToolUse", 40, post.clone());
    assert!(matches!(finish.as_slice(), [SpanOp::Merge(_)]));
    assert_eq!(finish[0].row().span_id, second[0].row().span_id);
    assert_eq!(
        finish[0].row().output,
        Some(json!(
            "Output from command in shell sample:\ncat: missing.txt\n\nExit code: 1"
        ))
    );
    assert_eq!(
        finish[0].row().error.as_deref(),
        Some("Shell command exited with code 1")
    );
    assert_eq!(finish[0].row().metadata.as_ref().unwrap()["exit_code"], 1);
    assert_eq!(
        finish[0].row().metadata.as_ref().unwrap()["tool_outcome"],
        "error"
    );
    assert!(send(&mut *restored, "PostToolUse", 41, post).is_empty());

    let stop = send(
        &mut *restored,
        "Stop",
        50,
        json!({"prompt_id": "p", "stop_hook_active": false, "last_assistant_message": "One file is missing"}),
    );
    assert_eq!(stop[0].row().span_id, turn.span_id);
    assert!(stop[0].row().name.is_empty());
    assert_eq!(
        stop[0].row().output,
        Some(json!([{"role": "assistant", "content": "One file is missing"}]))
    );
    assert_eq!(stop[0].row().end_ms, Some(50));

    let end = send(
        &mut *restored,
        "SessionEnd",
        60,
        json!({"prompt_id": "p", "reason": "other"}),
    );
    assert_eq!(end.len(), 2);
    let incomplete = end[0].row();
    assert_eq!(incomplete.span_id, first[0].row().span_id);
    assert_eq!(
        incomplete.turn_span_id.as_deref(),
        Some(turn.span_id.as_str())
    );
    assert_eq!(incomplete.metadata.as_ref().unwrap()["incomplete"], true);
    assert!(incomplete.error.is_none());
    assert_eq!(end[1].row().span_id, root.span_id);
    assert_eq!(end[1].row().end_ms, Some(60));
    let resume = send(
        &mut *restored,
        "SessionStart",
        70,
        json!({"source": "resume"}),
    );
    assert_eq!(resume[0].row().span_id, root.span_id);
    assert_eq!(resume[0].row().end_ms, Some(70));
    let resumed = send(
        &mut *restored,
        "UserPromptSubmit",
        80,
        json!({"prompt_id": "next", "prompt": "Try again"}),
    );
    assert_eq!(resumed[0].row().span_id, root.span_id);
    assert_eq!(resumed[0].row().end_ms, Some(80));
    assert_eq!(resumed[1].row().parent_span_ids, [root.span_id.as_str()]);
    assert_ne!(resumed[1].row().span_id, turn.span_id);
    assert_eq!(resumed[1].row().name, "Turn 2");
    assert_eq!(
        resumed[1].row().metadata.as_ref().unwrap()["turn_number"],
        2
    );
}

#[test]
fn preserves_permission_requests_and_missing_tool_boundaries() {
    let mut translator = Registry::default_agents().create("devin", "devin-fixture");
    let mut tool = json!({"prompt_id": "p", "tool_name": "exec", "tool_use_id": "exec:0#a", "tool_input": {"command": "printf test"}});
    let permission = send(&mut *translator, "PermissionRequest", 10, tool.clone());
    let request = permission.last().unwrap().row();
    assert_eq!(request.tags, Some(vec!["permission-request".into()]));
    assert!(request.error.is_none());

    tool["tool_response"] = json!({"success": false, "output": null, "error": "tool failed"});
    let post = send(&mut *translator, "PostToolUse", 20, tool.clone());
    assert!(matches!(post.as_slice(), [SpanOp::Insert(_)]));
    assert!(post[0].row().start_ms.is_none());
    assert_eq!(post[0].row().error.as_deref(), Some("tool failed"));
    let pre = send(&mut *translator, "PreToolUse", 15, tool);
    assert!(matches!(pre.as_slice(), [SpanOp::Merge(_)]));
    assert_eq!(pre[0].row().span_id, post[0].row().span_id);
    assert_eq!(pre[0].row().start_ms, Some(15));
    assert!(send(
        &mut *translator,
        "PreToolUse",
        30,
        json!({"prompt_id": "p", "tool_name": "exec", "tool_input": {}})
    )
    .is_empty());
    assert!(send(&mut *translator, "FutureEvent", 40, json!({})).is_empty());
}

#[test]
fn closes_pending_turn_and_tool_on_shutdown_or_finalization() {
    let registry = Registry::default_agents();
    let ctx = SessionCtx {
        session_id: "devin-fixture".into(),
        config: None,
    };
    for explicit_end in [true, false] {
        let mut translator = registry.create("devin", "devin-fixture");
        let start = send(
            &mut *translator,
            "UserPromptSubmit",
            10,
            json!({"prompt_id": "p", "prompt": "Read a file"}),
        );
        let turn = start.last().unwrap().row();
        let mut tool = json!({"prompt_id": "p", "tool_name": "read", "tool_use_id": "read:1"});
        let pre = send(&mut *translator, "PreToolUse", 20, tool.clone());
        let state = translator.save_state().unwrap();
        let mut translator = registry.create("devin", "devin-fixture");
        translator.restore_state(&state).unwrap();

        let closed = if explicit_end {
            send(
                &mut *translator,
                "SessionEnd",
                30,
                json!({"prompt_id": "p"}),
            )
        } else {
            translator.finalize(&ctx).unwrap()
        };
        for opened in [turn, pre[0].row()] {
            let row = closed
                .iter()
                .find(|op| op.row().span_id == opened.span_id)
                .unwrap()
                .row();
            assert_eq!(row.end_ms, Some(if explicit_end { 30 } else { 20 }));
            assert_eq!(row.metadata.as_ref().unwrap()["incomplete"], true);
            assert_eq!(row.turn_span_id, opened.turn_span_id);
            assert!(row.output.is_none());
            assert!(row.error.is_none());
        }
        assert!(translator.finalize(&ctx).unwrap().is_empty());

        tool["tool_response"] = json!({"output": "file contents"});
        let late = send(&mut *translator, "PostToolUse", 35, tool);
        let completed = late.last().unwrap().row();
        assert_eq!(completed.span_id, pre[0].row().span_id);
        assert_eq!(completed.output, Some(json!("file contents")));
        assert_eq!(completed.metadata.as_ref().unwrap()["incomplete"], false);
        assert!(completed.error.is_none());
    }
}

#[test]
fn accepts_null_tool_success() {
    let mut translator = Registry::default_agents().create("devin", "devin-fixture");
    let ops = send(
        &mut *translator,
        "PostToolUse",
        20,
        json!({
            "tool_name": "read", "tool_use_id": "read:1",
            "tool_response": {"success": null, "output": "file contents"}
        }),
    );
    let tool = ops.last().unwrap().row();
    assert_eq!(tool.output, Some(json!("file contents")));
    assert_eq!(tool.end_ms, Some(20));
    assert!(tool.error.is_none());
}

#[test]
fn enriches_captured_turn_with_model_steps_after_restore() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("devin", "devin-fixture");
    let request = send(
        &mut *translator,
        "UserPromptSubmit",
        10,
        json!({"prompt_id":"p","prompt":"Read a file","source":"user"}),
    );
    let turn = request.last().unwrap().row();
    assert_eq!(turn.metadata.as_ref().unwrap()["prompt_source"], "user");
    let tool = send(
        &mut *translator,
        "PreToolUse",
        20,
        json!({"prompt_id":"p","tool_name":"read","tool_use_id":"read:1"}),
    );
    let state = translator.save_state().unwrap();
    let mut translator = registry.create("devin", "devin-fixture");
    translator.restore_state(&state).unwrap();
    let snapshot = json!({
        "reason": "other",
        "braintrust_atif": {
            "schema_version": "ATIF-v1.7", "session_id": "devin-fixture",
            "agent": {"version":"3000.16.16"},
            "steps": [
                {"source":"user","step_id":1,"message":"Read a file","timestamp":"2026-12-08T16:54:12.546Z"},
                {"source":"agent","step_id":2,"model_name":"model-a",
                 "timestamp":"2026-12-08T16:54:12.552Z","message":"I'll read it.",
                 "metrics":{"prompt_tokens":10,"completion_tokens":2,"cached_tokens":5},
                 "tool_calls":[{"tool_call_id":"read:1","function_name":"read","arguments":{"path":"a.txt"}}],
                 "observation":{"results":[{"source_call_id":"read:1","content":"file contents"}]}},
                {"source":"agent","step_id":3,"model_name":"model-a","message":"Finished.",
                 "metrics":{"completion_tokens":1}}
            ]
        }
    });
    let ops = send(&mut *translator, "SessionEnd", 30, snapshot.clone());
    let timing = ops.iter().find(|op| {
        let row = op.row();
        row.span_id == turn.span_id && row.start_ms.is_some()
    });
    assert!(timing.is_some_and(|op| op.row().name.is_empty()));
    let models: Vec<_> = ops
        .iter()
        .map(SpanOp::row)
        .filter(|row| row.span_type == SpanType::Llm)
        .collect();
    assert_eq!(models.len(), 2);
    assert_eq!(models[0].parent_span_ids, [turn.span_id.as_str()]);
    assert_eq!(
        models[0].metrics,
        Some(json!({
            "prompt_tokens":10,"completion_tokens":2,"prompt_cached_tokens":5,"tokens":12
        }))
    );
    assert_eq!(models[1].metrics, Some(json!({"completion_tokens":1})));
    assert_eq!(models[0].start_ms, models[0].end_ms);
    assert_eq!(
        models[1].input.as_ref().unwrap()[2]["content"],
        "file contents"
    );
    assert!(ops.iter().any(|op| {
        let row = op.row();
        row.span_id == tool[0].row().span_id
            && row
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata["llm_span_id"] == models[0].span_id)
    }));
    assert_eq!(
        ops.last().unwrap().row().metadata.as_ref().unwrap()["termination_reason"],
        "other"
    );
    assert!(send(&mut *translator, "SessionEnd", 31, snapshot)
        .iter()
        .all(|op| op.row().span_type != SpanType::Llm));
}

#[test]
fn managed_capture_combines_native_timing_with_atif_usage_and_reparents_hook_tools() {
    let mut translator = Registry::default_agents().create("devin", "devin-fixture");
    let turn = send(
        &mut *translator,
        "UserPromptSubmit",
        1_050,
        json!({"prompt_id":"hook-prompt","prompt":"Read the file"}),
    )[1]
    .row()
    .span_id
    .clone();
    let invoke = Some("invocation");
    let hook = json!({"prompt_id":"hook-prompt","tool_name":"read","tool_use_id":"child-read","tool_input":{"file_path":"a.txt"}});
    assert!(
        send_with_invocation(&mut *translator, "PreToolUse", 1400, hook.clone(), invoke).is_empty()
    );
    let mut post = hook;
    post["tool_response"] = json!({"success":true,"output":"full hook output"});
    assert!(send_with_invocation(&mut *translator, "PostToolUse", 1450, post, invoke).is_empty());
    let ctx = SessionCtx {
        session_id: "devin-fixture".into(),
        config: None,
    };
    translator.prepare_retirement();
    let saved = translator.save_state().unwrap();
    assert!(translator
        .finalize(&ctx)
        .unwrap()
        .iter()
        .all(|op| op.row().span_type != SpanType::Tool));
    let mut translator = Registry::default_agents().create("devin", "devin-fixture");
    translator.restore_state(&saved).unwrap();
    let snapshot = json!({"invocation":"invocation","records":[
        {"event.name":"user_prompt","event.sequence":1,"session.id":"account:devin-fixture","user.id":"account","prompt.id":"native-prompt","timestamp_ms":1000},
        {"event.name":"api_request","event.sequence":2,"session.id":"devin-fixture","prompt.id":"native-prompt","request_id":"request-main","model":"swe","timestamp_ms":1300,"duration_ms":299,"usage.acu":0.25},
        {"event.name":"api_request","event.sequence":3,"session.id":"devin-fixture","prompt.id":"native-prompt","devin.agent_id":"child","devin.parent_agent_id":"root","request_id":"request-child","model":"subagent-default","usage_model":"Resolved child model","provider":"test-provider","timestamp_ms":1400,"duration_ms":50,"output_tokens":2},
        {"event.name":"tool_decision","event.sequence":4,"session.id":"devin-fixture","prompt.id":"native-prompt","devin.agent_id":"child","devin.parent_agent_id":"root","tool_name":"read","tool_use_id":"child-read","decision":"accept","source":"config","timestamp_ms":1405},
        {"event.name":"tool_result","event.sequence":5,"session.id":"devin-fixture","prompt.id":"native-prompt","devin.agent_id":"child","devin.parent_agent_id":"root","tool_name":"read","tool_use_id":"child-read","success":true,"timestamp_ms":1450,"duration_ms":40,"tool_output":"contents"},
        {"event.name":"tool_result","event.sequence":6,"session.id":"devin-fixture","prompt.id":"native-prompt","tool_name":"run_subagent","tool_use_id":"spawn","timestamp_ms":1460,"tool_input":"{\"task\":\"Read a.txt\"}","tool_output":"Subagent agent_id=child completed successfully:\n\nreport"}
    ],"atif":{"schema_version":"ATIF-v1.7","session_id":"devin-fixture","agent":{},"steps":[
        {"step_id":1,"source":"user","timestamp":"1970-01-01T00:00:01.000Z","message":"Read the file"},
        {"step_id":2,"source":"agent","timestamp":"1970-01-01T00:00:01.001Z","model_name":"swe","metrics":{"prompt_tokens":7,"completion_tokens":3},"tool_calls":[
            {"tool_call_id":"spawn","function_name":"run_subagent","arguments":{}}
        ],"observation":{"results":[{"source_call_id":"spawn","content":"report"}]}}
    ]}});
    let ops = send(
        &mut *translator,
        super::telemetry::EVENT,
        1_600,
        snapshot.clone(),
    );
    let rows: Vec<_> = ops.iter().map(SpanOp::row).collect();
    let models: Vec<_> = rows
        .iter()
        .filter(|row| row.span_type == SpanType::Llm)
        .collect();
    let root_model = models
        .iter()
        .find(|row| {
            row.metadata
                .as_ref()
                .is_some_and(|m| m["request_id"] == "request-main")
        })
        .unwrap();
    assert_eq!(root_model.start_ms, Some(1001));
    assert_eq!(root_model.end_ms, Some(1300));
    assert_eq!(root_model.metadata.as_ref().unwrap()["devin_acu"], 0.25);
    assert_eq!(
        root_model.metadata.as_ref().unwrap()["provider"],
        "cognition"
    );
    assert!(models.iter().any(|row| row.span_id == root_model.span_id
        && row
            .metrics
            .as_ref()
            .is_some_and(|m| m["prompt_tokens"] == 7)));
    let child = rows
        .iter()
        .find(|row| row.name == "Devin subagent")
        .unwrap();
    assert_eq!(child.parent_span_ids, [turn.as_str()]);
    assert_eq!(child.input, Some(json!({"task":"Read a.txt"})));
    assert_eq!(child.output, Some(json!("report")));
    assert!(models
        .iter()
        .any(|row| row.parent_span_ids == [child.span_id.as_str()]
            && row.input == Some(json!([{"role":"user","content":"Read a.txt"}]))
            && row.metadata.as_ref().is_some_and(
                |m| m["provider"] == "test-provider" && m["model"] == "Resolved child model"
            )));
    let first_tool_op = ops
        .iter()
        .find(|op| op.row().span_type == SpanType::Tool && op.row().name == "read")
        .unwrap();
    assert!(matches!(first_tool_op, SpanOp::Insert(_)));
    let read = first_tool_op.row();
    assert_eq!(read.parent_span_ids, [child.span_id.as_str()]);
    assert_eq!(read.output, Some(json!("full hook output")));
    assert!(rows.iter().any(|row| row
        .metadata
        .as_ref()
        .is_some_and(|m| m["decision"] == "accept" && m["decision_source"] == "config")));
    assert!(rows.iter().any(|row| row.name == "run_subagent"
        && row.output
            == Some(json!(
                "Subagent agent_id=child completed successfully:\n\nreport"
            ))));
}

#[test]
fn managed_resume_does_not_reemit_model_steps_from_the_prior_turn() {
    let mut translator = Registry::default_agents().create("devin", "devin-fixture");
    send_with_invocation(
        &mut *translator,
        "UserPromptSubmit",
        1010,
        json!({"prompt_id":"old","prompt":"Old"}),
        Some("first"),
    );
    let mut snapshot = json!({"invocation":"first","started_ms":900,"records":[
        {"event.name":"user_prompt","event.sequence":1,"session.id":"devin-fixture","prompt.id":"first","timestamp_ms":1000,"prompt":"Old"},
        {"event.name":"api_request","event.sequence":2,"session.id":"devin-fixture","prompt.id":"first","request_id":"first-model","model":"swe","timestamp_ms":1200,"duration_ms":190}
    ],"atif":{"schema_version":"ATIF-v1.7","session_id":"devin-fixture","agent":{},"steps":[
        {"step_id":1,"source":"user","timestamp":"1970-01-01T00:00:01Z","message":"Old"},
        {"step_id":2,"source":"agent","timestamp":"1970-01-01T00:00:01.010Z","model_name":"swe","message":"First reply"}
    ]}});
    let first = send(
        &mut *translator,
        super::telemetry::EVENT,
        1300,
        snapshot.clone(),
    );
    assert!(first
        .iter()
        .any(|op| matches!(op, SpanOp::Insert(row) if row.span_type == SpanType::Llm)));
    snapshot["invocation"] = json!("second");
    snapshot["started_ms"] = json!(2000);
    send_with_invocation(
        &mut *translator,
        "UserPromptSubmit",
        2010,
        json!({"prompt_id":"new","prompt":"New"}),
        Some("second"),
    );
    snapshot["records"] = json!([
        {"event.name":"user_prompt","event.sequence":1,"session.id":"devin-fixture","prompt.id":"second","timestamp_ms":2000,"prompt":"New"},
        {"event.name":"api_request","event.sequence":2,"session.id":"devin-fixture","prompt.id":"second","request_id":"second-model","model":"swe","timestamp_ms":2200,"duration_ms":190}
    ]);
    snapshot["atif"]["steps"].as_array_mut().unwrap().extend([
        json!({"step_id":3,"source":"user","timestamp":"1970-01-01T00:00:02Z","message":"New"}),
        json!({"step_id":4,"source":"agent","timestamp":"1970-01-01T00:00:02.010Z","model_name":"swe","message":"Second reply"}),
    ]);
    let resumed = send(&mut *translator, super::telemetry::EVENT, 2500, snapshot);
    let inserts: Vec<_> = resumed
        .iter()
        .filter_map(|op| match op {
            SpanOp::Insert(row) if row.span_type == SpanType::Llm => Some(row),
            _ => None,
        })
        .collect();
    assert_eq!(inserts.len(), 1);
    assert_eq!(inserts[0].metadata.as_ref().unwrap()["atif_step_id"], 4);
}

#[test]
fn shell_overflow_keeps_the_preview_and_uses_a_sink_attachment() {
    let mut translator = Registry::default_agents().create("devin", "devin-fixture");
    let ops = send(
        &mut *translator,
        "PostToolUse",
        10,
        json!({"tool_name":"exec","tool_use_id":"exec-id",
            "tool_response":{"success":true,"output":"preview"},
            "braintrust_overflow":{"data":"ZnVsbCBvdXRwdXQ="}
        }),
    );
    let tool = ops.last().unwrap().row();
    let output = tool.output.as_ref().unwrap();
    assert_eq!(output["preview"], "preview");
    assert_eq!(output["full_output"]["type"], "_bt_attachment");
    assert_eq!(output["full_output"]["digest"], tool.attachments[0].digest);
    assert_eq!(tool.attachments[0].data, b"full output");
}

#[test]
fn managed_recovery_uses_the_completed_export_when_both_live_feeds_miss_a_turn() {
    let mut translator = Registry::default_agents().create("devin", "devin-fixture");
    let snapshot = json!({"invocation":"recovery","started_ms":2000,"records":[],
        "atif":{"schema_version":"ATIF-v1.7","session_id":"devin-fixture","agent":{},"steps":[
            {"step_id":1,"source":"user","timestamp":"1970-01-01T00:00:01Z","message":"old prompt"},
            {"step_id":2,"source":"agent","timestamp":"1970-01-01T00:00:01.100Z","model_name":"swe","message":"old reply"},
            {"step_id":3,"source":"user","timestamp":"1970-01-01T00:00:02.010Z","message":"new prompt"},
            {"step_id":4,"source":"agent","timestamp":"1970-01-01T00:00:02.020Z","model_name":"swe","tool_calls":[
                {"tool_call_id":"read:1#native","function_name":"read","arguments":{"path":"a.txt"}}
            ],"observation":{"results":[{"source_call_id":"read:1#native","content":"file data"}]}},
            {"step_id":5,"source":"agent","timestamp":"1970-01-01T00:00:02.110Z","model_name":"swe","message":"new reply"}
        ]}
    });
    let ops = send(
        &mut *translator,
        super::telemetry::EVENT,
        2_200,
        snapshot.clone(),
    );
    let recovered = ops.iter().map(SpanOp::row).find(|row| row.is_turn).unwrap();
    assert_eq!(
        recovered.input.as_ref().unwrap()[0]["content"],
        "new prompt"
    );
    assert_eq!(
        recovered.output.as_ref().unwrap()[0]["content"],
        "new reply"
    );
    assert!(ops
        .iter()
        .any(|op| op.row().span_type == SpanType::Tool
            && op.row().output == Some(json!("file data"))));
    assert!(!ops.iter().any(|op| op.row().start_ms == Some(1_100)));
    let saved = translator.save_state().unwrap();
    let mut restored = Registry::default_agents().create("devin", "devin-fixture");
    restored.restore_state(&saved).unwrap();
    assert!(send(&mut *restored, super::telemetry::EVENT, 2_300, snapshot).is_empty());
}

#[test]
fn telemetry_recovers_a_missing_stop_and_preserves_an_observed_stop() {
    for lifecycle in [None, Some("SessionEnd"), Some("Stop")] {
        let mut translator = Registry::default_agents().create("devin", "devin-fixture");
        let turn = send_with_invocation(
            &mut *translator,
            "UserPromptSubmit",
            1010,
            json!({"prompt_id":"hook","prompt":"Hello"}),
            Some("current"),
        )[1]
        .row()
        .span_id
        .clone();
        if let Some(event) = lifecycle {
            send_with_invocation(
                &mut *translator,
                event,
                1200,
                json!({"prompt_id":"hook","last_assistant_message":"From Stop"}),
                Some("current"),
            );
        }

        let ops = send(
            &mut *translator,
            super::telemetry::EVENT,
            1300,
            json!({
                "invocation":"current", "records":[
                    {"event.name":"user_prompt","event.sequence":1,"session.id":"devin-fixture","prompt.id":"native","timestamp_ms":1000,"prompt":"Hello"},
                    {"event.name":"assistant_response","event.sequence":2,"session.id":"devin-fixture","prompt.id":"native","timestamp_ms":1100,"response":"From telemetry"}
                ]
            }),
        );
        let row = ops
            .iter()
            .map(SpanOp::row)
            .find(|row| row.span_id == turn)
            .unwrap();
        assert!(row.input.is_none());
        if lifecycle == Some("Stop") {
            assert!(row.output.is_none());
            assert!(row.end_ms.is_none());
        } else {
            assert_eq!(
                row.output,
                Some(json!([{"role":"assistant","content":"From telemetry"}]))
            );
            assert_eq!(row.end_ms, Some(1100));
            if lifecycle == Some("SessionEnd") {
                assert_eq!(row.metadata.as_ref().unwrap()["incomplete"], false);
            }
        }
        assert!(translator
            .finalize(&SessionCtx {
                session_id: "devin-fixture".into(),
                config: None,
            })
            .unwrap()
            .iter()
            .all(|op| op.row().span_id != turn));
    }
}

#[test]
fn atif_recovers_tool_output_and_shutdown_closes_the_missing_end() {
    let mut translator = Registry::default_agents().create("devin", "devin-fixture");
    send(
        &mut *translator,
        "UserPromptSubmit",
        10,
        json!({"prompt_id":"p","prompt":"Read"}),
    );
    let mut tool = json!({"prompt_id":"p","tool_name":"read","tool_use_id":"read:1"});
    let pre = send(&mut *translator, "PreToolUse", 20, tool.clone());
    let id = &pre[0].row().span_id;
    let ops = send(
        &mut *translator,
        "SessionEnd",
        30,
        json!({
            "braintrust_atif":{
                "schema_version":"ATIF-v1.7","session_id":"devin-fixture","agent":{},"steps":[
                    {"step_id":1,"source":"user","message":"Read"},
                    {"step_id":2,"source":"agent","model_name":"swe-2-high","tool_calls":[
                        {"tool_call_id":"read:1","function_name":"read","arguments":{}}
                    ],"observation":{"results":[{"source_call_id":"read:1","content":"recovered"}]}}
                ]
            }
        }),
    );
    let rows: Vec<_> = ops
        .iter()
        .map(SpanOp::row)
        .filter(|row| row.span_id == *id)
        .collect();
    assert!(rows
        .iter()
        .any(|row| row.output == Some(json!("recovered"))));
    assert!(rows
        .iter()
        .any(|row| row.end_ms == Some(30) && row.metadata.as_ref().unwrap()["incomplete"] == true));
    assert!(ops
        .iter()
        .map(SpanOp::row)
        .any(|row| row.span_type == SpanType::Llm
            && row.metadata.as_ref().unwrap()["provider"] == "cognition"));

    tool["tool_response"] = json!({"output":"from hook"});
    let late = send(&mut *translator, "PostToolUse", 35, tool);
    let completed = late.last().unwrap().row();
    assert_eq!(completed.span_id, *id);
    assert_eq!(completed.end_ms, Some(35));
    assert_eq!(completed.metadata.as_ref().unwrap()["incomplete"], false);
}

#[test]
fn a_turn_created_by_a_tool_recovers_its_prompt_from_telemetry_or_atif() {
    for telemetry in [false, true] {
        let mut translator = Registry::default_agents().create("devin", "devin-fixture");
        let start = send(
            &mut *translator,
            "PreToolUse",
            1010,
            json!({"prompt_id":"hook","tool_name":"read","tool_use_id":"read:1"}),
        );
        let turn = start.iter().find(|op| op.row().is_turn).unwrap().row();
        assert!(turn.input.is_none());

        let atif = json!({"session_id":"devin-fixture","schema_version":"ATIF-v1.7","steps":[
            {"source":"user","step_id":1,"message":"Prompt from ATIF"},
            {"source":"agent","step_id":2,"tool_calls":[{"tool_call_id":"read:1","function_name":"read","arguments":{}}]}
        ]});
        let ops = if telemetry {
            send(
                &mut *translator,
                super::telemetry::EVENT,
                1300,
                json!({
                    "invocation":"current","atif":atif,"records":[
                        {"event.name":"user_prompt","event.sequence":1,"session.id":"devin-fixture","prompt.id":"native","timestamp_ms":1000,"prompt":"Prompt from telemetry"},
                        {"event.name":"tool_result","event.sequence":2,"session.id":"devin-fixture","prompt.id":"native","timestamp_ms":1100,"tool_name":"read","tool_use_id":"read:1"}
                    ]
                }),
            )
        } else {
            send(
                &mut *translator,
                "SessionEnd",
                1300,
                json!({"braintrust_atif":atif}),
            )
        };
        let inputs: Vec<_> = ops
            .iter()
            .map(SpanOp::row)
            .filter(|row| row.span_id == turn.span_id)
            .filter_map(|row| row.input.as_ref())
            .collect();
        let expected = if telemetry {
            "Prompt from telemetry"
        } else {
            "Prompt from ATIF"
        };
        assert_eq!(inputs, [&json!([{"role":"user","content":expected}])]);
    }
}

#[test]
fn native_only_tool_is_created_with_its_parent_and_atif_enrichment() {
    let mut translator = Registry::default_agents().create("devin", "devin-fixture");
    let ops = send(
        &mut *translator,
        super::telemetry::EVENT,
        1300,
        json!({
            "invocation":"current","records":[
                {"event.name":"user_prompt","event.sequence":1,"session.id":"devin-fixture","prompt.id":"native","timestamp_ms":1000,"prompt":"Read"},
                {"event.name":"tool_result","event.sequence":2,"session.id":"devin-fixture","prompt.id":"native","timestamp_ms":1100,"tool_name":"read","tool_use_id":"read:1","tool_output":"native output"}
            ],"atif":{"schema_version":"ATIF-v1.7","session_id":"devin-fixture","steps":[
                {"step_id":1,"source":"user","timestamp":"1970-01-01T00:00:01Z","message":"Read"},
                {"step_id":2,"source":"agent","model_name":"swe-2-high","tool_calls":[
                    {"tool_call_id":"read:1","function_name":"read","arguments":{"file_path":"a.txt"}}
                ],"observation":{"results":[{"source_call_id":"read:1","content":"ATIF output"}]}}
            ]}
        }),
    );
    let turn = ops.iter().find(|op| op.row().is_turn).unwrap().row();
    let tools: Vec<_> = ops
        .iter()
        .filter(|op| op.row().span_type == SpanType::Tool)
        .collect();
    assert!(matches!(tools.as_slice(), [SpanOp::Insert(_)]));
    let tool = tools[0].row();
    assert_eq!(tool.parent_span_ids, [turn.span_id.as_str()]);
    assert_eq!(tool.input, Some(json!({"file_path":"a.txt"})));
    assert_eq!(tool.output, Some(json!("native output")));
    assert!(tool.metadata.as_ref().unwrap()["llm_span_id"].is_string());
}
