#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "Integration test assertions and fixtures fail immediately on unexpected values."
)]

#[path = "support/span_identity.rs"]
mod span_identity;

use braintrust_sdk_rust::{SpanComponents, SpanObjectType};
use bt_daemon::wire::{BackendAuth, Envelope, SessionRoute, TraceDestination};
use bt_daemon::{Registry, SessionCtx, SpanOp, SpanRow, SpanType, TURN_SPAN_ID_KEY};
use serde_json::json;
use span_identity::{assert_merges_preserve_insert_identity, assert_turn_lineage};
use std::collections::HashMap;

fn event(name: &str, ts_ms: i64, native: serde_json::Value) -> Envelope {
    Envelope {
        source: "pi".into(),
        source_version: Some("0.80.10".into()),
        plugin_version: Some("1.0.0".into()),
        session_id: "pi-session".into(),
        event: name.into(),
        ts_ms,
        managed_run_id: None,
        payload: json!({"event":native,"extension_version":"1.0.0","cwd":"."}),
        route: None,
        config: None,
        capture: None,
    }
}

/// A row's metadata without the git keys enriched from the test's cwd or
/// the given translator-owned keys.
fn metadata_without(row: &SpanRow, keys: &[&str]) -> serde_json::Value {
    let mut metadata = row.metadata.clone().unwrap();
    metadata
        .as_object_mut()
        .unwrap()
        .retain(|key, _| !key.starts_with("git_") && !keys.contains(&key.as_str()));
    metadata
}

fn reduce(ops: Vec<SpanOp>) -> HashMap<String, SpanRow> {
    assert_merges_preserve_insert_identity(&ops);
    let mut rows = HashMap::new();
    for op in ops {
        match op {
            SpanOp::Insert(row) => {
                rows.insert(row.span_id.clone(), row);
            }
            SpanOp::Merge(update) => {
                let row: &mut SpanRow = rows.entry(update.span_id.clone()).or_default();
                if !update.name.is_empty() {
                    row.name = update.name;
                }
                if update.end_ms.is_some() {
                    row.end_ms = update.end_ms;
                }
                if update.output.is_some() {
                    row.output = update.output;
                }
                if update.metadata.is_some() {
                    row.metadata = update.metadata;
                }
                if update.error.is_some() {
                    row.error = update.error;
                } else if update.clear_error {
                    row.error = None;
                }
            }
        }
    }
    rows
}

#[test]
fn pi_records_the_running_host_identity() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    let mut start = event("session_start", 1, json!({"reason":"new"}));
    start.source_version = Some("18.12.6".into());
    start.payload["host_name"] = json!("@oh-my-pi/pi-coding-agent");
    let ops = translator.handle(&start, &ctx).unwrap();
    let root = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.parent_span_ids.is_empty() => Some(row),
            _ => None,
        })
        .unwrap();
    assert_eq!(root.name, "Pi");
    assert_eq!(
        root.metadata.as_ref().unwrap()["host_name"],
        "@oh-my-pi/pi-coding-agent"
    );
    assert_eq!(root.metadata.as_ref().unwrap()["pi_version"], "18.12.6");
}

#[test]
fn pi_captures_custom_trigger_input_and_keeps_following_spans_in_its_turn() {
    let mut translator = Registry::default_agents().create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    let events = [
        event(
            "before_agent_start",
            1,
            json!({"message":"run the custom task"}),
        ),
        event(
            "context",
            2,
            json!({"messages":[{"role":"user","content":"run the custom task"}]}),
        ),
        event(
            "message_end",
            3,
            json!({"message":{"role":"assistant","provider":"openai","model":"gpt-5","content":[{"type":"text","text":"working"}]}}),
        ),
        event(
            "tool_execution_start",
            4,
            json!({"toolCallId":"call-1","toolName":"read","args":{"path":"README.md"}}),
        ),
        event(
            "tool_execution_end",
            5,
            json!({"toolCallId":"call-1","toolName":"read","result":"contents","isError":false}),
        ),
    ];
    let rows = reduce(
        events
            .iter()
            .flat_map(|event| translator.handle(event, &ctx).unwrap())
            .collect(),
    );
    let turn = rows.values().find(|row| row.is_turn).unwrap();
    assert_eq!(turn.input, Some(json!("run the custom task")));
    for row in rows
        .values()
        .filter(|row| matches!(row.span_type, SpanType::Llm | SpanType::Tool))
    {
        assert_eq!(row.parent_span_ids, vec![turn.span_id.clone()]);
    }
}

#[test]
fn pi_attributes_a_resolved_skill_command_to_its_turn() {
    let mut translator = Registry::default_agents().create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    let expanded = "<skill name=\"review\" location=\"/repo/skills/review/SKILL.md\">\nInstructions\n</skill>\n\nInspect";
    let events = [
        event(
            "input",
            1,
            json!({"text":"/skill:review Inspect","source":"interactive"}),
        ),
        event("before_agent_start", 2, json!({"prompt":expanded})),
        event("agent_end", 3, json!({})),
        event("input", 4, json!({"text":expanded,"source":"interactive"})),
        event("before_agent_start", 5, json!({"prompt":expanded})),
    ];
    let rows = reduce(
        events
            .iter()
            .flat_map(|event| translator.handle(event, &ctx).unwrap())
            .collect(),
    );
    let first = rows.values().find(|row| row.name == "Turn 1").unwrap();
    assert_eq!(
        first.metadata.as_ref().unwrap()["loaded_skills"],
        json!([{"name":"review"}])
    );
    let second = rows.values().find(|row| row.name == "Turn 2").unwrap();
    assert!(second
        .metadata
        .as_ref()
        .unwrap()
        .get("loaded_skills")
        .is_none());
}

#[test]
fn pi_preserves_prompt_images_and_native_context_and_tool_images() {
    let mut translator = Registry::default_agents().create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    let images = json!([
        {"type":"image","data":"cG5n","mimeType":"image/png"},
        {"type":"image","data":"anBlZw==","mimeType":"image/jpeg"}
    ]);
    let messages = json!([{"role":"user","content":[
        {"type":"text","text":"/skill:review compare these images"},
        images[0], images[1]
    ]}]);
    let tool_result = json!({"content":[
        {"type":"text","text":"Read image"}, images[0]
    ]});
    let events = [
        event(
            "before_agent_start",
            1,
            json!({
                "messageType":"user", "prompt":"/skill:review compare these images", "images":images
            }),
        ),
        event("context", 2, json!({"messages":messages})),
        event(
            "message_end",
            3,
            json!({"message":{
                "role":"assistant", "content":[{"type":"text","text":"Inspecting"}]
            }}),
        ),
        event(
            "tool_execution_start",
            4,
            json!({
                "toolCallId":"read-image", "toolName":"read", "args":{"path":"image.png"}
            }),
        ),
        event(
            "tool_execution_end",
            5,
            json!({
                "toolCallId":"read-image", "toolName":"read", "result":tool_result
            }),
        ),
        event("agent_end", 6, json!({})),
        event("before_agent_start", 7, json!({"prompt":"continue"})),
    ];
    let rows = reduce(
        events
            .iter()
            .flat_map(|event| translator.handle(event, &ctx).unwrap())
            .collect(),
    );
    let turn = rows.values().find(|row| row.name == "Turn 1").unwrap();
    assert_eq!(
        turn.input,
        Some(json!([
            {"type":"text","text":"/skill:review compare these images"},
            {"type":"image_url","image_url":{"url":"data:image/png;base64,cG5n"}},
            {"type":"image_url","image_url":{"url":"data:image/jpeg;base64,anBlZw=="}}
        ]))
    );
    assert_eq!(
        turn.metadata.as_ref().unwrap()["loaded_skill_names"],
        json!(["review"])
    );
    let llm = rows
        .values()
        .find(|row| row.span_type == SpanType::Llm)
        .unwrap();
    assert_eq!(llm.input, Some(messages));
    let tool = rows.values().find(|row| row.name == "read").unwrap();
    assert_eq!(tool.output, Some(tool_result));
    let next_turn = rows.values().find(|row| row.name == "Turn 2").unwrap();
    assert_eq!(next_turn.input, Some(json!("continue")));
}

#[test]
fn pi_handles_image_only_prompts_and_absent_images() {
    for (native, expected) in [
        (
            json!({"prompt":"", "images":[{"type":"image","data":"cG5n","mimeType":"image/png"}]}),
            json!([{"type":"image_url","image_url":{"url":"data:image/png;base64,cG5n"}}]),
        ),
        (json!({"prompt":"plain"}), json!("plain")),
        (json!({"prompt":"plain", "images":[]}), json!("plain")),
        (json!({"prompt":"plain", "images":null}), json!("plain")),
        (
            json!({"messageType":"custom", "message":{"role":"custom","content":[{"type":"text","text":"work"}]}}),
            json!({"role":"custom","content":[{"type":"text","text":"work"}]}),
        ),
    ] {
        let mut translator = Registry::default_agents().create("pi", "pi-session");
        let ctx = SessionCtx {
            session_id: "pi-session".into(),
            config: None,
        };
        let ops = translator
            .handle(&event("before_agent_start", 1, native.clone()), &ctx)
            .unwrap();
        let turn = ops
            .iter()
            .find_map(|op| match op {
                SpanOp::Insert(row) if row.is_turn => Some(row),
                _ => None,
            })
            .unwrap();
        assert_eq!(turn.input, Some(expected), "native input: {native}");
    }
}

#[test]
fn pi_builds_turn_llm_tool_compaction_and_shutdown_spans() {
    let registry = Registry::default_agents();
    assert!(registry.sources().contains(&"pi".to_string()));
    let mut translator = registry.create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    let events = vec![
        event("session_start", 1, json!({"reason":"new"})),
        event(
            "before_agent_start",
            2,
            json!({"prompt":"/skill:review inspect"}),
        ),
        event(
            "context",
            3,
            json!({"messages":[{"role":"user","content":"inspect"}]}),
        ),
        event(
            "before_provider_request",
            3,
            json!({"payload":{
                "model":"gpt-5",
                "instructions":"system prompt",
                "messages":[{"role":"user","content":"inspect"}],
                "tools":[
                    {"type":"function","name":"read","description":"Read a file","parameters":{"type":"object"},"strict":null},
                    {"type":"web_search"}
                ],
                "tool_choice":"auto",
                "max_output_tokens":4096,
                "temperature":0.2
            }}),
        ),
        event(
            "message_update",
            4,
            json!({"assistantMessageEvent":{"type":"text_delta"}}),
        ),
        event(
            "message_end",
            5,
            json!({"message":{"role":"assistant","provider":"openai","model":"gpt-5","content":[{"type":"thinking","thinking":"reason"},{"type":"text","text":"done"}],"usage":{"input":5,"output":2,"cacheRead":3,"cacheWrite":4,"cacheWrite1h":1,"reasoning":1,"totalTokens":14,"cost":{"input":0.1,"output":0.2,"total":0.3}}}}),
        ),
        event(
            "tool_execution_start",
            6,
            json!({"toolCallId":"call-1","toolName":"read","args":{"path":"skills/review/SKILL.md"}}),
        ),
        event(
            "tool_execution_end",
            7,
            json!({"toolCallId":"call-1","toolName":"read","result":"contents","isError":false}),
        ),
        event(
            "tool_execution_start",
            8,
            json!({"toolCallId":"call-2","toolName":"write","args":{"path":"readonly"}}),
        ),
        event(
            "tool_execution_end",
            9,
            json!({"toolCallId":"call-2","toolName":"write","result":{"stderr":"permission denied"},"isError":true}),
        ),
        event(
            "session_before_compact",
            10,
            json!({
                "preparation":{
                    "tokensBefore":100,
                    "firstKeptEntryId":"kept-1",
                    "messagesToSummarize":[{"role":"user","content":"large history"}],
                    "turnPrefixMessages":[{"role":"assistant","content":"prefix"}]
                },
                "branchEntries":[{"type":"message","message":{"role":"user","content":"large history"}}]
            }),
        ),
        event(
            "session_compact",
            11,
            json!({"compactionEntry":{"summary":"short","tokensBefore":100,"timestamp":"2026-01-01T00:00:11Z"}}),
        ),
        event("agent_end", 12, json!({"messages":[]})),
        event("before_agent_start", 13, json!({"prompt":"continue"})),
        // Pi normally puts compactionSummary first itself. Omitting it here
        // verifies that session_compact still establishes the active base.
        event(
            "context",
            14,
            json!({"messages":[{"role":"user","content":"continue"}]}),
        ),
        event(
            "message_end",
            15,
            json!({"message":{"role":"assistant","provider":"openai","model":"gpt-5","content":[{"type":"text","text":"continued"}],"usage":{"input":3,"output":1,"totalTokens":4}}}),
        ),
        event("agent_end", 16, json!({"messages":[]})),
        event("session_shutdown", 17, json!({"reason":"quit"})),
    ];
    let mut ops = Vec::new();
    for event in events {
        ops.extend(translator.handle(&event, &ctx).unwrap());
    }
    assert!(assert_turn_lineage(&ops, |row| row.name.starts_with("Turn ")) >= 6);
    let rows = reduce(ops);
    assert_eq!(
        rows.values()
            .filter(|r| r.span_type == SpanType::Llm)
            .count(),
        2
    );
    let compacted_llm = rows
        .values()
        .find(|r| {
            r.span_type == SpanType::Llm
                && r.input.as_ref().is_some_and(|input| {
                    input
                        .as_array()
                        .and_then(|messages| messages.first())
                        .and_then(|message| message.get("role"))
                        == Some(&json!("compactionSummary"))
                })
        })
        .unwrap();
    assert_eq!(compacted_llm.input.as_ref().unwrap()[0]["summary"], "short");
    assert_eq!(
        compacted_llm.input.as_ref().unwrap()[1]["content"],
        "continue"
    );
    let first_llm = rows
        .values()
        .find(|r| {
            r.span_type == SpanType::Llm
                && r.input
                    .as_ref()
                    .is_some_and(|input| input[0]["content"] == "inspect")
        })
        .unwrap();
    // Cache reads and writes are part of the prompt; the 1h write and the
    // reasoning tokens are subsets that Pi has already counted.
    assert_eq!(
        first_llm.metrics.as_ref().unwrap(),
        &json!({
            "prompt_tokens": 12,
            "completion_tokens": 2,
            "completion_reasoning_tokens": 1,
            "tokens": 14,
            "prompt_cached_tokens": 3,
            "prompt_cache_creation_tokens": 4,
            "prompt_cache_creation_5m_tokens": 3,
            "prompt_cache_creation_1h_tokens": 1,
            "time_to_first_token": 0.001,
            "estimated_cost": 0.3,
        })
    );
    // Only allowlisted request configuration and the available tools reach
    // metadata, never the provider payload's instructions or messages.
    assert_eq!(
        metadata_without(first_llm, &[TURN_SPAN_ID_KEY]),
        json!({
            "model": "gpt-5",
            "provider": "openai",
            "temperature": 0.2,
            "max_tokens": 4096,
            "tools": [
                {"type": "function", "function": {
                    "name": "read",
                    "description": "Read a file",
                    "parameters": {"type": "object"},
                }},
                {"type": "web_search"},
            ],
            "tool_choice": "auto",
        })
    );
    let continued_llm = rows
        .values()
        .find(|r| r.span_type == SpanType::Llm && r.span_id != first_llm.span_id)
        .unwrap();
    let continued_metrics = continued_llm.metrics.as_ref().unwrap();
    for unreported in [
        "completion_reasoning_tokens",
        "prompt_cache_creation_1h_tokens",
        "time_to_first_token",
        "estimated_cost",
    ] {
        assert!(continued_metrics.get(unreported).is_none(), "{unreported}");
    }
    let turn = rows.values().find(|r| r.name == "Turn 1").unwrap();
    assert_eq!(
        turn.metadata.as_ref().unwrap()["loaded_skills"],
        json!([{"name": "review"}])
    );
    let tool = rows.values().find(|r| r.name == "skill: review").unwrap();
    assert_eq!(
        metadata_without(tool, &[]),
        json!({
            "tool_name": "read",
            "tool_call_id": "call-1",
            "tool_kind": "skill",
            "skill_name": "review",
            "skill_path": "skills/review/SKILL.md",
            "skill_load_trigger": "explicit",
            "tool_approval": "approved",
        })
    );
    let failed_tool = rows.values().find(|r| r.name == "write").unwrap();
    assert_eq!(failed_tool.error.as_deref(), Some("permission denied"));
    assert!(rows.values().any(|r| r.name == "Compaction"));
    let compaction = rows.values().find(|r| r.name == "Compaction").unwrap();
    assert_eq!(
        compaction.input.as_ref().unwrap()["messagesToSummarizeCount"],
        1
    );
    assert_eq!(
        compaction.input.as_ref().unwrap()["turnPrefixMessagesCount"],
        1
    );
    assert_eq!(compaction.input.as_ref().unwrap()["branchEntryCount"], 1);
    assert!(compaction
        .input
        .as_ref()
        .unwrap()
        .get("preparation")
        .is_none());
    assert!(compaction
        .input
        .as_ref()
        .unwrap()
        .get("branchEntries")
        .is_none());
    assert!(rows
        .values()
        .filter(|r| r.span_type == SpanType::Task)
        .all(|r| r.end_ms.is_some()));
}

#[test]
fn pi_additional_metadata_reaches_roots_without_overriding_session_fields() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let mut components = SpanComponents::new(SpanObjectType::ProjectLogs);
    components.span_id = Some("external-parent".parse().unwrap());
    components.root_span_id = Some("external-root".parse().unwrap());
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: Some(
            SessionRoute {
                destination: Some(TraceDestination::ParentSpan { components }),
                additional_metadata: Some(json!({"team": "platform", "source": "custom"})),
                tags: ["ci".into(), "docs".into()].into_iter().collect(),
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
    let mut start_event = event("session_start", 1, json!({"reason":"new"}));
    start_event.payload["trace_settings"] = json!({
        "additional_metadata": {"team": "payload"},
        "parent_span_id": "payload-parent",
        "root_span_id": "payload-root",
    });
    let mut ops = translator.handle(&start_event, &ctx).unwrap();
    ops.extend(
        translator
            .handle(
                &event("session_shutdown", 2, json!({"reason":"quit"})),
                &ctx,
            )
            .unwrap(),
    );
    let inserted_root = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.name == "Pi" => Some(row),
            _ => None,
        })
        .unwrap();
    assert_eq!(inserted_root.metadata.as_ref().unwrap()["team"], "platform");
    assert_eq!(inserted_root.metadata.as_ref().unwrap()["source"], "pi");
    assert!(inserted_root
        .metadata
        .as_ref()
        .unwrap()
        .get("username")
        .is_some());
    let rows = reduce(ops);
    let root = rows.values().next().unwrap();
    assert_eq!(root.parent_span_ids, ["external-parent"]);
    assert_eq!(root.root_span_id, "external-root");
    assert_eq!(root.tags, Some(vec!["ci".into(), "docs".into()]));
}

#[test]
fn pi_adopts_a_legacy_root_and_continues_its_turn_sequence() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "daemon-session");
    let ctx = SessionCtx {
        session_id: "daemon-session".into(),
        config: None,
    };
    let mut start = event("session_start", 1, json!({"reason":"resume"}));
    start.payload["legacy_resume"] = json!({
        "span":"legacy-root",
        "trace":"legacy-trace-root",
        "parent":"upstream-parent",
        "turns":3,
        "tools":7,
    });

    let mut ops = translator.handle(&start, &ctx).unwrap();
    assert!(
        ops.is_empty(),
        "the existing legacy root must not be reinserted"
    );
    ops.extend(
        translator
            .handle(
                &event("before_agent_start", 2, json!({"prompt":"continue"})),
                &ctx,
            )
            .unwrap(),
    );
    ops.extend(
        translator
            .handle(&event("agent_end", 3, json!({"messages":[]})), &ctx)
            .unwrap(),
    );
    ops.extend(
        translator
            .handle(
                &event("session_shutdown", 4, json!({"reason":"quit"})),
                &ctx,
            )
            .unwrap(),
    );

    let turn = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.name == "Turn 4" => Some(row),
            _ => None,
        })
        .expect("first daemon turn continues the legacy sequence");
    assert_eq!(turn.root_span_id, "legacy-trace-root");
    assert_eq!(turn.parent_span_ids, ["legacy-root"]);
    assert!(ops
        .iter()
        .all(|op| !matches!(op, SpanOp::Insert(row) if row.name == "Pi")));

    let root = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == "legacy-root" => Some(row),
            _ => None,
        })
        .expect("shutdown updates the adopted root");
    assert_eq!(root.root_span_id, "legacy-trace-root");
    assert_eq!(root.parent_span_ids, ["upstream-parent"]);
    assert_eq!(root.metadata.as_ref().unwrap()["total_turns"], 4);
    assert_eq!(root.metadata.as_ref().unwrap()["total_tool_calls"], 7);
}

#[test]
fn pi_does_not_reapply_legacy_counters_when_a_migrated_session_reopens() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "daemon-session");
    let ctx = SessionCtx {
        session_id: "daemon-session".into(),
        config: None,
    };
    let mut legacy_start = event("session_start", 1, json!({"reason":"resume"}));
    legacy_start.payload["legacy_resume"] = json!({
        "span":"legacy-root",
        "trace":"legacy-trace-root",
        "turns":3,
        "tools":7,
    });

    translator.handle(&legacy_start, &ctx).unwrap();
    translator
        .handle(
            &event(
                "before_agent_start",
                2,
                json!({"prompt":"first daemon turn"}),
            ),
            &ctx,
        )
        .unwrap();
    translator
        .handle(
            &event("session_shutdown", 3, json!({"reason":"quit"})),
            &ctx,
        )
        .unwrap();

    let mut reopened = event("session_start", 4, json!({"reason":"resume"}));
    reopened.payload["legacy_resume"] = legacy_start.payload["legacy_resume"].clone();
    let mut ops = translator.handle(&reopened, &ctx).unwrap();
    ops.extend(
        translator
            .handle(
                &event(
                    "before_agent_start",
                    5,
                    json!({"prompt":"second daemon turn"}),
                ),
                &ctx,
            )
            .unwrap(),
    );
    ops.extend(
        translator
            .handle(
                &event("session_shutdown", 6, json!({"reason":"quit"})),
                &ctx,
            )
            .unwrap(),
    );

    assert!(ops
        .iter()
        .any(|op| matches!(op, SpanOp::Insert(row) if row.name == "Turn 5")));
    assert!(ops
        .iter()
        .all(|op| !matches!(op, SpanOp::Insert(row) if row.name == "Turn 4")));
    let root = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == "legacy-root" => Some(row),
            _ => None,
        })
        .expect("reopened session updates the adopted root");
    assert_eq!(root.metadata.as_ref().unwrap()["total_turns"], 5);
    assert_eq!(root.metadata.as_ref().unwrap()["total_tool_calls"], 7);
}

#[test]
fn pi_checkpoint_preserves_the_open_session_and_turn() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    translator
        .handle(&event("session_start", 1, json!({"reason":"new"})), &ctx)
        .unwrap();
    translator
        .handle(
            &event("before_agent_start", 2, json!({"prompt":"first"})),
            &ctx,
        )
        .unwrap();

    assert!(translator.checkpoint(&ctx).unwrap().is_empty());
    let ops = translator
        .handle(&event("agent_end", 3, json!({"messages":[]})), &ctx)
        .unwrap();
    assert!(ops.iter().any(
        |op| matches!(op, SpanOp::Merge(row) if row.name.is_empty() && row.end_ms == Some(3))
    ));
    assert!(ops.iter().all(|op| !matches!(
        op,
        SpanOp::Merge(row)
            if row
                .metadata
                .as_ref()
                .is_some_and(|metadata| metadata.get("total_turns").is_some())
    )));
}

#[test]
fn pi_finalization_closes_missing_llm_and_tool_events() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    for envelope in [
        event("before_agent_start", 1, json!({"prompt":"work"})),
        event("context", 2, json!({"messages":[]})),
        event(
            "tool_execution_start",
            3,
            json!({"toolCallId":"call","toolName":"codemode","args":{"code":"..."}}),
        ),
        event(
            "tool_execution_start",
            4,
            json!({"toolCallId":"call/1","toolName":"read","args":{"path":"x"},"parentToolCallId":"call"}),
        ),
    ] {
        translator.handle(&envelope, &ctx).unwrap();
    }
    let ops = translator.finalize(&ctx).unwrap();
    assert!(ops.iter().any(|op| matches!(
        op,
        SpanOp::Insert(row) if row.span_type == SpanType::Llm && row.error.is_some()
    )));
    let tool = |name: &str| {
        ops.iter()
            .find_map(|op| match op {
                SpanOp::Insert(row) if row.span_type == SpanType::Tool && row.name == name => {
                    Some(row)
                }
                _ => None,
            })
            .unwrap_or_else(|| panic!("no closed {name} span"))
    };
    let (codemode, read) = (tool("codemode"), tool("read"));
    assert!(codemode.error.is_some() && read.error.is_some());
    // An interrupted nested call stays under the tool that made it.
    assert_eq!(read.parent_span_ids, vec![codemode.span_id.clone()]);
}

#[test]
fn pi_ignores_unknown_native_fields_at_typed_event_boundaries() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    let mut ops = Vec::new();
    for envelope in [
        event(
            "before_agent_start",
            1,
            json!({"prompt":"inspect", "futureTurnField":{"version":2}}),
        ),
        event(
            "context",
            2,
            json!({"messages":[{"role":"user","content":"inspect","futureMessageField":true}], "futureContextField":true}),
        ),
        event(
            "message_end",
            3,
            json!({"message":{"role":"assistant","model":"gpt-5","content":[{"type":"text","text":"done","futurePartField":true},{"type":"future_content_part","ignored":true}],"usage":{"input":1,"output":1,"futureUsageField":1},"futureMessageField":true}}),
        ),
        event(
            "tool_execution_start",
            4,
            json!({"toolCallId":"call","toolName":"read","args":{"path":"x","futureArgField":true},"futureToolField":true}),
        ),
        event(
            "tool_execution_end",
            5,
            json!({"toolCallId":"call","toolName":"read","result":"ok","isError":false,"futureToolField":true}),
        ),
    ] {
        ops.extend(translator.handle(&envelope, &ctx).unwrap());
    }
    let rows = reduce(ops);
    assert!(rows.values().any(|row| row.span_type == SpanType::Llm));
    assert!(rows.values().any(|row| row.span_type == SpanType::Tool));
}

#[test]
fn pi_ignores_malformed_typed_events_without_failing_the_session() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    translator
        .handle(
            &event("before_agent_start", 1, json!({"prompt":"inspect"})),
            &ctx,
        )
        .unwrap();

    // A future Pi version could change this identifier's representation. The
    // raw event remains journaled, but a typed reducer must not fail the actor.
    let ops = translator
        .handle(
            &event(
                "tool_execution_start",
                2,
                json!({"toolCallId":42,"toolName":"read","args":{}}),
            ),
            &ctx,
        )
        .unwrap();
    assert!(ops
        .iter()
        .all(|op| !matches!(op, SpanOp::Insert(row) if row.span_type == SpanType::Tool)));

    assert!(translator
        .handle(&event("agent_end", 3, json!({})), &ctx)
        .unwrap()
        .iter()
        .any(|op| matches!(op, SpanOp::Merge(row) if row.end_ms == Some(3))));
}

#[test]
fn pi_tool_errors_keep_the_native_failure_cause() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    // Pi reports every thrown tool error as `{content:[{type:"text",text}],details:{}}`,
    // and bash appends its terminal status after the captured command output.
    let failures = [
        (
            "bash",
            "(no output)\n\nCommand exited with code 1",
            "Command exited with code 1",
        ),
        (
            "bash",
            "Compiling...\nstill running\n\nCommand timed out after 20 seconds",
            "Command timed out after 20 seconds",
        ),
        (
            "bash",
            "partial\n\nCommand aborted",
            "Command aborted",
        ),
        (
            "edit",
            "Found 2 occurrences of the text in src/lib.rs. Each oldText must be unique. Please provide more context to make it unique.",
            "Found 2 occurrences of the text in src/lib.rs. Each oldText must be unique. Please provide more context to make it unique.",
        ),
        (
            "read",
            "ENOENT: no such file or directory, access '/repo/skills/review/SKILL.md'",
            "ENOENT: no such file or directory, access '/repo/skills/review/SKILL.md'",
        ),
    ];
    let mut ops = translator
        .handle(
            &event("before_agent_start", 1, json!({"prompt":"go"})),
            &ctx,
        )
        .unwrap();
    for (index, (tool, text, _)) in failures.iter().enumerate() {
        let call = format!("call-{index}");
        let ts = 10 + index as i64 * 2;
        let args = if *tool == "read" {
            json!({"path":"/repo/skills/review/SKILL.md"})
        } else {
            json!({})
        };
        ops.extend(
            translator
                .handle(
                    &event(
                        "tool_execution_start",
                        ts,
                        json!({"toolCallId":call,"toolName":tool,"args":args}),
                    ),
                    &ctx,
                )
                .unwrap(),
        );
        ops.extend(
            translator
                .handle(
                    &event(
                        "tool_execution_end",
                        ts + 1,
                        json!({
                            "toolCallId":call,
                            "toolName":tool,
                            "result":{"content":[{"type":"text","text":text}],"details":{}},
                            "isError":true
                        }),
                    ),
                    &ctx,
                )
                .unwrap(),
        );
    }
    let rows = reduce(ops);
    for (index, (tool, text, expected)) in failures.iter().enumerate() {
        let row = rows
            .values()
            .find(|row| {
                row.span_type == SpanType::Tool
                    && row.metadata.as_ref().unwrap()["tool_call_id"]
                        == json!(format!("call-{index}"))
            })
            .unwrap();
        assert_eq!(row.name, *tool);
        for key in [
            "tool_kind",
            "skill_name",
            "skill_path",
            "skill_load_trigger",
        ] {
            assert!(row.metadata.as_ref().unwrap().get(key).is_none(), "{key}");
        }
        assert_eq!(row.error.as_deref(), Some(*expected), "{tool}: {text}");
        assert_eq!(
            row.output.as_ref().unwrap()["content"][0]["text"],
            json!(text)
        );
    }
}

#[test]
fn pi_nests_tool_calls_made_by_other_tools() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    let mut ops = Vec::new();
    // Pi 1.0 codemode runs `tools.<name>()` through `ctx.executeTool()`. Each
    // nested call is `<calling id>/<n>` and names its caller in
    // `parentToolCallId`.
    for envelope in [
        event("before_agent_start", 1, json!({"prompt":"work"})),
        event(
            "tool_execution_start",
            2,
            json!({"toolCallId":"cm","toolName":"codemode","args":{"code":"..."}}),
        ),
        event(
            "tool_execution_start",
            3,
            json!({"toolCallId":"cm/1","toolName":"bash","args":{"command":"ls"},"parentToolCallId":"cm"}),
        ),
        event(
            "tool_execution_end",
            4,
            json!({"toolCallId":"cm/1","toolName":"bash","result":"ok","isError":false,"parentToolCallId":"cm"}),
        ),
        event(
            "tool_execution_end",
            5,
            json!({"toolCallId":"cm","toolName":"codemode","result":"done","isError":false}),
        ),
    ] {
        ops.extend(translator.handle(&envelope, &ctx).unwrap());
    }
    let rows = reduce(ops);
    let tool = |call: &str| {
        rows.values()
            .find(|row| {
                row.span_type == SpanType::Tool
                    && row.metadata.as_ref().unwrap()["tool_call_id"] == call
            })
            .unwrap_or_else(|| panic!("no tool span for {call}"))
    };
    let turn = rows.values().find(|row| row.name == "Turn 1").unwrap();
    let codemode = tool("cm");
    assert_eq!(codemode.parent_span_ids, vec![turn.span_id.clone()]);
    assert!(codemode
        .metadata
        .as_ref()
        .unwrap()
        .get("parent_tool_call_id")
        .is_none());

    let bash = tool("cm/1");
    assert_eq!(bash.parent_span_ids, vec![codemode.span_id.clone()]);
    assert_eq!(bash.metadata.as_ref().unwrap()["parent_tool_call_id"], "cm");
    assert_eq!(bash.output, Some(json!("ok")));
}

#[test]
fn pi_llm_spans_record_the_physical_dispatch_of_a_virtual_model() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    let context = |ts, model: serde_json::Value| {
        let mut envelope = event("context", ts, json!({"messages":[]}));
        envelope.payload["model"] = model;
        envelope
    };
    let mut ops = Vec::new();
    for envelope in [
        event("thinking_level_select", 1, json!({"level":"low"})),
        event("before_agent_start", 2, json!({"prompt":"route"})),
        // A virtual selection is routed to a physical model and level.
        context(3, json!({"provider":"router","id":"auto"})),
        event(
            "message_end",
            4,
            json!({"message":{"role":"assistant","provider":"anthropic","model":"claude-sonnet-5-5","thinkingLevel":"high","providerThinkingLevel":"max","content":[],"usage":{}}}),
        ),
        // A physical selection answered by itself is not repeated.
        context(5, json!({"provider":"anthropic","id":"claude-sonnet-5-5"})),
        event(
            "message_end",
            6,
            json!({"message":{"role":"assistant","provider":"anthropic","model":"claude-sonnet-5-5","content":[],"usage":{}}}),
        ),
    ] {
        ops.extend(translator.handle(&envelope, &ctx).unwrap());
    }
    let rows = reduce(ops);
    let llm = |start: i64| {
        rows.values()
            .find(|row| row.span_type == SpanType::Llm && row.start_ms == Some(start))
            .unwrap()
            .metadata
            .clone()
            .unwrap()
    };
    let routed = llm(3);
    assert_eq!(routed["model"], "claude-sonnet-5-5");
    assert_eq!(routed["selected_model"], "router/auto");
    assert_eq!(routed["thinking_level"], "high");
    assert_eq!(routed["provider_thinking_level"], "max");

    let direct = llm(5);
    assert!(direct.get("selected_model").is_none());
    assert!(direct.get("provider_thinking_level").is_none());
    // Pi releases before 1.0 do not record a dispatched level.
    assert_eq!(direct["thinking_level"], "low");
}

#[test]
fn pi_llm_metadata_selects_request_configuration_across_provider_payloads() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    let schema = json!({"type":"object","properties":{"path":{"type":"string"}}});
    let payloads = [
        json!({
            "model":"claude","system":"secret","max_tokens":1024,"stop_sequences":["END"],
            "tools":[
                {"name":"read","description":"Read","input_schema":schema,"strict":true,"cache_control":{"type":"ephemeral"}},
                {"type":"web_search_20250305","name":"web_search","max_uses":3}
            ],
            "tool_choice":{"type":"any","disable_parallel_tool_use":true}
        }),
        json!({"model":"gemini","contents":[],"config":{
            "temperature":0.5,"maxOutputTokens":2048,"systemInstruction":"secret",
            "tools":[{"functionDeclarations":[{"name":"read","description":"Read","parametersJsonSchema":schema}]}],
            "toolConfig":{"functionCallingConfig":{"mode":"ANY","allowedFunctionNames":["read"]}}
        }}),
        json!({"modelId":"nova","inferenceConfig":{"maxTokens":512,"topP":0.9},"system":[{"text":"secret"}],
            "toolConfig":{
                "tools":[{"toolSpec":{"name":"read","description":"Read","inputSchema":{"json":schema}}},{"cachePoint":{"type":"default"}}],
                "toolChoice":{"auto":{}}
            }
        }),
        json!({"model":"mistral-large","messages":[],
            "tools":[{"type":"function","function":{"name":"read","description":"Read","parameters":schema,"strict":false}}],
            "tool_choice":"none","parallel_tool_calls":false
        }),
        // Pi's own API sends its canonical context and options.
        json!({"model":"pi","context":{"systemPrompt":"secret","messages":[],"tools":[{"name":"read","description":"Read","parameters":schema}]},
            "options":{"temperature":1.0,"toolChoice":"auto"}
        }),
        json!({"model":"plain","messages":[]}),
    ];
    let mut ops = translator
        .handle(
            &event("before_agent_start", 1, json!({"prompt":"go"})),
            &ctx,
        )
        .unwrap();
    for (index, payload) in payloads.iter().enumerate() {
        let ts = 10 * (index as i64 + 1);
        for envelope in [
            event("context", ts, json!({"messages":[]})),
            event("before_provider_request", ts, json!({"payload":payload})),
            event(
                "message_end",
                ts + 1,
                json!({"message":{"role":"assistant","provider":"p","model":"m","content":[],"usage":{}}}),
            ),
        ] {
            ops.extend(translator.handle(&envelope, &ctx).unwrap());
        }
    }
    let rows = reduce(ops);
    let config = |start: i64| {
        let row = rows
            .values()
            .find(|row| row.span_type == SpanType::Llm && row.start_ms == Some(start))
            .unwrap();
        metadata_without(row, &["model", "provider", TURN_SPAN_ID_KEY])
    };
    let read = |strict: Option<bool>| {
        let mut function = json!({"name":"read","description":"Read","parameters":schema});
        if let Some(strict) = strict {
            function["strict"] = json!(strict);
        }
        json!({"type":"function","function":function})
    };
    let read_only = json!({"type":"function","function":{"name":"read"}});
    assert_eq!(
        config(10),
        json!({
            "max_tokens":1024,"stop":["END"],
            "tools":[read(Some(true)),{"type":"web_search_20250305","name":"web_search","max_uses":3}],
            "tool_choice":"required","parallel_tool_calls":false
        })
    );
    assert_eq!(
        config(20),
        json!({"temperature":0.5,"max_tokens":2048,"tools":[read(None)],"tool_choice":read_only})
    );
    assert_eq!(
        config(30),
        json!({"max_tokens":512,"top_p":0.9,"tools":[read(None)],"tool_choice":"auto"})
    );
    assert_eq!(
        config(40),
        json!({"tools":[read(Some(false))],"tool_choice":"none","parallel_tool_calls":false})
    );
    assert_eq!(
        config(50),
        json!({"temperature":1.0,"tools":[read(None)],"tool_choice":"auto"})
    );
    // A request without tools omits metadata.tools rather than emitting [].
    assert_eq!(config(60), json!({}));
}

#[test]
fn pi_turn_and_root_carry_last_assistant_output() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    let events = vec![
        event("session_start", 1, json!({"reason":"new"})),
        event("before_agent_start", 2, json!({"prompt":"do it"})),
        event(
            "context",
            3,
            json!({"messages":[{"role":"user","content":"do it"}]}),
        ),
        event(
            "message_end",
            4,
            json!({"message":{"role":"assistant","provider":"openai","model":"gpt-5","content":[{"type":"text","text":"all done"}],"usage":{"input":3,"output":1,"totalTokens":4}}}),
        ),
        event("agent_end", 5, json!({"messages":[]})),
        event("before_agent_start", 6, json!({"prompt":"again"})),
        event(
            "context",
            7,
            json!({"messages":[{"role":"user","content":"again"}]}),
        ),
        event(
            "message_end",
            8,
            json!({"message":{"role":"assistant","provider":"openai","model":"gpt-5","content":[{"type":"text","text":"done again"}],"usage":{"input":3,"output":1,"totalTokens":4}}}),
        ),
        event("agent_end", 9, json!({"messages":[]})),
        event("session_shutdown", 10, json!({"reason":"quit"})),
    ];
    let mut ops = Vec::new();
    for event in events {
        ops.extend(translator.handle(&event, &ctx).unwrap());
    }
    let rows = reduce(ops);
    let turn_one = rows.values().find(|r| r.name == "Turn 1").unwrap();
    assert_eq!(
        turn_one.output,
        Some(json!({"role":"assistant","content":"all done"})),
        "a completed turn carries its last assistant message"
    );
    let turn_two = rows.values().find(|r| r.name == "Turn 2").unwrap();
    assert_eq!(
        turn_two.output,
        Some(json!({"role":"assistant","content":"done again"}))
    );
    let root = rows.values().find(|r| r.name == "Pi").unwrap();
    assert_eq!(
        root.output,
        Some(json!({"role":"assistant","content":"done again"})),
        "the session outcome is the last completed turn's output"
    );
}

#[test]
fn pi_errored_message_is_not_a_turn_or_root_outcome() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let ctx = SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    };
    let events = vec![
        event("session_start", 1, json!({"reason":"new"})),
        event("before_agent_start", 2, json!({"prompt":"do it"})),
        event(
            "context",
            3,
            json!({"messages":[{"role":"user","content":"do it"}]}),
        ),
        event(
            "message_end",
            4,
            json!({"message":{"role":"assistant","provider":"openai","model":"gpt-5","content":[{"type":"text","text":"intermediate tool-call response"}],"usage":{"input":3,"output":1,"totalTokens":4}}}),
        ),
        event(
            "message_end",
            5,
            json!({"message":{"role":"assistant","provider":"openai","model":"gpt-5","content":[{"type":"text","text":""}],"stopReason":"error","errorMessage":"provider exploded","usage":{"input":3,"output":1,"totalTokens":4}}}),
        ),
        event("agent_end", 6, json!({"messages":[]})),
        event("session_shutdown", 7, json!({"reason":"quit"})),
    ];
    let mut ops = Vec::new();
    for event in events {
        ops.extend(translator.handle(&event, &ctx).unwrap());
    }
    let rows = reduce(ops);
    let turn = rows.values().find(|r| r.name == "Turn 1").unwrap();
    assert_eq!(
        turn.output, None,
        "an errored message is not a completed outcome"
    );
    let root = rows.values().find(|r| r.name == "Pi").unwrap();
    assert_eq!(root.output, None);
}

const INTERRUPTED: &str = "Interrupted before completion";

fn pi_ctx() -> SessionCtx {
    SessionCtx {
        session_id: "pi-session".into(),
        config: None,
    }
}

fn feed(
    translator: &mut Box<dyn bt_daemon::AgentTranslator>,
    events: Vec<Envelope>,
    ops: &mut Vec<SpanOp>,
) {
    let ctx = pi_ctx();
    for envelope in events {
        ops.extend(translator.handle(&envelope, &ctx).unwrap());
    }
}

/// Replays Pi events around one daemon retirement, mirroring
/// `ControlKind::Retire`: save the continuation, export defensive terminal
/// updates, then resume later events from the saved state.
fn replay_with_retirement(
    before: Vec<Envelope>,
    after: Vec<Envelope>,
) -> (HashMap<String, SpanRow>, Vec<SpanOp>) {
    let registry = Registry::default_agents();
    let mut ops = Vec::new();
    let mut translator = registry.create("pi", "pi-session");
    feed(&mut translator, before, &mut ops);
    translator.prepare_retirement();
    let state = translator.save_state().unwrap();
    ops.extend(translator.finalize(&pi_ctx()).unwrap());
    let mut translator = registry.create("pi", "pi-session");
    translator.restore_state(&state).unwrap();
    let resumed = ops.len();
    feed(&mut translator, after, &mut ops);
    let after_ops = ops[resumed..].to_vec();
    (reduce(ops), after_ops)
}

/// Opens one turn with a model request still in flight.
fn open_turn() -> Vec<Envelope> {
    vec![
        event("session_start", 1, json!({"reason":"new"})),
        event("before_agent_start", 2, json!({"prompt":"long task"})),
        event(
            "context",
            3,
            json!({"messages":[{"role":"user","content":"long task"}]}),
        ),
    ]
}

fn assistant_message(ts_ms: i64, text: &str) -> Envelope {
    event(
        "message_end",
        ts_ms,
        json!({"message":{"role":"assistant","provider":"openai","model":"gpt-5","content":[{"type":"text","text":text}],"usage":{"input":3,"output":1,"totalTokens":4}}}),
    )
}

fn turn_named<'a>(rows: &'a HashMap<String, SpanRow>, name: &str) -> &'a SpanRow {
    rows.values()
        .find(|row| row.name == name)
        .unwrap_or_else(|| panic!("no {name} span"))
}

#[test]
fn pi_completion_after_retirement_clears_the_defensive_turn_error() {
    let (rows, after) = replay_with_retirement(
        open_turn(),
        vec![
            assistant_message(40, "done"),
            event("agent_end", 41, json!({"messages":[]})),
        ],
    );
    let turn = turn_named(&rows, "Turn 1");
    assert_eq!(turn.error, None, "{turn:?}");
    assert_eq!(turn.end_ms, Some(41));
    let llm = rows
        .values()
        .find(|row| row.span_type == SpanType::Llm)
        .unwrap();
    // The finalize-time LLM insert is replaced by the native one under the
    // same deterministic id.
    assert_eq!(llm.error, None, "{llm:?}");
    assert!(after.iter().any(|op| matches!(
        op,
        SpanOp::Merge(row) if row.span_id == turn.span_id && row.clear_error
    )));
}

#[test]
fn pi_retired_turn_keeps_its_error_without_a_native_completion() {
    for (case, after) in [
        ("no completion", vec![]),
        (
            "shutdown",
            vec![event("session_shutdown", 40, json!({"reason":"quit"}))],
        ),
        (
            "superseding prompt",
            vec![event("before_agent_start", 40, json!({"prompt":"next"}))],
        ),
    ] {
        let (rows, after) = replay_with_retirement(open_turn(), after);
        let turn = turn_named(&rows, "Turn 1");
        assert_eq!(turn.error.as_deref(), Some(INTERRUPTED), "{case}: {turn:?}");
        assert!(
            after.iter().all(|op| !op.row().clear_error),
            "{case}: {after:?}"
        );
    }
}

#[test]
fn pi_failure_after_retirement_keeps_its_own_error() {
    let (rows, _) = replay_with_retirement(
        open_turn(),
        vec![
            event(
                "message_end",
                40,
                json!({"message":{"role":"assistant","provider":"openai","model":"gpt-5","content":[{"type":"text","text":""}],"stopReason":"error","errorMessage":"provider exploded","usage":{"input":3,"output":1,"totalTokens":4}}}),
            ),
            event("agent_end", 41, json!({"messages":[]})),
        ],
    );
    let llm = rows
        .values()
        .find(|row| row.span_type == SpanType::Llm)
        .unwrap();
    assert_eq!(llm.error.as_deref(), Some("provider exploded"));
    // Pi records failures on the LLM span; the turn's interruption is gone.
    assert_eq!(turn_named(&rows, "Turn 1").error, None);
}

#[test]
fn pi_completions_without_a_retired_turn_never_clear_errors() {
    let mut events = open_turn();
    events.extend([
        assistant_message(4, "done"),
        event("agent_end", 5, json!({"messages":[]})),
    ]);
    let mut ops = Vec::new();
    let mut translator = Registry::default_agents().create("pi", "pi-session");
    feed(&mut translator, events, &mut ops);
    assert!(ops.iter().all(|op| !op.row().clear_error), "{ops:?}");

    // Only the turn open at retirement is cleared, not later turns.
    let (_, after) = replay_with_retirement(
        open_turn(),
        vec![
            event("agent_end", 40, json!({"messages":[]})),
            event("before_agent_start", 50, json!({"prompt":"next"})),
            event("agent_end", 60, json!({"messages":[]})),
        ],
    );
    let cleared: Vec<_> = after.iter().filter(|op| op.row().clear_error).collect();
    assert_eq!(cleared.len(), 1, "{after:?}");
    assert_eq!(cleared[0].row().end_ms, Some(40));
}

#[test]
fn pi_restores_state_saved_before_retirement_tracking() {
    fn strip(value: &mut serde_json::Value) -> bool {
        match value {
            serde_json::Value::Object(map) => {
                let mut found = map.remove("turn_retired").is_some();
                for value in map.values_mut() {
                    found |= strip(value);
                }
                found
            }
            serde_json::Value::Array(items) => {
                let mut found = false;
                for value in items {
                    found |= strip(value);
                }
                found
            }
            serde_json::Value::String(text) => {
                // Wrapping translators may embed inner state as JSON text.
                let Ok(mut inner) = serde_json::from_str::<serde_json::Value>(text) else {
                    return false;
                };
                let found = strip(&mut inner);
                if found {
                    *text = inner.to_string();
                }
                found
            }
            _ => false,
        }
    }
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let mut ops = Vec::new();
    feed(&mut translator, open_turn(), &mut ops);
    let mut state: serde_json::Value =
        serde_json::from_str(translator.save_state().unwrap().get()).unwrap();
    assert!(strip(&mut state), "state no longer records turn_retired");
    let state = serde_json::value::to_raw_value(&state).unwrap();
    let mut translator = registry.create("pi", "pi-session");
    translator.restore_state(&state).unwrap();
    let ops = translator
        .handle(&event("agent_end", 40, json!({"messages":[]})), &pi_ctx())
        .unwrap();
    assert!(ops.iter().all(|op| !op.row().clear_error));
    assert!(ops.iter().any(|op| op.row().end_ms == Some(40)));
}

fn root_renames(ops: &[SpanOp]) -> Vec<String> {
    let root = ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.parent_span_ids.is_empty() => Some(row.span_id.clone()),
            _ => None,
        })
        .expect("root insert");
    ops.iter()
        .filter_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == root && !row.name.is_empty() => {
                Some(row.name.clone())
            }
            _ => None,
        })
        .collect()
}

fn renamed(ts_ms: i64, name: Option<&str>) -> Envelope {
    event(
        "session_info_changed",
        ts_ms,
        json!({"type":"session_info_changed","name":name}),
    )
}

#[test]
fn pi_renames_the_root_with_the_last_session_name() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let mut ops = Vec::new();
    feed(
        &mut translator,
        vec![
            event("session_start", 1, json!({"reason":"new"})),
            renamed(2, Some("Find and Reduce Memory Use")),
            // A duplicate report emits nothing.
            renamed(3, Some("Find and Reduce Memory Use")),
            renamed(4, Some("Profile the allocator")),
        ],
        &mut ops,
    );
    assert_eq!(
        root_renames(&ops),
        ["Find and Reduce Memory Use", "Profile the allocator"]
    );
    let rows = reduce(ops.clone());
    let root = rows.values().find(|row| row.parent_span_ids.is_empty());
    assert_eq!(root.unwrap().name, "Profile the allocator");
    // A rename leaves the root's other fields to their own updates.
    let rename = ops
        .iter()
        .find(|op| matches!(op, SpanOp::Merge(row) if row.name == "Profile the allocator"))
        .unwrap()
        .row();
    assert!(rename.input.is_none() && rename.metadata.is_none() && rename.end_ms.is_none());
}

#[test]
fn pi_restores_the_default_root_name_when_the_session_name_is_cleared() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let mut ops = Vec::new();
    feed(
        &mut translator,
        vec![
            event("session_start", 1, json!({"reason":"new"})),
            // Clearing an unnamed session is not a change.
            renamed(2, None),
            renamed(3, Some("Named")),
            renamed(4, None),
            renamed(5, Some("  ")),
        ],
        &mut ops,
    );
    assert_eq!(root_renames(&ops), ["Named", "Pi"]);
}

#[test]
fn pi_names_the_root_from_the_session_name_at_startup() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let mut start = event("session_start", 1, json!({"reason":"resume"}));
    start.payload["session_name"] = json!("Find and Reduce Memory Use");
    let mut ops = Vec::new();
    feed(
        &mut translator,
        vec![start, renamed(2, Some("Find and Reduce Memory Use"))],
        &mut ops,
    );
    assert_eq!(root_renames(&ops), ["Find and Reduce Memory Use"]);
}

#[test]
fn pi_reopened_sessions_keep_their_name_and_honor_a_cleared_startup_name() {
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let mut ops = Vec::new();
    // `None` omits the field, as extensions without session names do.
    let reopen = |ts_ms, name: Option<serde_json::Value>| {
        let mut start = event("session_start", ts_ms, json!({"reason":"resume"}));
        if let Some(name) = name {
            start.payload["session_name"] = name;
        }
        start
    };
    feed(
        &mut translator,
        vec![
            event("session_start", 1, json!({"reason":"new"})),
            renamed(2, Some("Named")),
            event("session_shutdown", 3, json!({"reason":"quit"})),
        ],
        &mut ops,
    );
    let state = translator.save_state().unwrap();
    let mut translator = registry.create("pi", "pi-session");
    translator.restore_state(&state).unwrap();
    // An extension without session names reports none; the root keeps its
    // name, including in the reopened root insert.
    let reopened = translator.handle(&reopen(10, None), &pi_ctx()).unwrap();
    assert!(reopened
        .iter()
        .any(|op| matches!(op, SpanOp::Insert(row) if row.parent_span_ids.is_empty() && row.name == "Named")));
    assert!(reopened
        .iter()
        .all(|op| !matches!(op, SpanOp::Merge(row) if !row.name.is_empty())));
    let unchanged = translator
        .handle(&reopen(20, Some(json!("Named"))), &pi_ctx())
        .unwrap();
    assert!(unchanged.iter().all(|op| op.row().name.is_empty()));
    let cleared = translator
        .handle(&reopen(30, Some(json!(null))), &pi_ctx())
        .unwrap();
    assert!(cleared
        .iter()
        .any(|op| matches!(op, SpanOp::Merge(row) if row.name == "Pi")));
}

#[test]
fn pi_default_root_name_includes_the_native_session_id() {
    let native = "01a25705-081e-776c-a5d6-681f7860b0d4";
    let with_id = |mut envelope: Envelope| {
        envelope.payload["native_session_id"] = json!(native);
        envelope
    };
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "pi-session");
    let mut ops = Vec::new();
    feed(
        &mut translator,
        vec![
            with_id(event("session_start", 1, json!({"reason":"new"}))),
            with_id(renamed(2, Some("Named"))),
            with_id(renamed(3, None)),
        ],
        &mut ops,
    );
    let default = format!("Pi: {native}");
    assert!(ops
        .iter()
        .any(|op| matches!(op, SpanOp::Insert(row) if row.parent_span_ids.is_empty() && row.name == default)));
    // Clearing the name restores the same distinguishable default.
    assert_eq!(root_renames(&ops), ["Named", default.as_str()]);

    // The id survives retirement, so a later clear still restores it.
    let state = translator.save_state().unwrap();
    let mut translator = registry.create("pi", "pi-session");
    translator.restore_state(&state).unwrap();
    let mut later = Vec::new();
    feed(
        &mut translator,
        vec![renamed(4, Some("Again")), renamed(5, None)],
        &mut later,
    );
    let names: Vec<_> = later
        .iter()
        .filter_map(|op| match op {
            SpanOp::Merge(row) if !row.name.is_empty() => Some(row.name.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(names, ["Again", default.as_str()]);
}

#[test]
fn pi_adopted_legacy_root_restores_the_session_id_default_when_cleared() {
    let native = "01a25705-081e-776c-a5d6-681f7860b0d4";
    let registry = Registry::default_agents();
    let mut translator = registry.create("pi", "daemon-session");
    let mut start = event("session_start", 1, json!({"reason":"resume"}));
    start.payload["native_session_id"] = json!(native);
    start.payload["legacy_resume"] = json!({
        "span":"legacy-root",
        "trace":"legacy-trace-root",
        "turns":3,
        "tools":7,
    });
    let mut ops = Vec::new();
    feed(
        &mut translator,
        vec![start, renamed(2, Some("Named")), renamed(3, None)],
        &mut ops,
    );
    let names: Vec<_> = ops
        .iter()
        .filter_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == "legacy-root" && !row.name.is_empty() => {
                Some(row.name.clone())
            }
            _ => None,
        })
        .collect();
    assert_eq!(names, ["Named".to_string(), format!("Pi: {native}")]);
}
