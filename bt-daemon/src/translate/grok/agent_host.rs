//! Reduce the unified CLI's native hooks. Its conversation transcript does
//! not contain the legacy Grok stream updates or per-call usage.

use super::{GrokTranslator, NativeMeta, NativeParams, NativeRecord, NativeUpdate, TurnCompletion};
use crate::translate::SpanOp;
use crate::wire::Envelope;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

#[derive(Deserialize, Serialize)]
pub(super) struct PendingPrompt {
    ts_ms: i64,
    fields: Prompt,
}

impl PendingPrompt {
    pub fn decode(event: &Envelope) -> serde_json::Result<Self> {
        Ok(Self {
            ts_ms: event.ts_ms,
            fields: Prompt::deserialize(&event.payload)?,
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Prompt {
    prompt_id: Option<String>,
    prompt: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Tool {
    tool_use_id: Option<String>,
    tool_name: Option<String>,
    // Arguments and results are tool-defined JSON.
    tool_input: Option<Value>,
    tool_result: Option<Value>,
    error: Option<String>,
}

#[derive(Deserialize)]
#[serde(tag = "type")]
enum ToolResult {
    Bash {
        exit_code: Option<i32>,
    },
    #[serde(other)]
    Other,
}

impl Tool {
    fn command_error(&self) -> Option<String> {
        let result = ToolResult::deserialize(self.tool_result.as_ref()?).ok()?;
        match result {
            ToolResult::Bash {
                exit_code: Some(code),
            } if code != 0 => Some(format!("Command exited with status {code}")),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Stop {
    prompt_id: Option<String>,
    reason: Option<String>,
    last_assistant_message: Option<String>,
}

enum Hook {
    Prompt(PendingPrompt),
    ToolStart(Tool),
    ToolEnd { tool: Tool, failed: bool },
    Stop(Stop),
    Other,
}

impl Hook {
    fn decode(event: &Envelope) -> serde_json::Result<Self> {
        Ok(match event.event.as_str() {
            "UserPromptSubmit" | "user_prompt_submit" => {
                Self::Prompt(PendingPrompt::decode(event)?)
            }
            "PreToolUse" | "pre_tool_use" => Self::ToolStart(Tool::deserialize(&event.payload)?),
            "PostToolUse" | "post_tool_use" | "PostToolUseFailure" | "post_tool_use_failure" => {
                Self::ToolEnd {
                    tool: Tool::deserialize(&event.payload)?,
                    failed: matches!(
                        event.event.as_str(),
                        "PostToolUseFailure" | "post_tool_use_failure"
                    ),
                }
            }
            "Stop" | "stop" => Self::Stop(Stop::deserialize(&event.payload)?),
            _ => Self::Other,
        })
    }
}

impl GrokTranslator {
    pub(super) fn process_agent_host_hook(
        &mut self,
        event: &Envelope,
    ) -> serde_json::Result<Vec<SpanOp>> {
        let hook = Hook::decode(event)?;
        let mut ops = Vec::new();
        if let Some(prompt) = self.pending_prompt.take() {
            self.start_agent_host_turn(event, prompt, &mut ops);
        }
        match hook {
            Hook::Prompt(prompt) => {
                self.start_agent_host_turn(event, prompt, &mut ops);
            }
            Hook::ToolStart(tool) => {
                self.apply_agent_host_update(
                    event,
                    event.ts_ms,
                    NativeUpdate {
                        session_update: Some("tool_call".into()),
                        tool_call_id: tool.tool_use_id,
                        title: tool.tool_name,
                        raw_input: tool.tool_input,
                        ..Default::default()
                    },
                    &mut ops,
                );
            }
            Hook::ToolEnd { tool, failed } => {
                let command_error = tool.command_error();
                let error = tool.error.or(command_error);
                let failed = failed || error.is_some();
                self.apply_agent_host_update(
                    event,
                    event.ts_ms,
                    NativeUpdate {
                        session_update: Some("tool_call_update".into()),
                        tool_call_id: tool.tool_use_id,
                        title: tool.tool_name,
                        raw_input: tool.tool_input,
                        raw_output: tool.tool_result,
                        content: error.map(Value::String),
                        status: Some(if failed { "failed" } else { "completed" }.into()),
                        ..Default::default()
                    },
                    &mut ops,
                );
            }
            Hook::Stop(stop) => {
                if let Some(turn) = self.current_turn.as_mut().filter(|turn| {
                    stop.reason.as_deref() == Some("end_turn")
                        && turn
                            .prompt_id
                            .as_ref()
                            .zip(stop.prompt_id.as_ref())
                            .is_none_or(|(active, stopped)| active == stopped)
                }) {
                    if let Some(text) = stop.last_assistant_message {
                        turn.assistant_output
                            .push(json!({"type": "text", "text": text}));
                    }
                    self.last_ts_ms = self.last_ts_ms.max(event.ts_ms);
                    self.close_turn(
                        event.ts_ms,
                        "end_turn",
                        Map::new(),
                        TurnCompletion {
                            metrics: None,
                            error: None,
                            late_merge_key: Some("end_turn".into()),
                        },
                        &mut ops,
                    );
                }
            }
            Hook::Other => {}
        }
        Ok(ops)
    }

    fn start_agent_host_turn(
        &mut self,
        event: &Envelope,
        prompt: PendingPrompt,
        ops: &mut Vec<SpanOp>,
    ) {
        self.apply_agent_host_update(
            event,
            prompt.ts_ms,
            NativeUpdate {
                session_update: Some("user_message_chunk".into()),
                meta: Some(NativeMeta {
                    prompt_id: prompt.fields.prompt_id,
                    ..Default::default()
                }),
                content: prompt.fields.prompt.map(Value::String),
                ..Default::default()
            },
            ops,
        );
    }

    fn apply_agent_host_update(
        &mut self,
        event: &Envelope,
        ts_ms: i64,
        update: NativeUpdate,
        ops: &mut Vec<SpanOp>,
    ) {
        let record = NativeRecord {
            params: Some(NativeParams {
                update: Some(update),
                ..Default::default()
            }),
            ..Default::default()
        };
        // This path uses no streamed chunks with byte-offset identities.
        self.process_update(&record, 0, event, ts_ms, ops);
    }
}
