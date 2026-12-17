//! Active model-visible context, fork inheritance and compaction preservation.
use super::history_message::HistoryMessage;
use super::llm_call::LlmCall;
use super::parsed_transcript::ParsedTranscript;
use super::transcript_envelope::TranscriptEnvelope;
use super::transcript_tool::TranscriptTool;
use super::{parse_timestamp_ms, string_field};
use crate::translate::{recent::RecentMap, Messages};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;

#[derive(Default, Serialize, Deserialize)]
pub(super) struct MessageHistory {
    messages: Vec<HistoryMessage>,
    #[serde(skip)]
    snapshot: Messages,
    preserved_after_compaction: Vec<String>,
    fork_context_prefix: bool,
    #[serde(default)]
    request_starts: RecentMap<String, i64>,
}
impl MessageHistory {
    fn active(&mut self) -> Messages {
        self.snapshot.append(
            self.messages[self.snapshot.len()..]
                .iter()
                .map(|m| m.value().clone()),
        );
        self.snapshot.clone()
    }

    fn push(&mut self, value: Value, source_uuid: Option<String>) -> usize {
        let index = self.messages.len();
        self.messages.push(HistoryMessage::new(value, source_uuid));
        index
    }

    fn update(&mut self, index: usize, value: Value, source_uuid: Option<String>) {
        let Some(message) = self.messages.get_mut(index) else {
            return;
        };
        message.update(value, source_uuid);
        // A streamed edit to a frozen message starts a new snapshot.
        if index < self.snapshot.len() {
            self.snapshot = Messages::default();
        }
    }

    fn observe_compact_boundary(&mut self, record: &Value) {
        self.preserved_after_compaction = record
            .pointer("/compactMetadata/preservedMessages/uuids")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
    }

    fn begin_compacted(&mut self, summary: Value, source_uuid: Option<String>) {
        self.snapshot = Messages::default();
        let preserved = std::mem::take(&mut self.preserved_after_compaction);
        let kept = self
            .messages
            .drain(..)
            .filter(|message| message.is_preserved_by(&preserved))
            .collect::<Vec<_>>();
        self.messages
            .push(HistoryMessage::new(summary, source_uuid));
        self.messages.extend(kept);
    }
}
impl MessageHistory {
    pub(super) fn parse_records(mut self, records: &[Value]) -> ParsedTranscript {
        let mut calls = Vec::<LlmCall>::new();
        let mut call_indexes = HashMap::<String, usize>::new();
        let mut assistant_history_indexes = HashMap::<String, usize>::new();
        let mut tools = HashMap::<String, TranscriptTool>::new();
        let mut tool_order = Vec::<String>::new();

        for record in records {
            let Ok(envelope) = TranscriptEnvelope::deserialize(record) else {
                continue;
            };
            match envelope.kind.as_deref() {
                Some("api-request") => {
                    if let (Some(id), Some(start_ms)) = (envelope.id, parse_timestamp_ms(record)) {
                        self.request_starts.insert(id, start_ms);
                    }
                }
                Some("assistant") => {
                    let request_id = record
                        .get("message")
                        .and_then(|message| string_field(message, "id"))
                        .or_else(|| string_field(record, "requestId"))
                        .or_else(|| string_field(record, "uuid"))
                        .unwrap_or_default();
                    if request_id.is_empty() {
                        continue;
                    }
                    let index = *call_indexes.entry(request_id.clone()).or_insert_with(|| {
                        let index = calls.len();
                        let observed_ms = parse_timestamp_ms(record);
                        // The request record can be in a preceding segment.
                        // Join its timestamp by the native reference, since a
                        // nearby request may be an unrelated retry or subagent.
                        let start_ms = envelope
                            .request_ref
                            .as_deref()
                            .and_then(|id| self.request_starts.get(id))
                            .copied()
                            .filter(|start| observed_ms.is_none_or(|at| *start <= at))
                            .or(observed_ms);
                        calls.push(LlmCall::new(
                            request_id.clone(),
                            start_ms,
                            if self.fork_context_prefix {
                                Messages::default()
                            } else {
                                self.active()
                            },
                            self.fork_context_prefix,
                        ));
                        index
                    });
                    calls[index].observe(record);
                    let output = calls[index].output_message();
                    let source_uuid = string_field(record, "uuid");
                    let history_index = match assistant_history_indexes.get(&request_id) {
                        Some(history_index) => {
                            self.update(*history_index, output, source_uuid);
                            *history_index
                        }
                        None => {
                            let history_index = self.push(output, source_uuid);
                            assistant_history_indexes.insert(request_id.clone(), history_index);
                            history_index
                        }
                    };
                    if let Some(message) = self.messages.get(history_index) {
                        calls[index].set_history_output(message.value().clone());
                    }
                    // Fork transcripts copy the launching response before their
                    // first user row. It is input context, not child work or usage.
                    if calls[index].inherited {
                        continue;
                    }
                    if let Some(content) =
                        record.pointer("/message/content").and_then(Value::as_array)
                    {
                        for block in content {
                            if block.get("type").and_then(Value::as_str) == Some("tool_use") {
                                let Some(call_id) = string_field(block, "id") else {
                                    continue;
                                };
                                if !tools.contains_key(&call_id) {
                                    tool_order.push(call_id.clone());
                                    tools.insert(
                                        call_id.clone(),
                                        TranscriptTool::from_call(call_id, block, record),
                                    );
                                }
                            }
                        }
                    }
                }
                Some("user") => {
                    self.fork_context_prefix = false;
                    // Claude persists a synthetic user message containing the new
                    // active context immediately after a compact_boundary record.
                    // It is the first model-visible message after the boundary.
                    if envelope.is_compact_summary {
                        let content = record
                            .pointer("/message/content")
                            .cloned()
                            .unwrap_or(Value::Null);
                        self.begin_compacted(
                            json!({
                                "role": "user",
                                "content": if content.is_null() {
                                    json!("[compaction summary unavailable]")
                                } else {
                                    content
                                },
                                "message_type": "compaction_summary"
                            }),
                            string_field(record, "uuid"),
                        );
                        continue;
                    }
                    let content = record
                        .pointer("/message/content")
                        .cloned()
                        .unwrap_or(Value::Null);
                    let mut results = envelope.tool_results().peekable();
                    if results.peek().is_none() {
                        if !content.is_null() {
                            self.push(
                                json!({ "role": "user", "content": content }),
                                string_field(record, "uuid"),
                            );
                        }
                    } else {
                        for result in results {
                            let call_id = result.tool_use_id.as_deref().unwrap_or_default();
                            let output = result.content().cloned().unwrap_or(Value::Null);
                            self.push(
                                json!({
                                    "role": "tool",
                                    "tool_call_id": call_id,
                                    "content": output
                                }),
                                string_field(record, "uuid"),
                            );
                            if let Some(tool) = tools.get_mut(call_id) {
                                tool.observe_result(
                                    output,
                                    result,
                                    &envelope,
                                    parse_timestamp_ms(record),
                                );
                            }
                        }
                    }
                }
                Some("system") if envelope.subtype.as_deref() == Some("compact_boundary") => {
                    self.observe_compact_boundary(record);
                }
                Some("fork-context-ref") => self.fork_context_prefix = true,
                _ => {}
            }
        }
        calls.retain(|call| !call.inherited);
        ParsedTranscript {
            calls,
            tools: tool_order
                .into_iter()
                .filter_map(|id| tools.remove(&id))
                .collect(),
            history: self,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uses_only_the_referenced_request_timestamp_for_response_duration() {
        let history = MessageHistory::default()
            .parse_records(&[
                json!({"type":"api-request","id":"matched","timestamp":"1970-01-01T00:00:01Z"}),
                json!({"type":"api-request","id":"also-observed","timestamp":"1970-01-01T00:00:02Z"}),
                json!({"type":"api-request","id":"after-response","timestamp":"1970-01-01T00:00:05Z"}),
            ])
            .history;
        let parsed = history.parse_records(&[
            json!({"type":"assistant","requestRef":"matched","timestamp":"1970-01-01T00:00:03Z","message":{"id":"first","content":[]}}),
            json!({"type":"assistant","requestRef":"missing","timestamp":"1970-01-01T00:00:04Z","message":{"id":"second","content":[]}}),
            json!({"type":"assistant","requestRef":"after-response","timestamp":"1970-01-01T00:00:04Z","message":{"id":"third","content":[]}}),
        ]);

        let times = parsed
            .calls
            .into_iter()
            .map(|call| {
                let row = call.into_row("span".into(), "root".into(), "turn".into());
                (row.start_ms, row.end_ms, row.finished_without_end)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            times,
            vec![
                (Some(1_000), Some(3_000), false),
                (Some(4_000), None, true),
                (Some(4_000), None, true),
            ]
        );
    }

    #[test]
    fn frozen_inputs_survive_stream_edits_compaction_and_restore() {
        let mut history = MessageHistory::default();
        history.push(json!("user"), Some("keep".into()));
        let first = history.active();
        let index = history.push(json!("partial"), None);
        let second = history.active();
        assert!(second.since(&first).is_some());
        history.update(index, json!("complete"), None);
        assert_eq!(second.materialize(), json!(["user", "partial"]));
        assert_eq!(history.active().materialize(), json!(["user", "complete"]));
        let bytes = serde_json::to_vec(&history).unwrap();
        let mut resumed: MessageHistory = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            resumed.active().materialize(),
            history.active().materialize()
        );
        resumed.preserved_after_compaction.push("keep".into());
        resumed.begin_compacted(json!("summary"), None);
        assert_eq!(resumed.active().materialize(), json!(["summary", "user"]));
    }
}
