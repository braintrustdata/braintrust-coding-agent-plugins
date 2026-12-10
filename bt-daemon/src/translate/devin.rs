pub(crate) mod atif;
mod atif_spans;
mod hook_event;
mod managed_tools;
pub(crate) mod overflow;
pub(crate) mod telemetry;
mod telemetry_spans;

use self::hook_event::{HookEvent, HookKind, ToolCall, ToolResponse};
use super::decode::decode;
use super::git::GitMetadataCache;
use super::recent::{RecentMap, RecentSet};
use super::{AgentTranslator, SessionCtx, SpanOp, SpanRow, SpanType, TranslatorFactory};
use crate::{agents::Devin, ids, wire::Envelope};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

impl TranslatorFactory for Devin {
    fn create(&self, session_namespace: &str) -> Box<dyn AgentTranslator> {
        Box::new(DevinTranslator {
            namespace: session_namespace.to_owned(),
            root: ids::span_id(session_namespace, "root"),
            root_emitted: false,
            root_end_ms: None,
            turns: RecentMap::default(),
            turn_count: 0,
            started_spans: RecentSet::default(),
            finished_tools: RecentSet::default(),
            observed_prompts: RecentMap::default(),
            tool_turns: RecentMap::default(),
            observed_turns: RecentMap::default(),
            managed_captures: RecentSet::default(),
            managed_tools: BTreeMap::new(),
            retiring: false,
            open: BTreeMap::new(),
            incomplete: RecentSet::default(),
            last_ts_ms: None,
        })
    }
}

#[derive(Serialize, Deserialize)]
struct DevinTranslator {
    namespace: String,
    root: String,
    root_emitted: bool,
    #[serde(default)]
    root_end_ms: Option<i64>,
    turns: RecentMap<String, bool>,
    #[serde(default)]
    turn_count: u64,
    started_spans: RecentSet<String>,
    finished_tools: RecentSet<String>,
    #[serde(default)]
    observed_prompts: RecentMap<String, Option<String>>,
    #[serde(default)]
    tool_turns: RecentMap<String, String>,
    #[serde(default)]
    observed_turns: RecentMap<String, telemetry_spans::HookTurn>,
    #[serde(default)]
    managed_captures: RecentSet<String>,
    #[serde(default)]
    managed_tools: BTreeMap<String, managed_tools::ManagedTools>,
    #[serde(skip)]
    retiring: bool,
    #[serde(default, with = "super::state::rows")]
    open: BTreeMap<String, SpanRow>,
    #[serde(default)]
    incomplete: RecentSet<String>,
    #[serde(default)]
    last_ts_ms: Option<i64>,
}

impl DevinTranslator {
    fn row(&self, span_id: String, name: String) -> SpanRow {
        SpanRow {
            span_id,
            root_span_id: self.root.clone(),
            name,
            ..SpanRow::default()
        }
    }

    fn extend_root(&mut self, end_ms: i64) -> SpanRow {
        self.root_end_ms = Some(end_ms);
        let mut row = self.row(self.root.clone(), "Devin session".into());
        row.end_ms = Some(end_ms);
        row
    }

    fn turn(&self, span_id: String) -> SpanRow {
        SpanRow {
            parent_span_ids: vec![self.root.clone()],
            turn_span_id: Some(span_id.clone()),
            ..self.row(span_id, String::new())
        }
    }

    fn child(&self, span_id: String, name: String, turn: Option<&str>) -> SpanRow {
        SpanRow {
            parent_span_ids: vec![turn.unwrap_or(&self.root).to_owned()],
            turn_span_id: turn.map(str::to_owned),
            ..self.row(span_id, name)
        }
    }

    fn record_tool(
        &mut self,
        tool: ToolCall,
        response: Option<ToolResponse>,
        overflow: Option<overflow::Overflow>,
        turn: Option<&str>,
        ts: i64,
    ) -> Option<SpanOp> {
        let id = tool.tool_use_id.filter(|id| !id.is_empty())?;
        let span_id = ids::span_id(&self.namespace, &format!("tool:{id}"));
        let mut row = self.child(span_id.clone(), tool.tool_name, turn);
        row.span_type = SpanType::Tool;
        row.input = tool.tool_input;
        row.metadata = Some(json!({"tool_call_id": id}));
        if let Some(turn) = turn {
            self.tool_turns.insert(id, turn.to_owned());
        }

        match response {
            None if self.started_spans.insert(span_id.clone()) => {
                row.start_ms = Some(ts);
                Some(if self.finished_tools.contains(&span_id) {
                    SpanOp::Merge(row)
                } else {
                    self.track_open(&row);
                    SpanOp::Insert(row)
                })
            }
            Some(response) if self.finished_tools.insert(span_id.clone()) => {
                row.end_ms = Some(ts);
                let rendered_exit = (row.name == "exec")
                    .then(|| response.output.as_deref().and_then(shell_exit_code))
                    .flatten();
                let exit_code = response.exit_code.or(rendered_exit);
                if let Some(code) = exit_code {
                    add_metadata(&mut row, "exit_code", json!(code));
                    add_metadata(
                        &mut row,
                        "exit_code_source",
                        json!(if response.exit_code.is_some() {
                            "native"
                        } else {
                            "devin_shell_result"
                        }),
                    );
                }
                if response.success == Some(false) || exit_code.is_some_and(|code| code != 0) {
                    row.error = response.error.or_else(|| {
                        Some(exit_code.filter(|code| *code != 0).map_or_else(
                            || "Devin tool failed".into(),
                            |code| format!("Shell command exited with code {code}"),
                        ))
                    });
                    add_metadata(&mut row, "tool_outcome", json!("error"));
                } else if exit_code == Some(0)
                    || (row.name != "exec" && response.success == Some(true))
                {
                    add_metadata(&mut row, "tool_outcome", json!("success"));
                }
                row.output = response.output.map(Value::String);
                if let Some(file) = overflow.and_then(overflow::Overflow::attachment) {
                    row.output = Some(json!({"preview": row.output, "full_output": {
                        "type":"_bt_attachment", "digest":file.digest,
                        "filename":file.filename, "content_type":file.content_type
                    }}));
                    row.attachments.push(file);
                }
                self.record_completion(&mut row);
                Some(if self.started_spans.contains(&span_id) {
                    SpanOp::Merge(row)
                } else {
                    SpanOp::Insert(row)
                })
            }
            _ => None,
        }
    }

    fn track_open(&mut self, row: &SpanRow) {
        self.open.insert(
            row.span_id.clone(),
            SpanRow {
                span_id: row.span_id.clone(),
                root_span_id: row.root_span_id.clone(),
                parent_span_ids: row.parent_span_ids.clone(),
                span_type: row.span_type,
                turn_span_id: row.turn_span_id.clone(),
                ..SpanRow::default()
            },
        );
    }

    fn record_completion(&mut self, row: &mut SpanRow) {
        self.open.remove(&row.span_id);
        if self.incomplete.remove(&row.span_id) {
            add_metadata(row, "incomplete", json!(false));
        }
    }

    fn close_unfinished(&mut self, ts: i64) -> Vec<SpanOp> {
        std::mem::take(&mut self.open)
            .into_values()
            .map(|mut row| {
                self.incomplete.insert(row.span_id.clone());
                row.end_ms = Some(ts);
                row.metadata = Some(json!({"incomplete": true}));
                SpanOp::Merge(row)
            })
            .collect()
    }

    fn permission_request(
        &mut self,
        tool: ToolCall,
        turn: Option<&str>,
        ts: i64,
    ) -> Option<SpanOp> {
        let id = tool.tool_use_id.filter(|id| !id.is_empty())?;
        if let Some(turn) = turn {
            self.tool_turns.insert(id.clone(), turn.to_owned());
        }
        let span_id = ids::span_id(&self.namespace, &format!("permission:{id}"));
        if !self.started_spans.insert(span_id.clone()) {
            return None;
        }
        let mut row = self.child(
            span_id,
            format!("Permission request: {}", tool.tool_name),
            turn,
        );
        row.start_ms = Some(ts);
        row.end_ms = Some(ts);
        row.input = tool.tool_input;
        row.tags = Some(vec!["permission-request".into()]);
        row.metadata = Some(json!({"tool_call_id": id}));
        Some(SpanOp::Insert(row))
    }
}

impl AgentTranslator for DevinTranslator {
    fn handle(&mut self, event: &Envelope, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        if event.event == telemetry::EVENT {
            let capture = decode("devin", &event.event, &event.payload)?;
            return Ok(self.managed_capture(capture, ctx));
        }
        let HookEvent {
            prompt_id,
            cwd,
            kind,
        } = decode("devin", &event.event, &event.payload)?;
        if matches!(kind, HookKind::Unknown) {
            return Ok(Vec::new());
        }

        let mut ops = Vec::new();
        let ts = event.ts_ms;
        self.last_ts_ms = Some(self.last_ts_ms.map_or(ts, |last| last.max(ts)));
        if !self.root_emitted {
            let mut row = self.row(self.root.clone(), "Devin session".into());
            row.start_ms = Some(ts);
            row.metadata = Some(match &cwd {
                Some(cwd) => json!({"session_id": ctx.session_id, "cwd": cwd}),
                None => json!({"session_id": ctx.session_id}),
            });
            ops.push(SpanOp::Insert(row));
            self.root_emitted = true;
        } else if self.root_end_ms.is_some_and(|end| ts > end)
            && !matches!(kind, HookKind::SessionEnd { .. })
        {
            // Keep one root across resumes and extend its observed time range.
            ops.push(SpanOp::Merge(self.extend_root(ts)));
        }

        let turn = prompt_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .map(|id| ids::span_id(&self.namespace, &format!("turn:{id}")));
        if let Some(span_id) = &turn {
            let submitted = self.turns.get(span_id).copied();
            let prompt = match &kind {
                HookKind::UserPromptSubmit { prompt, source } => Some((prompt, source)),
                _ => None,
            };
            if submitted.is_none() || (submitted == Some(false) && prompt.is_some()) {
                self.turns.insert(span_id.clone(), prompt.is_some());
                let mut row = self.turn(span_id.clone());
                if let Some((prompt, source)) = prompt {
                    let key = self.prompt_key(prompt);
                    self.observed_turns.insert(
                        span_id.clone(),
                        telemetry_spans::HookTurn {
                            invocation: event.managed_run_id.clone(),
                            timestamp_ms: ts,
                            prompt_key: key.clone(),
                        },
                    );
                    let turn = match self.observed_prompts.get(&key) {
                        None => Some(span_id.clone()),
                        Some(Some(id)) if id == span_id => Some(span_id.clone()),
                        _ => None,
                    };
                    self.observed_prompts.insert(key, turn);
                    if let Some(source) = source {
                        add_metadata(&mut row, "prompt_source", json!(source));
                    }
                    row.start_ms = Some(ts);
                    row.input = Some(json!([{"role": "user", "content": prompt}]));
                }
                if submitted.is_none() {
                    self.turn_count += 1;
                    row.name = format!("Turn {}", self.turn_count);
                    row.is_turn = true;
                    add_metadata(&mut row, "turn_number", json!(self.turn_count));
                    self.track_open(&row);
                    ops.push(SpanOp::Insert(row));
                } else {
                    ops.push(SpanOp::Merge(row));
                }
            }
        }

        let defer_tool = matches!(
            kind,
            HookKind::PreToolUse(_) | HookKind::PostToolUse { .. } | HookKind::PermissionRequest(_)
        );
        let op = match kind {
            HookKind::PreToolUse(tool) => self.record_tool(tool, None, None, turn.as_deref(), ts),
            HookKind::PostToolUse {
                tool,
                tool_response,
                braintrust_overflow,
            } => self.record_tool(
                tool,
                Some(tool_response),
                braintrust_overflow,
                turn.as_deref(),
                ts,
            ),
            HookKind::PermissionRequest(tool) => self.permission_request(tool, turn.as_deref(), ts),
            HookKind::Stop {
                last_assistant_message,
            } => turn.map(|id| {
                let mut row = self.turn(id);
                row.end_ms = Some(ts);
                row.output = last_assistant_message
                    .map(|content| json!([{"role": "assistant", "content": content}]));
                self.record_completion(&mut row);
                SpanOp::Merge(row)
            }),
            HookKind::PostCompaction { summary } => {
                let id = ids::span_id(&self.namespace, &format!("compaction:{ts}"));
                let mut row = self.child(id, "Context compaction".into(), turn.as_deref());
                row.end_ms = Some(ts);
                row.output = summary.map(Value::String);
                row.tags = Some(vec!["compaction".into()]);
                Some(SpanOp::Insert(row))
            }
            HookKind::SessionEnd {
                reason,
                braintrust_atif,
            } => {
                let end = self.last_ts_ms.unwrap_or(ts);
                let mut row = self.extend_root(end);
                if let Some(export) = braintrust_atif
                    .filter(|export| export.session_id() == Some(ctx.session_id.as_str()))
                {
                    if let Some(version) = export.agent_version() {
                        add_metadata(&mut row, "devin_version", json!(version));
                    }
                    self.enrich_from_atif(&export, &mut ops);
                }
                ops.extend(self.close_unfinished(end));
                if let Some(reason) = reason {
                    add_metadata(&mut row, "termination_reason", json!(reason));
                }
                Some(SpanOp::Merge(row))
            }
            HookKind::SessionStart { source } => source.map(|source| {
                let mut row = self.row(self.root.clone(), String::new());
                add_metadata(&mut row, "session_start_source", json!(source));
                SpanOp::Merge(row)
            }),
            HookKind::UserPromptSubmit { .. } | HookKind::Unknown => None,
        };
        if let Some(op) = op {
            if let Some(invocation) = event
                .managed_run_id
                .as_ref()
                .filter(|id| defer_tool && !self.managed_captures.contains(id))
            {
                self.open.remove(&op.row().span_id);
                self.managed_tools
                    .entry(invocation.to_owned())
                    .or_default()
                    .hold(op);
            } else {
                ops.push(op);
            }
        }
        GitMetadataCache::shared().enrich_rows(cwd.as_deref(), &mut ops);
        Ok(ops)
    }

    fn prepare_retirement(&mut self) {
        self.retiring = true;
    }

    fn finalize(&mut self, _ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        let mut ops = self
            .last_ts_ms
            .map_or_else(Vec::new, |ts| self.close_unfinished(ts));
        if !std::mem::take(&mut self.retiring) {
            for tools in std::mem::take(&mut self.managed_tools).into_values() {
                tools.release(self, &[], &mut ops);
            }
        }
        Ok(ops)
    }
}

fn model_provider<'a>(
    provider: Option<&'a str>,
    model: Option<&str>,
    billed_in_acu: bool,
) -> Option<&'a str> {
    // The spec identifies the billing provider. The SWE family is Cognition's,
    // and its ACU usage identifies Cognition billing even for routed models.
    provider.filter(|name| !name.is_empty()).or_else(|| {
        (billed_in_acu
            || model.is_some_and(|name| {
                let name = name.to_ascii_lowercase();
                name.starts_with("swe-") || name.starts_with("swe ")
            }))
        .then_some("cognition")
    })
}

fn add_metadata(row: &mut SpanRow, key: &str, value: Value) {
    let metadata = row.metadata.get_or_insert_with(|| json!({}));
    metadata[key] = value;
}

fn shell_exit_code(output: &str) -> Option<i64> {
    // Match the terminal trailer of Devin's shell response, never an exit-code
    // string printed by the process in the body of its output.
    let (header, body) = output.split_once('\n')?;
    if !header.starts_with("Output from command in shell ") || !header.ends_with(':') {
        return None;
    }
    let (_, trailer) = body.trim_end().rsplit_once("\n\n")?;
    trailer.strip_prefix("Exit code: ")?.parse().ok()
}

#[cfg(test)]
mod tests;
