use super::{
    add_metadata,
    atif::{Atif, Source},
    telemetry::{Capture, Kind, Record},
    DevinTranslator, SessionCtx, SpanOp, SpanRow, SpanType,
};
use crate::ids;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize, Serialize)]
pub(super) struct HookTurn {
    pub invocation: Option<String>,
    pub prompt_key: String,
    pub timestamp_ms: i64,
}

impl DevinTranslator {
    pub(super) fn managed_capture(
        &mut self,
        mut capture: Capture,
        ctx: &SessionCtx,
    ) -> Vec<SpanOp> {
        if !self.managed_captures.insert(capture.invocation.clone()) {
            return Vec::new();
        }
        capture.atif = capture
            .atif
            .filter(|export| export.session_id() == Some(ctx.session_id.as_str()));
        if let Some((export, started_ms)) = capture.atif.as_mut().zip(capture.started_ms) {
            export.discard_prior_turns(started_ms);
        }
        let mut ops = Vec::new();
        let mut groups = Vec::<(&str, Vec<&Record>)>::new();
        let mut indices = BTreeMap::new();
        for record in &capture.records {
            if record.local_session_id() != ctx.session_id {
                continue;
            }
            if let Some(prompt) = record.prompt_id.as_deref() {
                let index = *indices.entry(prompt).or_insert_with(|| {
                    let index = groups.len();
                    groups.push((prompt, Vec::new()));
                    index
                });
                groups[index].1.push(record);
            }
        }
        let start = capture
            .records
            .first()
            .and_then(|record| record.timestamp_ms)
            .or(capture.started_ms);
        if !self.root_emitted {
            let mut root = self.row(self.root.clone(), "Devin session".into());
            root.start_ms = start;
            root.metadata = Some(json!({"session_id":ctx.session_id}));
            ops.push(SpanOp::Insert(root));
            self.root_emitted = true;
        }
        let hook_turns: Vec<_> = self
            .observed_turns
            .iter()
            .filter(|(_, observed)| observed.invocation.as_deref() == Some(&capture.invocation))
            .map(|(span, _)| span.clone())
            .collect();
        let mut claimed = BTreeSet::new();
        let mut turn_ids = vec![None; groups.len()];
        for (index, (_, records)) in groups.iter().enumerate() {
            let candidates: BTreeSet<_> = records
                .iter()
                .filter_map(|record| self.tool_turns.get(record.tool_use_id.as_deref()?))
                .cloned()
                .collect();
            if candidates.len() == 1 {
                if let Some(turn) = candidates.into_iter().next() {
                    claimed.insert(turn.clone());
                    turn_ids[index] = Some(turn);
                }
            }
        }
        // A one-prompt invocation has a shared identity even if the prompt
        // IDs differ. For multi-turn runs accept only a unique timestamp
        // match in both directions, and never join on prompt text alone.
        for (index, (_, records)) in groups.iter().enumerate() {
            if turn_ids[index].is_some() {
                continue;
            }
            let native = prompt_record(records);
            let candidates: Vec<_> = hook_turns
                .iter()
                .filter(|turn| {
                    !claimed.contains(*turn)
                        && (groups.len() == 1 && hook_turns.len() == 1
                            || native.zip(self.observed_turns.get(*turn)).is_some_and(
                                |(record, observed)| self.same_prompt(record, observed),
                            ))
                })
                .collect();
            if let [turn] = candidates.as_slice() {
                let unique = groups
                    .iter()
                    .enumerate()
                    .filter(|(other, (_, other_records))| {
                        turn_ids[*other].is_none()
                            && (groups.len() == 1
                                || prompt_record(other_records)
                                    .zip(self.observed_turns.get(*turn))
                                    .is_some_and(|(record, observed)| {
                                        self.same_prompt(record, observed)
                                    }))
                    })
                    .count()
                    == 1;
                if unique {
                    claimed.insert((*turn).clone());
                    turn_ids[index] = Some((*turn).clone());
                }
            }
        }

        let mut atif_turns = BTreeMap::new();
        let mut atif_models = BTreeMap::new();
        let mut native_model_turns = BTreeSet::new();
        let mut native_ops = Vec::new();
        let mut agent_ops = Vec::new();
        for ((prompt_id, records), turn) in groups.into_iter().zip(turn_ids) {
            let prompt = prompt_record(&records);
            let Some(turn) = turn.or_else(|| {
                // Keep an unmatched native turn only if the hooks supply no
                // unclaimed candidate. An ambiguous join would duplicate data.
                hook_turns
                    .iter()
                    .all(|turn| claimed.contains(turn))
                    .then(|| {
                        ids::span_id(
                            &self.namespace,
                            &format!("otel-turn:{}:{prompt_id}", capture.invocation),
                        )
                    })
            }) else {
                continue;
            };
            let mut row = self.turn(turn.clone());
            row.start_ms = prompt.and_then(|record| record.timestamp_ms);
            row.end_ms = records
                .iter()
                .filter_map(|record| record.timestamp_ms)
                .max();
            if let Some(content) = prompt.and_then(|record| record.prompt.as_ref()) {
                row.input = Some(json!([{"role":"user","content":content}]));
            }
            if let Some(response) = final_reply(&records) {
                row.output = Some(json!([{"role":"assistant","content":response}]));
            }
            // A hook Stop is authoritative for a turn's final reply and end.
            if self.turns.get(&turn).is_none() {
                self.turns.insert(turn.clone(), row.input.is_some());
                self.turn_count += 1;
                row.name = format!("Turn {}", self.turn_count);
                row.is_turn = true;
                add_metadata(&mut row, "turn_number", json!(self.turn_count));
                ops.push(SpanOp::Insert(row));
            } else {
                if (self.open.contains_key(&turn) || self.incomplete.contains(&turn))
                    && row.output.is_some()
                    && row.end_ms.is_some()
                {
                    self.record_completion(&mut row);
                } else {
                    row.output = None;
                    row.end_ms = None;
                }
                if row.start_ms.is_some() {
                    add_metadata(&mut row, "timing_source", json!("devin_otel"));
                }
                if self.turns.get(&turn) == Some(&false) && row.input.is_some() {
                    self.turns.insert(turn.clone(), true);
                } else {
                    row.input = None;
                }
                if row.start_ms.is_some() || row.end_ms.is_some() || row.input.is_some() {
                    ops.push(SpanOp::Merge(row));
                }
            }

            if let (Some(export), Some(ts)) =
                (&capture.atif, prompt.and_then(|record| record.timestamp_ms))
            {
                match_export(
                    export,
                    ts,
                    &turn,
                    &records,
                    &mut atif_turns,
                    &mut atif_models,
                    self,
                    &capture.invocation,
                );
            }
            if records.iter().any(|r| {
                r.kind == Kind::ApiRequest && r.agent_id.as_deref().is_none_or(|id| id == "root")
            }) {
                native_model_turns.insert(turn.clone());
            }
            self.telemetry_turn(
                &capture.invocation,
                &turn,
                &records,
                &mut agent_ops,
                &mut native_ops,
            );
        }
        ops.extend(agent_ops);
        if let Some(tools) = self.managed_tools.remove(&capture.invocation) {
            tools.release(self, &native_ops, &mut ops);
        }
        let atif_start = ops.len();
        if let Some(export) = capture.atif {
            if let Some(version) = export.agent_version() {
                let mut root = self.row(self.root.clone(), String::new());
                add_metadata(&mut root, "devin_version", json!(version));
                ops.push(SpanOp::Merge(root));
            }
            if let Some(started_ms) = capture.started_ms {
                self.recover_unobserved_turns(&export, started_ms, &mut atif_turns, &mut ops);
            }
            self.enrich_atif(
                &export,
                &atif_turns,
                &atif_models,
                &native_model_turns,
                &mut ops,
            );
        }
        // A tool created by telemetry needs its native parent on the first
        // write. Fold ATIF enrichment into the insert when it precedes it.
        let mut atif_tools = BTreeMap::new();
        for (index, op) in ops.iter().enumerate().skip(atif_start) {
            if let SpanOp::Merge(row) = op {
                if row.span_type == SpanType::Tool {
                    atif_tools.entry(row.span_id.clone()).or_insert(index);
                }
            }
        }
        let enriched: BTreeSet<_> = atif_models.values().collect();
        for op in native_ops {
            if op.row().span_type == SpanType::Llm && enriched.contains(&op.row().span_id) {
                // Preserve the structured ATIF output (including tool calls).
                if let SpanOp::Insert(row) = op {
                    ops.push(SpanOp::Merge(row));
                }
            } else if let SpanOp::Insert(mut row) = op {
                if let Some(index) = atif_tools.remove(&row.span_id) {
                    let atif = ops[index].row_mut();
                    row.input = row.input.or_else(|| atif.input.take());
                    row.output = row.output.or_else(|| atif.output.take());
                    if let Some(mut metadata) = atif.metadata.take() {
                        if let Some(native) = row.metadata.take() {
                            crate::settings::merge_json(&mut metadata, native);
                        }
                        row.metadata = Some(metadata);
                    }
                    ops[index] = SpanOp::Insert(row);
                } else {
                    ops.push(SpanOp::Insert(row));
                }
            } else {
                ops.push(op);
            }
        }
        if let Some(end) = capture
            .records
            .iter()
            .filter_map(|record| record.timestamp_ms)
            .max()
            .or_else(|| ops.iter().filter_map(|op| op.row().end_ms).max())
        {
            self.last_ts_ms = Some(self.last_ts_ms.map_or(end, |last| last.max(end)));
            if self.root_end_ms.is_none_or(|last| end > last) {
                let mut root = self.extend_root(end);
                if let Some(reason) = capture.records.iter().rev().find_map(|record| {
                    (record.kind == Kind::SessionEnd)
                        .then_some(record.reason.as_ref())
                        .flatten()
                }) {
                    add_metadata(&mut root, "termination_reason", json!(reason));
                }
                ops.push(SpanOp::Merge(root));
            }
        }
        ops
    }

    fn same_prompt(&self, record: &Record, observed: &HookTurn) -> bool {
        record
            .timestamp_ms
            .is_some_and(|ts| near_hook(ts, observed.timestamp_ms))
            && record
                .prompt
                .as_ref()
                .is_none_or(|prompt| self.prompt_key(prompt) == observed.prompt_key)
    }

    fn model_id(&self, invocation: &str, record: &Record) -> String {
        let sequence = record.sequence.to_string();
        let request = record.request_id.as_deref().unwrap_or(&sequence);
        ids::span_id(
            &self.namespace,
            &format!("otel-model:{invocation}:{request}"),
        )
    }

    fn agent_id(&self, invocation: &str, turn: &str, agent: &str) -> String {
        ids::span_id(
            &self.namespace,
            &format!("otel-agent:{invocation}:{turn}:{agent}"),
        )
    }

    fn under_agent(&self, row: &mut SpanRow, invocation: &str, turn: &str, agent: Option<&str>) {
        if let Some(agent) = agent.filter(|id| *id != "root") {
            row.parent_span_ids = vec![self.agent_id(invocation, turn, agent)];
        }
    }

    fn telemetry_turn(
        &mut self,
        invocation: &str,
        turn: &str,
        records: &[&Record],
        agent_ops: &mut Vec<SpanOp>,
        ops: &mut Vec<SpanOp>,
    ) {
        let mut agents = BTreeMap::<&str, (&str, Option<i64>, Option<i64>)>::new();
        for record in records {
            let Some(agent) = record.agent_id.as_deref().filter(|id| *id != "root") else {
                continue;
            };
            let parent = record
                .parent_agent_id
                .as_deref()
                .filter(|id| *id != agent)
                .unwrap_or("root");
            let entry = agents.entry(agent).or_insert((parent, None, None));
            let start = record.start_ms().or(record.timestamp_ms);
            entry.1 = entry.1.into_iter().chain(start).min();
            entry.2 = entry.2.max(record.timestamp_ms);
        }
        let launches: BTreeMap<_, _> = records
            .iter()
            .filter_map(|record| record.subagent_launch())
            .collect();
        for (&agent, &(parent, start, end)) in &agents {
            let mut row = self.child(
                self.agent_id(invocation, turn, agent),
                "Devin subagent".into(),
                Some(turn),
            );
            row.span_type = SpanType::Task;
            self.under_agent(
                &mut row,
                invocation,
                turn,
                Some(parent).filter(|parent| agents.contains_key(parent)),
            );
            row.start_ms = start;
            row.end_ms = end;
            row.metadata = Some(
                json!({"devin_agent_id":agent,"devin_parent_agent_id":parent,"timing_source":"devin_observed_events"}),
            );
            if let Some(launch) = launches.get(agent) {
                row.input = launch.record.tool_arguments();
                row.output = launch.report.map(|report| Value::String(report.to_owned()));
            }
            if row.output.is_none() {
                row.output = records.iter().rev().find_map(|record| {
                    (record.kind == Kind::AssistantResponse
                        && record.agent_id.as_deref() == Some(agent))
                    .then_some(record.response.as_ref())
                    .flatten()
                    .cloned()
                    .map(Value::String)
                });
            }
            agent_ops.push(SpanOp::Insert(row));
        }

        let decisions: BTreeMap<_, _> = records
            .iter()
            .filter_map(|record| {
                (record.kind == Kind::ToolDecision)
                    .then(|| {
                        record
                            .tool_use_id
                            .as_deref()
                            .zip(record.decision.as_deref())
                    })
                    .flatten()
            })
            .collect();
        let mut latest_model = BTreeMap::new();
        for record in records {
            let agent = record.agent_id.as_deref();
            match record.kind {
                Kind::ApiRequest | Kind::ApiError => {
                    let id = self.model_id(invocation, record);
                    let model = match record.model.as_deref() {
                        None | Some("subagent-default") => {
                            record.usage_model.as_ref().or(record.model.as_ref())
                        }
                        Some(_) => record.model.as_ref(),
                    };
                    let mut row = self.child(
                        id.clone(),
                        model.cloned().unwrap_or_else(|| "Devin model".into()),
                        Some(turn),
                    );
                    self.under_agent(&mut row, invocation, turn, agent);
                    row.span_type = SpanType::Llm;
                    row.start_ms = record.start_ms();
                    row.end_ms = record.timestamp_ms;
                    let metrics = record.metrics();
                    row.metrics = (!metrics.is_empty()).then_some(Value::Object(metrics));
                    for (key, value) in [
                        ("model", json!(model)),
                        (
                            "provider",
                            json!(super::model_provider(
                                record.provider.as_deref(),
                                model.map(String::as_str),
                                record.acu.is_some()
                            )),
                        ),
                        ("request_id", json!(record.request_id)),
                        ("devin_acu", json!(record.acu)),
                        ("devin_agent_messages", json!(record.agent_messages)),
                        ("timing_source", json!("devin_otel")),
                    ] {
                        if !value.is_null() {
                            add_metadata(&mut row, key, value);
                        }
                    }
                    if let Some(task) = agent
                        .and_then(|id| launches.get(id))
                        .and_then(|launch| launch.record.subagent_task())
                    {
                        row.input = Some(json!([{"role":"user","content":task}]));
                        add_metadata(&mut row, "input_reconstructed", json!(true));
                        add_metadata(&mut row, "input_scope", json!("subagent_task"));
                    }
                    if record.kind == Kind::ApiError {
                        row.error = record.error.clone().or_else(|| record.error_kind.clone());
                        latest_model.remove(&agent);
                    } else {
                        latest_model.insert(agent, (id, record.sequence, record.model.as_deref()));
                    }
                    ops.push(SpanOp::Insert(row));
                }
                Kind::AssistantResponse => {
                    if let (Some(&(ref id, seq, model)), Some(response)) =
                        (latest_model.get(&agent), &record.response)
                    {
                        // The response has no request ID. Require the observed
                        // adjacent, same-model request/response pair.
                        if seq.checked_add(1) == Some(record.sequence)
                            && model == record.model.as_deref()
                        {
                            let mut row = self.child(id.clone(), String::new(), Some(turn));
                            row.span_type = SpanType::Llm;
                            self.under_agent(&mut row, invocation, turn, agent);
                            row.output = Some(json!([{"role":"assistant","content":response}]));
                            ops.push(SpanOp::Merge(row));
                        }
                    }
                }
                Kind::ToolDecision => self.telemetry_tool(invocation, turn, record, ops),
                Kind::ToolResult
                    if record
                        .tool_use_id
                        .as_deref()
                        .and_then(|id| decisions.get(id))
                        .copied()
                        != Some("reject") =>
                {
                    self.telemetry_tool(invocation, turn, record, ops)
                }
                _ => {}
            }
        }
    }

    fn telemetry_tool(
        &mut self,
        invocation: &str,
        turn: &str,
        record: &Record,
        ops: &mut Vec<SpanOp>,
    ) {
        let (Some(id), Some(name)) = (&record.tool_use_id, &record.tool_name) else {
            return;
        };
        self.tool_turns.insert(id.clone(), turn.to_owned());
        let tool_id = ids::span_id(&self.namespace, &format!("tool:{id}"));
        if record.kind == Kind::ToolDecision {
            let Some(decision @ ("accept" | "reject")) = record.decision.as_deref() else {
                return;
            };
            let permission_id = ids::span_id(&self.namespace, &format!("permission:{id}"));
            let mut row = self.child(
                permission_id.clone(),
                format!("Permission request: {name}"),
                Some(turn),
            );
            self.under_agent(&mut row, invocation, turn, record.agent_id.as_deref());
            if !self.started_spans.contains(&permission_id) {
                row.start_ms = record.timestamp_ms;
                row.input = record.tool_arguments();
            }
            row.end_ms = record.timestamp_ms;
            row.metadata = Some(
                json!({"tool_call_id":id, "decision":decision, "decision_source":record.source}),
            );
            row.tags = Some(vec!["permission-request".into()]);
            ops.push(if self.started_spans.insert(permission_id) {
                SpanOp::Insert(row)
            } else {
                SpanOp::Merge(row)
            });
            if decision == "reject" {
                let mut row = self.child(tool_id, name.clone(), Some(turn));
                self.under_agent(&mut row, invocation, turn, record.agent_id.as_deref());
                row.span_type = SpanType::Tool;
                row.input = record.tool_arguments();
                row.start_ms = record.timestamp_ms;
                row.end_ms = record.timestamp_ms;
                row.metadata = Some(json!({"tool_call_id":id,"tool_outcome":"denied"}));
                ops.push(if self.started_spans.insert(row.span_id.clone()) {
                    SpanOp::Insert(row)
                } else {
                    SpanOp::Merge(row)
                });
            }
            return;
        }

        let has_hook_result = self.finished_tools.contains(&tool_id);
        let mut row = self.child(tool_id, name.clone(), Some(turn));
        row.span_type = SpanType::Tool;
        self.under_agent(&mut row, invocation, turn, record.agent_id.as_deref());
        row.start_ms = record.start_ms();
        row.end_ms = record.timestamp_ms;
        row.metadata = Some(json!({"tool_call_id":id,"timing_source":"devin_otel"}));
        if !has_hook_result {
            row.input = record.tool_arguments();
            row.output = record.tool_output.clone().map(Value::String);
            if record.success == Some(false) {
                row.error = record.error.clone().or_else(|| record.error_type.clone());
                add_metadata(&mut row, "tool_outcome", json!("error"));
            } else if record.success == Some(true) && name != "exec" {
                add_metadata(&mut row, "tool_outcome", json!("success"));
            }
            self.record_completion(&mut row);
        }
        ops.push(
            if has_hook_result || !self.started_spans.insert(row.span_id.clone()) {
                SpanOp::Merge(row)
            } else {
                SpanOp::Insert(row)
            },
        );
    }
}

fn final_reply<'a>(records: &[&'a Record]) -> Option<&'a str> {
    let last_root_activity = records.iter().rev().find(|record| {
        record.agent_id.as_deref().is_none_or(|id| id == "root")
            && matches!(
                record.kind,
                Kind::AssistantResponse
                    | Kind::ApiRequest
                    | Kind::ApiError
                    | Kind::ToolDecision
                    | Kind::ToolResult
            )
    })?;
    // An assistant message followed by another root tool or model request
    // was part of the turn, but cannot stand in for its final reply.
    (last_root_activity.kind == Kind::AssistantResponse)
        .then_some(last_root_activity.response.as_deref())
        .flatten()
}

fn prompt_record<'a>(records: &[&'a Record]) -> Option<&'a Record> {
    records
        .iter()
        .copied()
        .find(|record| record.kind == Kind::UserPrompt)
}

pub(super) fn near_hook(native_ms: i64, observed_ms: i64) -> bool {
    native_ms.abs_diff(observed_ms) <= 2_000
}

#[allow(clippy::too_many_arguments)]
fn match_export(
    export: &Atif,
    timestamp: i64,
    turn: &str,
    records: &[&Record],
    turns: &mut BTreeMap<u64, String>,
    models: &mut BTreeMap<u64, String>,
    translator: &DevinTranslator,
    invocation: &str,
) {
    let mut matches = export.steps.iter().enumerate().filter(|(_, step)| {
        step.source == Some(Source::User)
            && step
                .timestamp
                .is_some_and(|ts| ts.timestamp_millis() == timestamp)
    });
    let Some((index, user)) = matches.next() else {
        return;
    };
    if matches.next().is_some() {
        return;
    }
    if let Some(step_id) = user.step_id {
        turns.insert(step_id, turn.to_owned());
    }

    // ATIF uses the inference start clock. Only combine usage when each
    // completed root request fits its corresponding same-model step window.
    let replies: Vec<_> = export
        .steps
        .iter()
        .skip(index + 1)
        .take_while(|step| step.source != Some(Source::User))
        .filter(|step| step.source == Some(Source::Agent) && step.model_name.is_some())
        .collect();
    let requests: Vec<_> = records
        .iter()
        .copied()
        .filter(|record| {
            record.kind == Kind::ApiRequest
                && record.agent_id.as_deref().is_none_or(|id| id == "root")
        })
        .collect();
    if replies.len() != requests.len() {
        return;
    }
    for (index, (reply, request)) in replies.iter().zip(&requests).enumerate() {
        let Some(start) = reply.timestamp.map(|ts| ts.timestamp_millis()) else {
            return;
        };
        let next = replies
            .get(index + 1)
            .and_then(|step| step.timestamp)
            .map(|ts| ts.timestamp_millis());
        if reply.model_name != request.model
            || request.start_ms().is_none_or(|ts| ts.abs_diff(start) > 500)
            || request
                .timestamp_ms
                .is_none_or(|end| end < start || next.is_some_and(|next| end >= next))
        {
            return;
        }
    }
    for (reply, request) in replies.into_iter().zip(requests) {
        if let Some(step_id) = reply.step_id {
            models.insert(step_id, translator.model_id(invocation, request));
        }
    }
}
