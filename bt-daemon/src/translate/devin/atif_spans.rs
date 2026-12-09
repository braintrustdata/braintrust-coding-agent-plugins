use super::{
    add_metadata,
    atif::{Atif, Source, Step},
    DevinTranslator, SpanOp, SpanType,
};
use crate::ids;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

const MAX_INPUT_BYTES: usize = 128 * 1024;

impl DevinTranslator {
    pub(super) fn prompt_key(&self, prompt: &str) -> String {
        ids::span_id(&self.namespace, &format!("prompt-text:{prompt}"))
    }

    pub(super) fn enrich_from_atif(&mut self, export: &Atif, ops: &mut Vec<SpanOp>) {
        self.enrich_atif(
            export,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &BTreeSet::new(),
            ops,
        );
    }

    pub(super) fn enrich_atif(
        &mut self,
        export: &Atif,
        turns: &BTreeMap<u64, String>,
        models: &BTreeMap<u64, String>,
        native_model_turns: &BTreeSet<String>,
        ops: &mut Vec<SpanOp>,
    ) {
        let mut counts = HashMap::new();
        for user in export
            .steps
            .iter()
            .filter(|step| step.source == Some(Source::User))
        {
            if let Some(prompt) = user.message.as_deref() {
                *counts.entry(prompt).or_insert(0usize) += 1;
            }
        }

        let mut steps = export.steps.iter().peekable();
        while let Some(user) = steps.next() {
            if user.source != Some(Source::User) {
                continue;
            }
            let mut replies = Vec::new();
            while steps
                .peek()
                .is_some_and(|step| step.source != Some(Source::User))
            {
                replies.extend(
                    steps
                        .next()
                        .filter(|step| step.source == Some(Source::Agent)),
                );
            }
            let Some(prompt) = user.message.as_deref() else {
                continue;
            };
            let unique_prompt = counts.get(prompt) == Some(&1);
            let timed_turn = || {
                let at = user.timestamp?.timestamp_millis();
                let key = self.prompt_key(prompt);
                let mut candidates = self.observed_turns.iter().filter(|(_, seen)| {
                    seen.prompt_key == key
                        && super::telemetry_spans::near_hook(at, seen.timestamp_ms)
                });
                let (turn, seen) = candidates.next()?;
                if candidates.next().is_some() {
                    return None;
                }
                let same_window = export
                    .steps
                    .iter()
                    .filter(|step| {
                        step.source == Some(Source::User)
                            && step.message.as_deref() == Some(prompt)
                            && step.timestamp.is_some_and(|ts| {
                                super::telemetry_spans::near_hook(
                                    ts.timestamp_millis(),
                                    seen.timestamp_ms,
                                )
                            })
                    })
                    .count();
                (same_window == 1).then(|| turn.clone())
            };
            if let Some(turn) = user
                .step_id
                .and_then(|step_id| turns.get(&step_id))
                .cloned()
                .or_else(|| self.export_turn(prompt, unique_prompt, &replies))
                .or_else(timed_turn)
            {
                let mut row = self.turn(turn.clone());
                if self.turns.get(&turn) == Some(&false) {
                    row.input = Some(json!([{"role":"user","content":prompt}]));
                    self.turns.insert(turn.clone(), true);
                }
                if let Some(at) = user.timestamp {
                    row.start_ms = Some(at.timestamp_millis());
                    if self.open.contains_key(&turn) || self.incomplete.contains(&turn) {
                        if let Some(reply) = replies.last() {
                            row.output = reply
                                .message
                                .as_ref()
                                .map(|message| json!([{"role":"assistant","content":message}]));
                            row.end_ms = reply.timestamp.map(|ts| ts.timestamp_millis());
                            if row.end_ms.is_some() {
                                self.record_completion(&mut row);
                            }
                        }
                    }
                    add_metadata(&mut row, "timing_source", json!("atif_user_step_timestamp"));
                }
                if row.input.is_some() || row.start_ms.is_some() {
                    ops.push(SpanOp::Merge(row));
                }
                self.emit_atif_replies(
                    &turn,
                    prompt,
                    replies,
                    models,
                    native_model_turns.contains(&turn),
                    ops,
                );
            }
        }
    }

    pub(super) fn recover_unobserved_turns(
        &mut self,
        export: &Atif,
        started_ms: i64,
        turns: &mut BTreeMap<u64, String>,
        ops: &mut Vec<SpanOp>,
    ) {
        let mut steps = export.steps.iter().peekable();
        while let Some(user) = steps.next() {
            if user.source != Some(Source::User) {
                continue;
            }
            let mut replies = Vec::new();
            while steps
                .peek()
                .is_some_and(|step| step.source != Some(Source::User))
            {
                replies.extend(
                    steps
                        .next()
                        .filter(|step| step.source == Some(Source::Agent)),
                );
            }
            let (Some(at), Some(prompt), Some(step_id)) = (
                user.timestamp.map(|ts| ts.timestamp_millis()),
                user.message.as_deref(),
                user.step_id,
            ) else {
                continue;
            };
            if at < started_ms || turns.contains_key(&step_id) {
                continue;
            }
            let key = self.prompt_key(prompt);
            if self.export_turn(prompt, false, &replies).is_some()
                || self.observed_prompts.get(&key).is_some()
                || self
                    .observed_turns
                    .iter()
                    .any(|(_, seen)| super::telemetry_spans::near_hook(at, seen.timestamp_ms))
            {
                continue;
            }
            let id = ids::span_id(&self.namespace, &format!("atif-turn:{step_id}:{at}"));
            turns.insert(step_id, id.clone());
            if self.turns.get(&id).is_some() {
                continue;
            }
            self.turns.insert(id.clone(), true);
            let mut row = self.turn(id);
            self.turn_count += 1;
            row.name = format!("Turn {}", self.turn_count);
            row.is_turn = true;
            row.start_ms = Some(at);
            row.input = Some(json!([{"role":"user","content":prompt}]));
            if let Some(reply) = replies.last() {
                row.output = reply
                    .message
                    .as_ref()
                    .map(|message| json!([{"role":"assistant","content":message}]));
                row.end_ms = reply.timestamp.map(|ts| ts.timestamp_millis());
            }
            add_metadata(&mut row, "turn_number", json!(self.turn_count));
            add_metadata(&mut row, "recovered_from_atif", json!(true));
            ops.push(SpanOp::Insert(row));
        }
    }

    fn export_turn(&self, prompt: &str, unique_prompt: bool, replies: &[&Step]) -> Option<String> {
        let mut call_turns = replies
            .iter()
            .flat_map(|reply| &reply.tool_calls)
            .filter_map(|call| self.tool_turns.get(call.identity()?.0));
        if let Some(first) = call_turns.next() {
            return call_turns.all(|turn| turn == first).then(|| first.clone());
        }
        // A resumed export may include turns that this daemon never observed.
        // Only use text on its own when unambiguous in both data sources.
        if unique_prompt {
            return self.observed_prompts.get(&self.prompt_key(prompt))?.clone();
        }
        None
    }

    fn emit_atif_replies(
        &mut self,
        turn: &str,
        prompt: &str,
        replies: Vec<&Step>,
        models: &BTreeMap<u64, String>,
        has_native_models: bool,
        ops: &mut Vec<SpanOp>,
    ) {
        let mut history = VecDeque::new();
        let mut history_bytes = 0;
        let mut truncated = false;
        let mut push = |message: Value, history: &mut VecDeque<(usize, Value)>| {
            let size = message.to_string().len();
            history_bytes += size;
            history.push_back((size, message));
            while history_bytes > MAX_INPUT_BYTES {
                if let Some((size, _)) = history.pop_front() {
                    history_bytes -= size;
                    truncated = true;
                }
            }
            truncated
        };
        let mut input_truncated = push(json!({"role":"user","content":prompt}), &mut history);
        for (index, step) in replies.into_iter().enumerate() {
            let metrics = step.metrics.as_ref().and_then(|usage| usage.span_metrics());
            let native_id = step.step_id.and_then(|id| models.get(&id));
            let llm_span_id = if let Some(id) = native_id {
                Some(id.clone())
            } else if !has_native_models
                && step.step_id.is_some()
                && (step.model_name.is_some() || metrics.is_some())
            {
                Some(ids::span_id(
                    &self.namespace,
                    &format!("atif-model:{turn}:{index}"),
                ))
            } else {
                None
            };
            let mut message = json!({"role": "assistant", "content": step.message});
            if !step.tool_calls.is_empty() {
                let calls: Vec<Value> = step
                    .tool_calls
                    .iter()
                    .filter_map(|call| call.as_message_call())
                    .collect();
                message["tool_calls"] = json!(calls);
            }
            if let Some(span_id) = &llm_span_id {
                let new_step = self.started_spans.insert(span_id.clone());
                let model = step
                    .extra
                    .as_ref()
                    .and_then(|extra| extra.generation_model.as_ref())
                    .or(step.model_name.as_ref());
                let name = model.cloned().unwrap_or_else(|| "Devin model".into());
                let mut row = self.child(span_id.clone(), name, Some(turn));
                row.span_type = SpanType::Llm;
                row.metrics = metrics;
                if native_id.is_none() {
                    // ATIF supplies one timestamp, without a duration.
                    row.start_ms = step.timestamp.map(|at| at.timestamp_millis());
                    row.end_ms = row.start_ms;
                    if row.start_ms.is_some() {
                        add_metadata(&mut row, "timing_source", json!("atif_step_timestamp"));
                    }
                }
                row.input = Some(Value::Array(
                    history.iter().map(|(_, message)| message.clone()).collect(),
                ));
                for (key, value) in [
                    ("source", json!("devin_atif")),
                    ("atif_step_id", json!(step.step_id)),
                    ("input_reconstructed", json!(true)),
                    ("input_scope", json!("atif_turn")),
                    ("input_truncated", json!(input_truncated)),
                ] {
                    add_metadata(&mut row, key, value);
                }
                if let Some(model) = model {
                    add_metadata(&mut row, "model", json!(model));
                }
                let acu = step
                    .extra
                    .as_ref()
                    .and_then(|extra| extra.committed_acu_cost);
                if let Some(provider) =
                    super::model_provider(None, model.map(String::as_str), acu.is_some())
                {
                    add_metadata(&mut row, "provider", json!(provider));
                }
                row.output = Some(json!([message]));
                if new_step {
                    ops.push(SpanOp::Insert(row));
                }
            }
            input_truncated = push(message, &mut history);
            if let Some(observation) = &step.observation {
                for result in &observation.results {
                    if let (Some(call), Some(content)) = (&result.source_call_id, &result.content) {
                        input_truncated = push(
                            json!({"role":"tool","tool_call_id":call,"content":content}),
                            &mut history,
                        );
                    }
                }
            }

            for call in &step.tool_calls {
                let Some((call_id, name)) = call.identity() else {
                    continue;
                };
                if self
                    .tool_turns
                    .get(call_id)
                    .is_some_and(|owner| owner != turn)
                {
                    continue;
                }
                self.tool_turns.insert(call_id.to_owned(), turn.to_owned());
                let tool_id = ids::span_id(&self.namespace, &format!("tool:{call_id}"));
                let mut tool = self.child(tool_id, name.to_owned(), Some(turn));
                if self.started_spans.contains(&tool.span_id)
                    || self.finished_tools.contains(&tool.span_id)
                {
                    tool.parent_span_ids.clear();
                }
                tool.span_type = SpanType::Tool;
                add_metadata(&mut tool, "tool_call_id", json!(call_id));
                if let Some(id) = &llm_span_id {
                    add_metadata(&mut tool, "llm_span_id", json!(id));
                }
                if !self.finished_tools.contains(&tool.span_id) {
                    tool.input = call.arguments.clone();
                    if let Some(output) = step.observation.as_ref().and_then(|observation| {
                        observation.results.iter().find_map(|result| {
                            (result.source_call_id.as_deref() == Some(call_id))
                                .then_some(result.content.as_ref())
                                .flatten()
                        })
                    }) {
                        tool.output = Some(json!(output));
                        // ATIF supplies the result but no tool completion time.
                        // Keep the span eligible for native completion or finalization.
                    }
                    add_metadata(&mut tool, "recovered_from_atif", json!(true));
                }
                ops.push(
                    if self.finished_tools.contains(&tool.span_id)
                        || !self.started_spans.insert(tool.span_id.clone())
                    {
                        SpanOp::Merge(tool)
                    } else {
                        self.track_open(&tool);
                        SpanOp::Insert(tool)
                    },
                );
            }
        }
    }
}
