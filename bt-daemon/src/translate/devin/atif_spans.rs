use super::{
    add_metadata,
    atif::{Atif, Source, Step},
    DevinTranslator, SpanOp, SpanType,
};
use crate::ids;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};

const MAX_INPUT_BYTES: usize = 128 * 1024;

impl DevinTranslator {
    pub(super) fn prompt_key(&self, prompt: &str) -> String {
        ids::span_id(&self.namespace, &format!("prompt-text:{prompt}"))
    }

    pub(super) fn enrich_from_atif(&mut self, export: &Atif, ops: &mut Vec<SpanOp>) {
        let mut counts = HashMap::new();
        for user in export
            .steps
            .iter()
            .filter(|step| step.source == Source::User)
        {
            if let Some(prompt) = user.message.as_deref() {
                *counts.entry(prompt).or_insert(0usize) += 1;
            }
        }

        let mut steps = export.steps.iter().peekable();
        while let Some(user) = steps.next() {
            if user.source != Source::User {
                continue;
            }
            let mut replies = Vec::new();
            while steps.peek().is_some_and(|step| step.source != Source::User) {
                replies.extend(steps.next().filter(|step| step.source == Source::Agent));
            }
            let Some(prompt) = user.message.as_deref() else {
                continue;
            };
            let unique_prompt = counts.get(prompt) == Some(&1);
            if let Some(turn) = self.export_turn(prompt, unique_prompt, &replies) {
                if let Some(at) = user.timestamp {
                    let mut row = self.turn(turn.clone());
                    row.is_turn = false;
                    row.start_ms = Some(at.timestamp_millis());
                    row.metadata = Some(json!({"timing_source": "atif_user_step_timestamp"}));
                    ops.push(SpanOp::Merge(row));
                }
                self.emit_atif_replies(&turn, prompt, replies, ops);
            }
        }
    }

    fn export_turn(&self, prompt: &str, unique_prompt: bool, replies: &[&Step]) -> Option<String> {
        let mut call_turns = replies
            .iter()
            .flat_map(|reply| &reply.tool_calls)
            .filter_map(|call| self.tool_turns.get(&call.tool_call_id));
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
            if step.model_name.is_none() && metrics.is_none() {
                continue;
            }
            let span_id = ids::span_id(&self.namespace, &format!("atif-model:{turn}:{index}"));
            let new_step = self.started_spans.insert(span_id.clone());
            let name = step
                .model_name
                .clone()
                .unwrap_or_else(|| "Devin model".into());
            let mut row = self.child(span_id.clone(), name, Some(turn));
            row.span_type = SpanType::Llm;
            row.metrics = metrics;
            // ATIF reports a point on the timeline but no model call duration.
            row.start_ms = step.timestamp.map(|at| at.timestamp_millis());
            row.end_ms = row.start_ms;
            row.input = Some(Value::Array(
                history.iter().map(|(_, message)| message.clone()).collect(),
            ));
            row.metadata = Some(json!({
                "source": "devin_atif",
                "atif_step_id": step.step_id,
                "input_reconstructed": true,
                "input_scope": "atif_turn",
                "input_truncated": input_truncated,
            }));
            if let Some(model) = &step.model_name {
                add_metadata(&mut row, "model", json!(model));
            }
            if row.start_ms.is_some() {
                add_metadata(&mut row, "timing_source", json!("atif_step_timestamp"));
            }
            let mut message = json!({"role": "assistant", "content": step.message});
            if !step.tool_calls.is_empty() {
                let calls: Vec<Value> = step
                    .tool_calls
                    .iter()
                    .map(|call| call.as_message_call())
                    .collect();
                message["tool_calls"] = json!(calls);
            }
            row.output = Some(json!([message]));
            if new_step {
                ops.push(SpanOp::Insert(row));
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

            if !new_step {
                continue;
            }
            for call in &step.tool_calls {
                if self
                    .tool_turns
                    .get(&call.tool_call_id)
                    .is_some_and(|owner| owner == turn)
                {
                    let tool_id =
                        ids::span_id(&self.namespace, &format!("tool:{}", call.tool_call_id));
                    let mut tool = self.child(tool_id, String::new(), Some(turn));
                    tool.span_type = SpanType::Tool;
                    tool.metadata = Some(json!({"llm_span_id": span_id}));
                    ops.push(SpanOp::Merge(tool));
                }
            }
        }
    }
}
