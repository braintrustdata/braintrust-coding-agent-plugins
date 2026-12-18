//! Translate the redacted GitHub Agentic Workflows agent artifact.
use crate::agents::github_agentic_workflows::observation::{
    milliseconds, Event, Inference, Observation, ObservationFields, Scope, SessionResult,
    SessionStart, ToolComplete, ToolStart,
};
use crate::agents::github_agentic_workflows::usage::Usage;
use crate::agents::GitHubAgenticWorkflows;
use crate::ids;
use crate::translate::{AgentTranslator, SessionCtx, SpanOp, SpanRow, SpanType, TranslatorFactory};
use crate::wire::Envelope;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{btree_map::Entry, BTreeMap, BTreeSet};

impl TranslatorFactory for GitHubAgenticWorkflows {
    fn create(&self, session_id: &str) -> Box<dyn AgentTranslator> {
        Box::new(GitHubAgenticWorkflowsTranslator {
            namespace: session_id.to_owned(),
            root: ids::span_id(session_id, "session"),
            ..Default::default()
        })
    }
}

#[derive(Default, Deserialize, Serialize)]
struct GitHubAgenticWorkflowsTranslator {
    namespace: String,
    root: String,
    started: bool,
    finished: bool,
    start_ms: Option<i64>,
    last_ms: Option<i64>,
    turn: Option<Turn>,
    first_prompt_seen: bool,
    output: Vec<Response>,
    usage: Usage,
    duration_ms: Option<i64>,
    cost: Option<f64>,
    num_turns: Option<u64>,
    status: Option<String>,
    exit_code: Option<u8>,
    errors: Vec<String>,
    tools: BTreeMap<String, ToolState>,
    tool_events: BTreeMap<String, String>,
    // Parent references carry a call ID without the launcher's caller scope.
    // A call ID seen in multiple scopes cannot identify a launcher by itself.
    #[serde(default)]
    tool_launchers: BTreeMap<String, Option<String>>,
    calls: BTreeSet<String>,
}

#[derive(Deserialize, Serialize)]
struct Turn {
    id: String,
    last_ms: Option<i64>,
}

#[derive(Serialize)]
struct ToolMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mcp_server_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_truncated: Option<bool>,
    // The tool can return arbitrary structured content alongside its output.
    #[serde(skip_serializing_if = "Option::is_none")]
    structured_content: Option<Value>,
}

#[derive(Clone, Deserialize, Serialize)]
struct SpanParent {
    span_id: String,
    turn_span_id: Option<String>,
}

impl SpanParent {
    fn child_row(&self, root: &str, id: String, span_type: SpanType) -> SpanRow {
        SpanRow {
            span_id: id,
            root_span_id: root.into(),
            parent_span_ids: vec![self.span_id.clone()],
            turn_span_id: self.turn_span_id.clone(),
            span_type,
            ..Default::default()
        }
    }
}

#[derive(Deserialize, Serialize)]
struct ToolState {
    // Child observations can arrive after the launch tool completes or a new
    // user turn begins. Keep the launch tool's turn for those observations.
    parent: SpanParent,
    pending: Option<Box<PendingTool>>,
}

#[derive(Default, Deserialize, Serialize)]
struct PendingTool {
    start_ms: Option<i64>,
    start: ToolStart,
}

impl PendingTool {
    fn insert(self, mut row: SpanRow, completion: Option<(ToolComplete, Option<i64>)>) -> SpanOp {
        let ToolStart {
            tool_call_id,
            tool_name,
            input,
            parameters,
            command,
            mcp_server_name,
        } = self.start;
        let mut metadata = ToolMetadata {
            tool_call_id,
            mcp_server_name,
            command,
            output_truncated: None,
            structured_content: None,
        };
        row.name = tool_name.unwrap_or_else(|| "Tool execution".into());
        row.start_ms = self.start_ms;
        row.input = input
            .or(parameters)
            .or_else(|| metadata.command.as_ref().map(|command| json!(command)));
        if let Some((completion, timestamp)) = completion {
            let failed = completion.failed();
            let duration = completion.duration_ms.and_then(milliseconds);
            row.name = completion.tool_name.unwrap_or(row.name);
            row.start_ms = row.start_ms.or_else(|| {
                timestamp
                    .zip(duration)
                    .and_then(|(end, duration)| end.checked_sub(duration))
            });
            row.end_ms = timestamp.or_else(|| {
                row.start_ms
                    .zip(duration)
                    .and_then(|(start, duration)| start.checked_add(duration))
            });
            if row
                .start_ms
                .zip(row.end_ms)
                .is_some_and(|(start, end)| end < start)
            {
                row.end_ms = None;
            }
            row.output = completion.output.or(completion.result);
            row.error = completion
                .error
                .and_then(nonempty_error)
                .or_else(|| failed.then(|| "Tool execution failed".into()));
            metadata.tool_call_id = completion.tool_call_id.or(metadata.tool_call_id);
            metadata.mcp_server_name = completion.mcp_server_name.or(metadata.mcp_server_name);
            metadata.output_truncated = completion.output_truncated;
            metadata.structured_content = completion.structured_content;
        }
        row.metadata = Some(json!(metadata));
        SpanOp::Insert(row)
    }
}

#[derive(Deserialize, Serialize)]
struct Response {
    role: Role,
    // Native messages can include structured blocks as well as text.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::agents::schema::deserialize_present"
    )]
    content: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    refusal: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    policy_category: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    explanation: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Role {
    Assistant,
    Reasoning,
}

impl Response {
    fn message(role: Role, content: Value) -> Self {
        Self {
            role,
            content: Some(content),
            refusal: None,
            policy_category: None,
            explanation: None,
        }
    }
}

impl GitHubAgenticWorkflowsTranslator {
    fn root_row(&self) -> SpanRow {
        SpanRow {
            span_id: self.root.clone(),
            root_span_id: self.root.clone(),
            name: "GitHub Agentic Workflows session".into(),
            span_type: SpanType::Task,
            ..Default::default()
        }
    }

    fn start(&mut self, start: SessionStart) -> Vec<SpanOp> {
        if self.started {
            return Vec::new();
        }
        self.started = true;
        self.start_ms = start.start_ms;
        let mut metadata = serde_json::Map::new();
        for (key, value) in [
            ("session_id", start.native_session_id.as_deref()),
            ("engine", start.info.source_engine.as_deref()),
            ("agent_version", start.info.version()),
            ("model", start.info.model.as_deref()),
            ("provider", start.info.provider.as_deref()),
            ("cwd", start.info.cwd.as_deref()),
        ] {
            if let Some(value) = value {
                metadata.insert(key.into(), value.into());
            }
        }
        Vec::from([SpanOp::Insert(SpanRow {
            start_ms: start.start_ms,
            metadata: Some(Value::Object(metadata)),
            ..self.root_row()
        })])
    }

    fn start_turn(
        &mut self,
        position: usize,
        timestamp: Option<i64>,
        prompt: Value,
        ops: &mut Vec<SpanOp>,
    ) {
        self.close_turn(ops);
        let id = ids::span_id(&self.namespace, &format!("turn:{position}"));
        ops.push(SpanOp::Insert(SpanRow {
            span_id: id.clone(),
            root_span_id: self.root.clone(),
            parent_span_ids: vec![self.root.clone()],
            name: "Turn".into(),
            span_type: SpanType::Task,
            start_ms: timestamp,
            input: Some(prompt.clone()),
            is_turn: true,
            ..Default::default()
        }));
        self.turn = Some(Turn {
            id,
            last_ms: timestamp,
        });
        if !self.first_prompt_seen {
            self.first_prompt_seen = true;
            ops.push(SpanOp::Merge(SpanRow {
                input: Some(prompt),
                ..self.root_row()
            }));
        }
    }

    fn close_turn(&mut self, ops: &mut Vec<SpanOp>) {
        if let Some(turn) = self.turn.take() {
            let output = self.output_value();
            self.output.clear();
            ops.push(SpanOp::Merge(SpanRow {
                span_id: turn.id,
                root_span_id: self.root.clone(),
                parent_span_ids: vec![self.root.clone()],
                name: "Turn".into(),
                span_type: SpanType::Task,
                end_ms: turn.last_ms,
                output,
                ..Default::default()
            }));
        }
    }

    fn output_value(&self) -> Option<Value> {
        (!self.output.is_empty()).then(|| json!(self.output))
    }

    fn parent(&self, scope: &Scope) -> SpanParent {
        if let Some(id) = scope
            .parent_tool()
            .and_then(|call| self.launcher_span_id(call))
        {
            if let Some(tool) = self.tools.get(id) {
                return SpanParent {
                    span_id: id.to_owned(),
                    turn_span_id: tool.parent.turn_span_id.clone(),
                };
            }
        }
        match &self.turn {
            Some(turn) => SpanParent {
                span_id: turn.id.clone(),
                turn_span_id: Some(turn.id.clone()),
            },
            None => SpanParent {
                span_id: self.root.clone(),
                turn_span_id: None,
            },
        }
    }

    fn launcher_span_id(&self, call: &str) -> Option<&str> {
        match self.tool_launchers.get(call) {
            Some(launcher) => launcher.as_deref(),
            // Checkpoints from before the launcher index used scoped aliases.
            None => self
                .tool_events
                .get(&tool_key(None, call))
                .map(String::as_str),
        }
    }

    fn remember_tool_call(&mut self, call: &str, key: String, span_id: &str) {
        self.tool_events.insert(key, span_id.to_owned());
        match self.tool_launchers.entry(call.to_owned()) {
            Entry::Vacant(entry) => {
                let unique = self
                    .tool_events
                    .get(&tool_key(None, call))
                    .is_none_or(|root| root == span_id);
                entry.insert(unique.then(|| span_id.to_owned()));
            }
            Entry::Occupied(mut entry) if entry.get().as_deref() != Some(span_id) => {
                entry.insert(None);
            }
            Entry::Occupied(_) => {}
        }
    }

    fn tool_span_id(&self, key: Option<&str>, position: usize) -> String {
        match key {
            Some(key) => ids::span_id(&self.namespace, key),
            None => ids::span_id(&self.namespace, &format!("tool-event:{position}")),
        }
    }

    fn tool_start(&mut self, fields: &ObservationFields, mut start: ToolStart) {
        let key = start
            .tool_call_id
            .as_deref()
            .map(|id| tool_key(fields.scope.parent_tool(), id));
        let id = key
            .as_ref()
            .and_then(|key| self.tool_events.get(key))
            .cloned()
            .unwrap_or_else(|| self.tool_span_id(key.as_deref(), fields.position));
        if self
            .tools
            .get(&id)
            .is_some_and(|tool| tool.pending.is_none())
        {
            return;
        }
        let parent = self.parent(&fields.scope);
        if let Some((call, key)) = start.tool_call_id.as_deref().zip(key) {
            self.remember_tool_call(call, key, &id);
        }
        if let Some(native_id) = &fields.id {
            self.tool_events
                .insert(event_key(&fields.scope, native_id), id.clone());
        }
        self.tools.entry(id).or_insert_with(|| {
            let parameters = start.parameters.take();
            start.input = start.input.or(parameters);
            ToolState {
                parent,
                pending: Some(Box::new(PendingTool {
                    start_ms: fields.timestamp_ms,
                    start,
                })),
            }
        });
    }

    fn tool_complete(
        &mut self,
        fields: &ObservationFields,
        completion: ToolComplete,
    ) -> Option<SpanOp> {
        let key = completion
            .tool_call_id
            .as_deref()
            .map(|id| tool_key(fields.scope.parent_tool(), id));
        let parent = fields
            .parent_id
            .as_deref()
            .and_then(|id| self.tool_events.get(&event_key(&fields.scope, id)));
        let id = key
            .as_ref()
            .and_then(|key| self.tool_events.get(key))
            .or_else(|| {
                parent.filter(|parent| {
                    key.is_none()
                        || self
                            .tools
                            .get(*parent)
                            .and_then(|tool| tool.pending.as_deref())
                            .is_some_and(|pending| pending.start.tool_call_id.is_none())
                })
            })
            .cloned()
            .unwrap_or_else(|| self.tool_span_id(key.as_deref(), fields.position));

        let fallback_parent = self.parent(&fields.scope);
        let (parent, pending) = match self.tools.entry(id.clone()) {
            Entry::Occupied(entry) => {
                let tool = entry.into_mut();
                (tool.parent.clone(), *tool.pending.take()?)
            }
            Entry::Vacant(entry) => {
                entry.insert(ToolState {
                    parent: fallback_parent.clone(),
                    pending: None,
                });
                (fallback_parent, PendingTool::default())
            }
        };
        if let Some((call, key)) = completion.tool_call_id.as_deref().zip(key) {
            self.remember_tool_call(call, key, &id);
        }
        let row = parent.child_row(&self.root, id, SpanType::Tool);
        Some(pending.insert(row, Some((completion, fields.timestamp_ms))))
    }

    fn inference(
        &mut self,
        scope: &Scope,
        timestamp: Option<i64>,
        event: Inference,
    ) -> Option<SpanOp> {
        let key = format!(
            "inference:{:?}",
            (&event.agent_id, &event.conversation_id, &event.call_id)
        );
        if !self.calls.insert(key.clone()) {
            return None;
        }
        let mut row = self.parent(scope).child_row(
            &self.root,
            ids::span_id(&self.namespace, &key),
            SpanType::Llm,
        );
        row.name = event.model.clone().unwrap_or_else(|| "Model call".into());
        row.end_ms = timestamp;
        row.start_ms = timestamp
            .zip(event.duration_ms.and_then(milliseconds))
            .and_then(|(end, duration)| end.checked_sub(duration));
        let mut usage = Usage::default();
        usage.observe(event.usage);
        let metrics = usage.metrics();
        row.metrics = (!metrics.is_empty()).then(|| json!(metrics));
        row.error = (event.status == "failed").then(|| "Model call failed".into());
        let mut metadata = serde_json::Map::from_iter([
            ("call_id".into(), json!(event.call_id)),
            ("purpose".into(), json!(event.purpose)),
        ]);
        if let Some(model) = event.model {
            metadata.insert("model".into(), json!(model));
        }
        if let Some(provider) = event.provider {
            metadata.insert("provider".into(), json!(provider));
        }
        row.metadata = Some(Value::Object(metadata));
        Some(SpanOp::Insert(row))
    }

    fn session_result(&mut self, result: SessionResult) {
        if let Some(usage) = result.usage {
            self.usage.observe(usage);
        }
        self.num_turns = result.num_turns.or(self.num_turns);
        self.duration_ms = result
            .duration_ms
            .and_then(milliseconds)
            .or(self.duration_ms);
        self.cost = result
            .total_cost_usd
            .filter(|cost| cost.is_finite() && *cost >= 0.0)
            .or(self.cost);
        self.status = if result.is_error == Some(true) || result.snake_is_error == Some(true) {
            Some("error".into())
        } else {
            result.status.or(self.status.take())
        };
        self.errors.extend(
            result
                .errors
                .into_iter()
                .flatten()
                .filter_map(nonempty_error),
        );
        if let Some(result) = result.result {
            let already_present = self.output.iter().any(|message| {
                matches!(message.role, Role::Assistant)
                    && message.content.as_ref().and_then(Value::as_str) == Some(result.as_str())
            });
            if !already_present {
                self.output
                    .push(Response::message(Role::Assistant, Value::String(result)));
            }
        }
    }
}

impl AgentTranslator for GitHubAgenticWorkflowsTranslator {
    fn handle(&mut self, envelope: &Envelope, _: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        if envelope.event == "SessionStart" {
            return Ok(self.start(SessionStart::deserialize(&envelope.payload)?));
        }
        anyhow::ensure!(
            self.started,
            "GitHub Agentic Workflows observation before session start"
        );
        let Observation { fields, event } = Observation::deserialize(&envelope.payload)?;
        let timestamp = fields.timestamp_ms;
        let main = fields.scope.parent_tool().is_none();
        self.last_ms = self.last_ms.max(timestamp);
        let mut ops = Vec::new();
        if !matches!(event, Event::User(_) | Event::Init(_) | Event::Execution(_)) {
            if let Some(turn) = self.turn.as_mut() {
                turn.last_ms = turn.last_ms.max(timestamp);
            }
        }
        match event {
            Event::User(message) if main => {
                if let Some(prompt) = message.content {
                    self.start_turn(fields.position, timestamp, prompt, &mut ops);
                }
            }
            Event::Assistant(message) if main => {
                if let Some(content) = message.content {
                    self.output
                        .push(Response::message(Role::Assistant, content));
                }
            }
            Event::Reasoning(message) if main => {
                if let Some(content) = message.content {
                    self.output
                        .push(Response::message(Role::Reasoning, content));
                }
            }
            Event::Refusal(refusal) if main => self.output.push(Response {
                role: Role::Assistant,
                content: refusal.message.content,
                refusal: Some(refusal.reason),
                policy_category: refusal.policy_category,
                explanation: refusal.explanation,
            }),
            Event::ToolStart(start) => self.tool_start(&fields, start),
            Event::ToolComplete(complete) => ops.extend(self.tool_complete(&fields, complete)),
            Event::Inference(inference) => {
                ops.extend(self.inference(&fields.scope, timestamp, inference))
            }
            Event::Result(result) if main => self.session_result(result),
            Event::Error(error)
                if main
                    && error
                        .severity
                        .as_deref()
                        .is_none_or(|severity| severity == "error") =>
            {
                self.errors.extend(
                    error
                        .error
                        .and_then(nonempty_error)
                        .or(error.message)
                        .or(error.error_type),
                );
            }
            Event::Execution(execution) if main => {
                self.exit_code = execution.exit_code.or(self.exit_code)
            }
            _ => {}
        }
        Ok(ops)
    }

    fn finalize(&mut self, _: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        if !self.started || self.finished {
            return Ok(Vec::new());
        }
        self.finished = true;
        let output = self.output_value();
        let mut ops = Vec::new();
        self.close_turn(&mut ops);
        for (id, tool) in std::mem::take(&mut self.tools) {
            if let Some(pending) = tool.pending {
                let row = tool.parent.child_row(&self.root, id, SpanType::Tool);
                ops.push(pending.insert(row, None));
            }
        }
        let mut row = self.root_row();
        row.end_ms = self.last_ms.max(
            self.start_ms
                .zip(self.duration_ms)
                .and_then(|(start, duration)| start.checked_add(duration)),
        );
        row.output = output;
        let metrics = self.usage.metrics();
        row.metrics = (!metrics.is_empty()).then(|| json!(metrics));
        let mut metadata = serde_json::Map::new();
        if let Some(turns) = self.num_turns {
            metadata.insert("num_turns".into(), json!(turns));
        }
        if let Some(code) = self.exit_code {
            metadata.insert("exit_code".into(), json!(code));
        }
        if let Some(duration) = self.duration_ms {
            metadata.insert("duration_ms".into(), json!(duration));
        }
        if let Some(cost) = self.cost {
            metadata.insert("total_cost_usd".into(), json!(cost));
        }
        if let Some(status) = &self.status {
            metadata.insert("status".into(), json!(status));
        }
        row.metadata = (!metadata.is_empty()).then_some(Value::Object(metadata));
        row.error = if self.errors.is_empty() {
            self.exit_code
                .filter(|code| *code != 0)
                .map(|code| format!("Agent exited with code {code}"))
                .or_else(|| {
                    self.status
                        .as_deref()
                        .filter(|status| {
                            matches!(*status, "error" | "failed" | "cancelled" | "canceled")
                                || status.starts_with("error_")
                        })
                        .map(|status| format!("Agent session {status}"))
                })
        } else {
            Some(self.errors.join("\n"))
        };
        ops.push(SpanOp::Merge(row));
        Ok(ops)
    }
}

fn tool_key(caller: Option<&str>, call: &str) -> String {
    format!("tool:{:?}", (caller, call))
}

fn event_key(scope: &Scope, id: &str) -> String {
    format!("event:{:?}", (scope.parent_tool(), id))
}

fn nonempty_error(error: Value) -> Option<String> {
    if error.is_null() {
        return None;
    }
    let error = error_text(error);
    (!error.is_empty()).then_some(error)
}

fn error_text(error: Value) -> String {
    match error {
        Value::String(text) => text,
        value => value.to_string(),
    }
}
