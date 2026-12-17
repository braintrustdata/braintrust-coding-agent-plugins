//! Pi coding-agent translator. Pi forwards native extension callbacks and this
//! state machine owns all span construction and recovery.

mod assistant_message;
mod compaction;
mod event;
use assistant_message::AssistantMessage;
use compaction::*;
use event::*;

use super::git::GitMetadataCache;
use super::tool::{
    error_text, explicit_skill_metadata, skill_file_load, with_tool_approval, without_nulls,
    SkillLoad, ToolApproval,
};
use super::{
    local_username, AgentTranslator, SessionCtx, SpanOp, SpanRow, SpanType, TranslatorFactory,
};
use crate::agents::request::RequestConfig;
use crate::ids;
use crate::wire::Envelope;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::Arc;

impl TranslatorFactory for crate::agents::Pi {
    fn create(&self, session_id: &str) -> Box<dyn AgentTranslator> {
        Box::new(PiTranslator {
            session_id: session_id.into(),
            root_span_id: ids::span_id(session_id, "root"),
            effective_root_span_id: String::new(),
            external_parent: None,
            opened: false,
            legacy_root_adopted: false,
            root_model: None,
            root_cwd: None,
            root_name: None,
            native_session_id: None,
            turn: None,
            input_skill_request: None,
            turn_output: None,
            last_turn_output: None,
            turn_seq: 0,
            llm_seq: 0,
            total_tools: 0,
            pending_llms: Vec::new(),
            conversation: Default::default(),
            tools: HashMap::new(),
            compaction: None,
            active_compaction_message: None,
            branch_summary: None,
            last_ts: 0,
            thinking_level: None,
            turn_retired: false,
            git: GitMetadataCache::shared(),
        })
    }
}

/// Prefix of the root span's name until Pi names the session. The native
/// session id follows it so unnamed sessions stay distinguishable.
const DEFAULT_ROOT_NAME: &str = "Pi";

fn decode<T: DeserializeOwned>(value: &Value) -> Option<T> {
    serde_json::from_value(value.clone()).ok()
}
#[derive(Serialize, Deserialize)]
struct PendingLlm {
    start_ms: i64,
    input: super::Messages,
    first_token_ms: Option<i64>,
    request_config: RequestConfig,
    selected_model: Option<SelectedModel>,
}
#[derive(Clone, Serialize, Deserialize)]
struct ToolStart {
    start_ms: i64,
    name: String,
    args: Value,
    parent_call: Option<String>,
}
#[derive(Serialize, Deserialize)]
struct PiTranslator {
    session_id: String,
    root_span_id: String,
    effective_root_span_id: String,
    external_parent: Option<String>,
    opened: bool,
    // A legacy state file remains available after migration, so its counters
    // are initialization input only. Later reopen/replay events must retain
    // the daemon's accumulated counters and deterministic turn sequence.
    legacy_root_adopted: bool,
    root_model: Option<String>,
    root_cwd: Option<String>,
    /// The session name last applied to the root span; `None` while it keeps
    /// the default name.
    #[serde(default)]
    root_name: Option<String>,
    /// Pi's own session id, shown in the default root name.
    #[serde(default)]
    native_session_id: Option<String>,
    /// The open turn's span id and the skills its prompt explicitly requested.
    turn: Option<(String, Vec<String>)>,
    #[serde(default)]
    input_skill_request: Option<String>,
    turn_output: Option<Value>,
    last_turn_output: Option<Value>,
    turn_seq: u32,
    llm_seq: u32,
    total_tools: u32,
    pending_llms: Vec<PendingLlm>,
    /// The latest context, shared with the next request that extends it.
    #[serde(skip)]
    conversation: super::Messages,
    tools: HashMap<String, ToolStart>,
    compaction: Option<(String, i64, Value)>,
    active_compaction_message: Option<Value>,
    branch_summary: Option<(String, i64, Value)>,
    last_ts: i64,
    thinking_level: Option<String>,
    /// Retirement saved the open turn before its defensive finalize recorded
    /// an interruption error. A native completion after resume clears it.
    #[serde(default)]
    turn_retired: bool,
    #[serde(skip, default = "GitMetadataCache::shared")]
    git: Arc<GitMetadataCache>,
}

impl AgentTranslator for PiTranslator {
    fn handle(&mut self, envelope: &Envelope, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        self.last_ts = self.last_ts.max(envelope.ts_ms);
        let event = envelope.payload.get("event").unwrap_or(&envelope.payload);
        // Record the id before opening the root: an adopted legacy root
        // returns early but still restores this default when a name clears.
        if let Some(id) = SessionIdentity::deserialize(&envelope.payload)
            .ok()
            .and_then(|identity| identity.native_session_id)
            .filter(|id| !id.is_empty())
        {
            self.native_session_id = Some(id);
        }
        let mut ops = self.ensure_root(envelope, ctx);
        if let Some(cwd) = envelope.payload.get("cwd").and_then(Value::as_str) {
            self.root_cwd = Some(cwd.to_string());
        }
        match envelope.event.as_str() {
            "session_start" => {
                if let Some(StartPayload {
                    session_name: Some(name),
                }) = decode(&envelope.payload)
                {
                    ops.extend(self.rename_root(name));
                }
            }
            "session_info_changed" => {
                if let Some(event) = decode::<SessionInfoChanged>(event) {
                    ops.extend(self.rename_root(event.name));
                }
            }
            "input" => {
                #[derive(Deserialize)]
                struct InputEvent<'a> {
                    text: &'a str,
                }
                self.input_skill_request = InputEvent::deserialize(event)
                    .ok()
                    .and_then(|input| explicit_skill(input.text))
                    .map(str::to_owned);
            }
            "before_agent_start" => {
                if let Some(event) = decode(event) {
                    ops.extend(self.start_turn(event, envelope.ts_ms));
                }
            }
            "context" => {
                if let Some(event) = decode(event) {
                    let selected = envelope
                        .payload
                        .get("model")
                        .and_then(decode::<SelectedModel>);
                    if let Some(model) = &selected {
                        self.root_model = Some(format!("{}/{}", model.provider, model.id));
                    }
                    self.capture_context(event, selected, envelope.ts_ms);
                }
            }
            "before_provider_request" => {
                if let Some(call) = self.pending_llms.last_mut() {
                    call.request_config = serde_json::from_value(Value::Object(request_config(
                        event.get("payload").unwrap_or(&Value::Null),
                    )))?;
                }
            }
            "message_update" => {
                if let Some(event) = decode(event) {
                    self.streaming_update(event, envelope.ts_ms);
                }
            }
            "thinking_level_select" => {
                if let Some(event) = decode::<ThinkingLevel>(event) {
                    self.thinking_level = event.level;
                }
            }
            "message_end" => ops.extend(self.message_end(event, envelope.ts_ms)),
            "tool_execution_start" => {
                if let Some(event) = decode(event) {
                    ops.extend(self.tool_start(event, envelope.ts_ms));
                }
            }
            "tool_execution_end" => {
                if let Some(event) = decode(event) {
                    ops.extend(self.tool_end(event, envelope.ts_ms));
                }
            }
            "agent_end" if decode::<AgentEnd>(event).is_none_or(|event| !event.will_retry) => {
                ops.extend(self.complete_turn(envelope.ts_ms));
            }
            "session_before_compact" => {
                if let Some(event) = decode::<BeforeCompact>(event) {
                    self.compaction = Some((
                        ids::span_id(&self.session_id, &format!("compaction:{}", envelope.ts_ms)),
                        envelope.ts_ms,
                        event.input(),
                    ));
                }
            }
            "session_compact" => {
                if let Some(typed) = decode::<SessionCompact>(event) {
                    self.active_compaction_message = typed.summary_message();
                }
                ops.extend(self.finish_special("Compaction", true, event, envelope.ts_ms))
            }
            "session_before_tree" => {
                if let Some(event) = decode::<BeforeTree>(event) {
                    if event.wants_summary() {
                        self.branch_summary = Some((
                            ids::span_id(
                                &self.session_id,
                                &format!("branch-summary:{}", envelope.ts_ms),
                            ),
                            envelope.ts_ms,
                            event.input(),
                        ));
                    }
                }
            }
            "session_tree" => {
                // Tree navigation can select a branch with a different (or no)
                // active compaction. The next native context event is
                // authoritative for that branch.
                self.active_compaction_message = None;
                if decode::<SessionTree>(event)
                    .and_then(|event| event.summary_entry)
                    .is_some()
                    || self.branch_summary.is_some()
                {
                    ops.extend(self.finish_special("Branch Summary", false, event, envelope.ts_ms))
                }
            }
            "session_shutdown" => {
                ops.extend(self.close_turn(envelope.ts_ms, None));
                ops.push(self.close_root(envelope.ts_ms));
            }
            _ => {}
        }
        if let Some(update) = self.root_context_update() {
            ops.push(update);
        }
        let cwd = envelope.payload.get("cwd").and_then(Value::as_str);
        self.git.enrich_rows(cwd, &mut ops);
        Ok(ops)
    }

    fn prepare_retirement(&mut self) {
        self.turn_retired = self.turn.is_some();
    }

    fn finalize(&mut self, _ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        let error = "Interrupted before completion";
        let mut ops = self.close_dangling(self.last_ts, error);
        ops.extend(self.close_turn(self.last_ts, Some(error.into())));
        if self.opened {
            ops.push(self.close_root(self.last_ts));
        }
        Ok(ops)
    }
}

impl PiTranslator {
    fn close_dangling(&mut self, ts: i64, error: &str) -> Vec<SpanOp> {
        let Some((turn, _)) = &self.turn else {
            self.pending_llms.clear();
            self.tools.clear();
            return Vec::new();
        };
        let mut ops = Vec::new();
        for pending in self.pending_llms.drain(..) {
            self.llm_seq += 1;
            ops.push(SpanOp::Insert(SpanRow {
                span_id: ids::span_id(
                    &self.session_id,
                    &format!("llm:{}:{}", self.turn_seq, self.llm_seq),
                ),
                root_span_id: self.effective_root_span_id.clone(),
                parent_span_ids: vec![turn.clone()],
                turn_span_id: Some(turn.clone()),
                name: "llm".into(),
                span_type: SpanType::Llm,
                start_ms: Some(pending.start_ms),
                end_ms: Some(ts),
                message_history: Some(super::Exchange::new(pending.input)),
                metadata: (!pending.request_config.is_empty())
                    .then(|| json!(pending.request_config)),
                error: Some(error.into()),
                ..Default::default()
            }));
        }
        for (call, tool) in std::mem::take(&mut self.tools) {
            self.total_tools += 1;
            ops.push(SpanOp::Insert(SpanRow {
                span_id: self.tool_span_id(&call),
                root_span_id: self.effective_root_span_id.clone(),
                parent_span_ids: vec![self.tool_parent(turn, tool.parent_call.as_deref())],
                turn_span_id: Some(turn.clone()),
                name: tool.name.clone(),
                span_type: SpanType::Tool,
                start_ms: Some(tool.start_ms),
                end_ms: Some(ts),
                input: Some(tool.args),
                metadata: Some(tool_metadata(
                    &tool.name,
                    &call,
                    tool.parent_call.as_deref(),
                    json!({}),
                )),
                error: Some(error.into()),
                ..Default::default()
            }));
        }
        ops
    }

    fn ensure_root(&mut self, envelope: &Envelope, ctx: &SessionCtx) -> Vec<SpanOp> {
        if self.opened {
            return Vec::new();
        }
        self.opened = true;
        if self.legacy_root_adopted {
            return Vec::new();
        }
        if let Some(legacy) = legacy_continuation(&envelope.payload) {
            self.root_span_id = legacy.root_span_id;
            self.effective_root_span_id = legacy.trace_root_span_id;
            self.external_parent = legacy.parent_span_id;
            self.turn_seq = legacy.total_turns;
            self.total_tools = legacy.total_tool_calls;
            self.legacy_root_adopted = true;
            // The legacy extension already created this root. Re-emitting an
            // insert could replace its metadata and attachment, so only emit
            // descendants and terminal aggregate merges from this point on.
            return Vec::new();
        }
        self.external_parent = None;
        self.effective_root_span_id = self.root_span_id.clone();
        let mut metadata = serde_json::Map::new();
        metadata.insert("session_id".into(), json!(ctx.session_id));
        metadata.insert("source".into(), json!("pi"));
        metadata.insert("_bt_defer_root".into(), json!(true));
        metadata.insert("username".into(), json!(local_username()));
        if let Some(cwd) = envelope.payload.get("cwd").and_then(Value::as_str) {
            self.root_cwd = Some(cwd.to_string());
            metadata.insert("cwd".into(), json!(cwd));
        }
        if let Some(model) = envelope
            .payload
            .get("model")
            .and_then(decode::<SelectedModel>)
        {
            let model = format!("{}/{}", model.provider, model.id);
            self.root_model = Some(model.clone());
            metadata.insert("model".into(), json!(model));
        }
        metadata.insert("pi_version".into(), json!(envelope.source_version));
        if let Some(host_name) = envelope
            .payload
            .get("host_name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
        {
            metadata.insert("host_name".into(), json!(host_name));
        }
        metadata.insert(
            "extension_version".into(),
            envelope
                .payload
                .get("extension_version")
                .cloned()
                .unwrap_or(Value::Null),
        );
        metadata.insert(
            "native_session_id".into(),
            envelope
                .payload
                .get("native_session_id")
                .cloned()
                .unwrap_or(Value::Null),
        );
        metadata.insert(
            "session_file".into(),
            envelope
                .payload
                .get("session_file")
                .cloned()
                .unwrap_or(Value::Null),
        );
        vec![SpanOp::Insert(SpanRow {
            span_id: self.root_span_id.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: self.external_parent.clone().into_iter().collect(),
            name: self.root_display_name(),
            span_type: SpanType::Task,
            start_ms: Some(envelope.ts_ms),
            metadata: Some(Value::Object(metadata)),
            tags: None,
            ..Default::default()
        })]
    }

    /// The session's name, or `Pi: <native session id>` while it has none.
    fn root_display_name(&self) -> String {
        match (&self.root_name, &self.native_session_id) {
            (Some(name), _) => name.clone(),
            (None, Some(id)) => format!("{DEFAULT_ROOT_NAME}: {id}"),
            (None, None) => DEFAULT_ROOT_NAME.into(),
        }
    }

    /// Applies the session's current name to the root span. Every source (a
    /// startup name, `/name`, `pi.setSessionName()`, an RPC client) reports
    /// the same current name, so the latest one wins; clearing it restores the
    /// default root name.
    fn rename_root(&mut self, name: Option<String>) -> Option<SpanOp> {
        let name = name
            .map(|name| name.trim().to_string())
            .filter(|name| !name.is_empty());
        if name == self.root_name {
            return None;
        }
        self.root_name = name;
        Some(SpanOp::Merge(SpanRow {
            span_id: self.root_span_id.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: self.external_parent.clone().into_iter().collect(),
            name: self.root_display_name(),
            ..Default::default()
        }))
    }

    fn root_context_update(&self) -> Option<SpanOp> {
        if !self.opened
            || self.legacy_root_adopted
            || (self.root_model.is_none() && self.root_cwd.is_none())
        {
            return None;
        }
        let mut metadata = Map::new();
        if let Some(model) = &self.root_model {
            metadata.insert("model".into(), json!(model));
        }
        if let Some(cwd) = &self.root_cwd {
            metadata.insert("cwd".into(), json!(cwd));
        }
        Some(SpanOp::Merge(SpanRow {
            span_id: self.root_span_id.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: self.external_parent.clone().into_iter().collect(),
            input: Some(json!({"model": self.root_model, "cwd": self.root_cwd})),
            metadata: Some(Value::Object(metadata)),
            ..Default::default()
        }))
    }

    fn start_turn(&mut self, event: BeforeAgentStart, ts: i64) -> Vec<SpanOp> {
        let mut ops = self.close_turn(ts, None);
        self.turn_seq += 1;
        self.llm_seq = 0;
        self.pending_llms.clear();
        self.tools.clear();
        let id = ids::span_id(&self.session_id, &format!("turn:{}", self.turn_seq));
        let input = event.prompt.or(event.message).unwrap_or(Value::Null);
        let raw_request = self.input_skill_request.take();
        let skill = input.as_str().and_then(|text| {
            explicit_skill(text).or_else(|| {
                let (name, rest) = text
                    .strip_prefix("<skill name=\"")?
                    .split_once("\" location=\"")?;
                let (location, body) = rest.split_once("\">\n")?;
                (!location.is_empty()
                    && body.contains("\n</skill>")
                    && raw_request.as_deref() == Some(name))
                .then_some(name)
            })
        });
        let skills = skill.map(str::to_owned).into_iter().collect::<Vec<_>>();
        let images = event.images.unwrap_or_default();
        let input = if images.is_empty() {
            input
        } else {
            let mut content = match input {
                Value::String(text) if text.is_empty() => Vec::new(),
                Value::String(text) => vec![json!({"type":"text","text":text})],
                Value::Array(parts) => parts,
                Value::Null => Vec::new(),
                other => vec![other],
            };
            content.extend(images.into_iter().map(|image| {
                json!({"type":"image_url","image_url":{"url":format!(
                    "data:{};base64,{}", image.mime_type, image.data
                )}})
            }));
            Value::Array(content)
        };
        let mut metadata = without_nulls(json!({
            "turn_number": self.turn_seq,
            "thinking_level": self.thinking_level,
        }));
        if let Some(Value::Object(fields)) = explicit_skill_metadata(&skills) {
            if let Some(metadata) = metadata.as_object_mut() {
                metadata.extend(fields);
            }
        }
        self.turn = Some((id.clone(), skills));
        ops.push(SpanOp::Insert(SpanRow {
            span_id: id.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: vec![self.root_span_id.clone()],
            name: format!("Turn {}", self.turn_seq),
            span_type: SpanType::Task,
            is_turn: true,
            start_ms: Some(ts),
            input: Some(input),
            metadata: Some(metadata),
            turn_span_id: Some(id),
            ..Default::default()
        }));
        ops
    }
    fn capture_context(
        &mut self,
        event: ContextEvent,
        selected_model: Option<SelectedModel>,
        ts: i64,
    ) {
        let mut messages = event.messages;
        let native_compaction = messages.iter().position(|message| {
            message.get("role").and_then(Value::as_str) == Some("compactionSummary")
        });
        match native_compaction {
            Some(0) => self.active_compaction_message = messages.first().cloned(),
            Some(index) => {
                let message = messages.remove(index);
                self.active_compaction_message = Some(message.clone());
                messages.insert(0, message);
            }
            None => {
                if let Some(compaction) = &self.active_compaction_message {
                    messages.insert(0, compaction.clone());
                }
            }
        }
        self.conversation.extend_from(messages);
        let input = self.conversation.clone();
        self.pending_llms.push(PendingLlm {
            start_ms: ts,
            input,
            first_token_ms: None,
            request_config: RequestConfig::default(),
            selected_model,
        });
    }
    fn streaming_update(&mut self, event: MessageUpdate, ts: i64) {
        if let Some(call) = self.pending_llms.last_mut() {
            let kind = event
                .assistant_message_event
                .and_then(|event| event.kind)
                .or(event.kind);
            let kind = kind.as_deref().unwrap_or("");
            if matches!(kind, "text_delta" | "thinking_delta" | "text" | "thinking")
                && call.first_token_ms.is_none()
            {
                call.first_token_ms = Some(ts)
            }
        }
    }
    fn message_end(&mut self, event: &Value, ts: i64) -> Vec<SpanOp> {
        let message = event.get("message").unwrap_or(event);
        let Some(message) = decode::<AssistantMessage>(message) else {
            return vec![];
        };
        if message.role.as_deref() != Some("assistant") {
            return vec![];
        };
        let Some((turn, _)) = &self.turn else {
            return vec![];
        };
        self.llm_seq += 1;
        let pending = if self.pending_llms.is_empty() {
            PendingLlm {
                start_ms: ts,
                input: Default::default(),
                first_token_ms: None,
                request_config: RequestConfig::default(),
                selected_model: None,
            }
        } else {
            self.pending_llms.remove(0)
        };
        let model = message.response_model();
        let usage = &message.usage;
        let prompt = usage.input + usage.cache_read + usage.cache_write;
        let completion = usage.output;
        let total = usage.total_tokens.unwrap_or(prompt + completion);
        let output = message.normalized();
        let failed = matches!(message.stop_reason.as_deref(), Some("error" | "aborted"));
        let error = failed.then(|| message.error_message.clone()).flatten();
        if failed {
            // A prior assistant message may be a tool-call continuation. If
            // the terminal response fails, none of this turn is a completed
            // session outcome.
            self.turn_output = None;
        } else {
            self.turn_output = Some(output.clone());
        }
        let ttft = pending
            .first_token_ms
            .map(|first| (first - pending.start_ms) as f64 / 1000.0);
        // Only a virtual selection differs from the physical model that answered.
        let selected_model = pending
            .selected_model
            .filter(|selected| !message.matches_model(&selected.provider, &selected.id))
            .map(|selected| format!("{}/{}", selected.provider, selected.id));
        let mut metadata = json!(pending.request_config);
        if let (Value::Object(metadata), Value::Object(fields)) = (
            &mut metadata,
            without_nulls(json!({
                "model": model,
                "provider": message.provider,
                "api": message.api,
                "stop_reason": message.stop_reason,
                "thinking_level": message.thinking_level.as_ref().or(self.thinking_level.as_ref()),
                "provider_thinking_level": message.provider_thinking_level,
                "selected_model": selected_model,
                "response_id": message.response_id,
            })),
        ) {
            metadata.extend(fields);
        }
        // Pi prices unknown models at zero, which would override the backend's
        // registry pricing, so only a positive Pi estimate is recorded.
        let cost = usage
            .cost
            .as_ref()
            .and_then(|cost| cost.total)
            .filter(|total| total.is_finite() && *total > 0.0);
        vec![SpanOp::Insert(SpanRow {
            span_id: ids::span_id(
                &self.session_id,
                &format!("llm:{}:{}", self.turn_seq, self.llm_seq),
            ),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: vec![turn.clone()],
            turn_span_id: Some(turn.clone()),
            name: model.clone().unwrap_or_else(|| "llm".into()),
            span_type: SpanType::Llm,
            start_ms: Some(pending.start_ms),
            end_ms: Some(ts),
            message_history: Some(super::Exchange::new(pending.input)),
            output: Some(json!([output])),
            metadata: Some(metadata),
            metrics: Some(without_nulls(json!({
                "prompt_tokens": prompt,
                "completion_tokens": completion,
                "completion_reasoning_tokens": usage.reasoning,
                "tokens": total,
                "prompt_cached_tokens": usage.cache_read,
                "prompt_cache_creation_tokens": usage.cache_write,
                "prompt_cache_creation_5m_tokens": usage
                    .cache_write1h
                    .map(|long| (usage.cache_write - long).max(0)),
                "prompt_cache_creation_1h_tokens": usage.cache_write1h,
                "time_to_first_token": ttft,
                "estimated_cost": cost,
            }))),
            error,
            ..Default::default()
        })]
    }
    /// Tool span ids are deterministic per turn, so a nested call can name its
    /// calling tool's span without the translator retaining it.
    fn tool_span_id(&self, call: &str) -> String {
        ids::span_id(&self.session_id, &format!("tool:{}:{call}", self.turn_seq))
    }
    fn tool_parent(&self, turn: &str, parent_call: Option<&str>) -> String {
        parent_call.map_or_else(|| turn.to_owned(), |call| self.tool_span_id(call))
    }
    fn tool_start(&mut self, event: ToolExecutionStart, ts: i64) -> Vec<SpanOp> {
        let id = event.tool_call_id;
        let Some((turn, _)) = &self.turn else {
            return vec![];
        };
        let name = event.tool_name.unwrap_or_else(|| "tool".into());
        let args = event.args;
        if self.tools.contains_key(&id) {
            return vec![];
        }
        let parent = self.tool_parent(turn, event.parent_tool_call_id.as_deref());
        self.tools.insert(
            id.clone(),
            ToolStart {
                start_ms: ts,
                name: name.clone(),
                args: args.clone(),
                parent_call: event.parent_tool_call_id.clone(),
            },
        );
        vec![SpanOp::Insert(SpanRow {
            span_id: self.tool_span_id(&id),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: vec![parent],
            turn_span_id: Some(turn.clone()),
            name: name.clone(),
            span_type: SpanType::Tool,
            start_ms: Some(ts),
            input: Some(args),
            metadata: Some(tool_metadata(
                &name,
                &id,
                event.parent_tool_call_id.as_deref(),
                json!({}),
            )),
            ..Default::default()
        })]
    }
    fn tool_end(&mut self, event: ToolExecutionEnd, ts: i64) -> Vec<SpanOp> {
        let Some((turn, requested_skills)) = &self.turn else {
            return vec![];
        };
        let call = event.tool_call_id.unwrap_or_default();
        let pending = self.tools.remove(&call);
        let tracked = pending.clone().unwrap_or(ToolStart {
            start_ms: ts,
            name: event.tool_name.unwrap_or_else(|| "tool".into()),
            args: Value::Null,
            parent_call: event.parent_tool_call_id,
        });
        self.total_tools += 1;
        let failed = event.is_error;
        let skill = (!failed)
            .then(|| skill_from_read(&tracked.name, &tracked.args))
            .flatten();
        let name = skill
            .as_ref()
            .and_then(|skill| skill.name.as_ref())
            .map(|name| format!("skill: {name}"))
            .unwrap_or_else(|| tracked.name.clone());
        let mut skill_metadata = serde_json::Map::new();
        if let Some(skill) = &skill {
            skill.insert_metadata(&mut skill_metadata, requested_skills);
        }
        let row = SpanRow {
            span_id: self.tool_span_id(&call),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: vec![self.tool_parent(turn, tracked.parent_call.as_deref())],
            turn_span_id: pending.is_none().then(|| turn.clone()),
            name,
            span_type: SpanType::Tool,
            start_ms: pending.is_none().then_some(tracked.start_ms),
            end_ms: Some(ts),
            input: pending.is_none().then_some(tracked.args),
            output: event.result.clone(),
            metadata: Some(tool_metadata(
                &tracked.name,
                &call,
                tracked.parent_call.as_deref(),
                Value::Object(skill_metadata),
            )),
            error: failed.then(|| format_error(&tracked.name, event.result.as_ref())),
            ..Default::default()
        };
        vec![if pending.is_some() {
            SpanOp::Merge(row)
        } else {
            SpanOp::Insert(row)
        }]
    }
    fn finish_special(
        &mut self,
        name: &str,
        compaction: bool,
        event: &Value,
        ts: i64,
    ) -> Vec<SpanOp> {
        let active = if compaction {
            self.compaction.take()
        } else {
            self.branch_summary.take()
        };
        let (id, start, input) = active.unwrap_or_else(|| {
            (
                ids::span_id(&self.session_id, &format!("special:{name}:{ts}")),
                ts,
                Value::Null,
            )
        });
        vec![SpanOp::Insert(SpanRow {
            span_id: id,
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: vec![self.root_span_id.clone()],
            name: name.into(),
            span_type: SpanType::Task,
            start_ms: Some(start),
            end_ms: Some(ts),
            input: Some(input),
            output: Some(event.clone()),
            metadata: Some(
                json!({"event_type":if compaction{"session_compact"}else{"session_tree"}}),
            ),
            tags: Some(vec![if compaction {
                "compaction".into()
            } else {
                "branch-summary".into()
            }]),
            ..Default::default()
        })]
    }
    /// Closes the open turn on Pi's native completion. Pi records failures on
    /// LLM spans rather than the turn, so a completed turn never carries an
    /// error of its own; one left by a retirement's finalize is cleared.
    fn complete_turn(&mut self, ts: i64) -> Vec<SpanOp> {
        let retired = self.turn_retired;
        let mut ops = self.close_turn(ts, None);
        if retired {
            for op in &mut ops {
                op.row_mut().clear_error = true;
            }
        }
        ops
    }

    fn close_turn(&mut self, ts: i64, error: Option<String>) -> Vec<SpanOp> {
        self.turn_retired = false;
        let turn = self.turn.take();
        // Native context/tool payloads are only correlation state for the active
        // turn. The journal can rebuild them if a retired session later resumes.
        self.pending_llms.clear();
        self.tools.clear();
        let Some((id, _)) = turn else {
            return vec![];
        };
        let output = self.turn_output.take();
        if output.is_some() {
            self.last_turn_output = output.clone();
        }
        vec![SpanOp::Merge(SpanRow {
            span_id: id,
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: vec![self.root_span_id.clone()],
            end_ms: Some(ts),
            output,
            error,
            ..Default::default()
        })]
    }
    fn close_root(&mut self, ts: i64) -> SpanOp {
        self.opened = false;
        self.compaction = None;
        self.active_compaction_message = None;
        self.branch_summary = None;
        SpanOp::Merge(SpanRow {
            span_id: self.root_span_id.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: self.external_parent.clone().into_iter().collect(),
            end_ms: Some(ts),
            output: self.last_turn_output.take(),
            metadata: Some(
                json!({"total_turns":self.turn_seq,"total_tool_calls":self.total_tools}),
            ),
            ..Default::default()
        })
    }
}
#[derive(Serialize, Deserialize)]
struct LegacyContinuation {
    root_span_id: String,
    trace_root_span_id: String,
    parent_span_id: Option<String>,
    total_turns: u32,
    total_tool_calls: u32,
}

/// The native session id the extension adds to every event.
#[derive(Deserialize)]
struct SessionIdentity {
    #[serde(default)]
    native_session_id: Option<String>,
}

/// Envelope fields the extension adds to `session_start`.
#[derive(Deserialize)]
struct StartPayload {
    /// The session's name at startup: `Some(None)` when it has none, `None`
    /// from extensions that predate session names.
    #[serde(default, deserialize_with = "present")]
    session_name: Option<Option<String>>,
}

/// Distinguishes an explicit `null` from an absent field.
fn present<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Option<String>>, D::Error> {
    Option::<String>::deserialize(deserializer).map(Some)
}

fn legacy_continuation(payload: &Value) -> Option<LegacyContinuation> {
    #[derive(Deserialize)]
    struct ResumePayload {
        legacy_resume: Option<Resume>,
    }
    #[derive(Deserialize)]
    struct Resume {
        span: String,
        trace: Option<String>,
        parent: Option<String>,
        turns: u32,
        tools: u32,
    }
    let resume = decode::<ResumePayload>(payload)?.legacy_resume?;
    if resume.span.is_empty() {
        return None;
    }
    Some(LegacyContinuation {
        trace_root_span_id: resume
            .trace
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| resume.span.clone()),
        root_span_id: resume.span,
        parent_span_id: resume.parent.filter(|id| !id.is_empty()),
        total_turns: resume.turns,
        total_tool_calls: resume.tools,
    })
}

/// The request configuration the instrumentation spec allows on LLM spans,
/// read individually from the provider-native payload: sampling settings plus
/// the available tool definitions and controls. Pi's API adapters name these
/// per provider and nest them for Google, Bedrock, and Pi's own API.
///
/// The output is itself a valid payload for this function, because the
/// journal stores it in place of the provider payload.
pub(crate) fn request_config(payload: &Value) -> Map<String, Value> {
    const FIELDS: &[(&str, &[&str])] = &[
        ("temperature", &["temperature"]),
        ("top_p", &["top_p", "topP"]),
        (
            "max_tokens",
            &[
                "max_tokens",
                "max_completion_tokens",
                "max_output_tokens",
                "maxOutputTokens",
                "maxTokens",
            ],
        ),
        (
            "frequency_penalty",
            &["frequency_penalty", "frequencyPenalty"],
        ),
        ("presence_penalty", &["presence_penalty", "presencePenalty"]),
        ("stop", &["stop", "stop_sequences", "stopSequences"]),
        ("response_format", &["response_format"]),
    ];
    let scopes = [
        Some(payload),
        payload.get("config"),
        payload.get("generationConfig"),
        payload.get("inferenceConfig"),
        payload.get("options"),
    ];
    let mut config = tool_config(payload);
    for (field, aliases) in FIELDS {
        let value = scopes.iter().flatten().find_map(|scope| {
            aliases
                .iter()
                .find_map(|alias| scope.get(alias).filter(|value| !value.is_null()))
        });
        if let Some(value) = value {
            config.insert((*field).into(), value.clone());
        }
    }
    config
}
/// `metadata.tools`, `tool_choice`, and `parallel_tool_calls` in the spec's
/// OpenAI shape. Built-in provider tools keep their native definition.
fn tool_config(payload: &Value) -> Map<String, Value> {
    let google = payload.get("config");
    let bedrock = payload.get("toolConfig");
    let tools: Vec<Value> = [
        payload.get("tools"),
        payload.pointer("/context/tools"),
        google.and_then(|config| config.get("tools")),
        bedrock.and_then(|config| config.get("tools")),
    ]
    .into_iter()
    .flatten()
    .find_map(Value::as_array)
    .into_iter()
    .flatten()
    .flat_map(tool_definitions)
    .collect();
    let choice = [
        payload.get("tool_choice"),
        payload.get("toolChoice"),
        payload.pointer("/options/toolChoice"),
        google.and_then(|config| config.pointer("/toolConfig/functionCallingConfig")),
        bedrock.and_then(|config| config.get("toolChoice")),
    ]
    .into_iter()
    .flatten()
    .find(|choice| !choice.is_null());
    // Anthropic expresses parallelism inside its tool_choice object.
    let parallel = payload
        .get("parallel_tool_calls")
        .or_else(|| payload.get("parallelToolCalls"))
        .and_then(Value::as_bool)
        .or_else(|| {
            choice
                .and_then(|choice| choice.get("disable_parallel_tool_use"))
                .and_then(Value::as_bool)
                .map(|disabled| !disabled)
        });
    let mut config = Map::new();
    if !tools.is_empty() {
        config.insert("tools".into(), Value::Array(tools));
    }
    if let Some(choice) = choice.and_then(tool_choice) {
        config.insert("tool_choice".into(), choice);
    }
    if let Some(parallel) = parallel {
        config.insert("parallel_tool_calls".into(), json!(parallel));
    }
    if let Some(max) = payload.get("max_tool_calls").filter(|max| max.is_u64()) {
        config.insert("max_tool_calls".into(), max.clone());
    }
    config
}
fn tool_definitions(tool: &Value) -> Vec<Value> {
    let function = |definition: &Value, parameters: Option<&Value>| {
        json!({
            "type": "function",
            "function": without_nulls(json!({
                "name": definition.get("name"),
                "description": definition.get("description"),
                "parameters": parameters,
                "strict": definition.get("strict").filter(|strict| strict.is_boolean()),
            })),
        })
    };
    if let Some(declarations) = tool.get("functionDeclarations").and_then(Value::as_array) {
        return declarations
            .iter()
            .map(|declaration| {
                let parameters = declaration
                    .get("parametersJsonSchema")
                    .or_else(|| declaration.get("parameters"));
                function(declaration, parameters)
            })
            .collect();
    }
    if let Some(spec) = tool.get("toolSpec") {
        return vec![function(spec, spec.pointer("/inputSchema/json"))];
    }
    if tool.get("cachePoint").is_some() {
        return vec![];
    }
    let native_type = tool.get("type").and_then(Value::as_str);
    let definition = match (native_type, tool.get("function")) {
        // OpenAI Chat Completions and Mistral, including this function's output.
        (Some("function"), Some(chat)) => function(chat, chat.get("parameters")),
        // OpenAI Responses.
        (Some("function"), None) => function(tool, tool.get("parameters")),
        // Anthropic, or Pi's own API, whose function tools carry no type.
        (None, _) if tool.get("name").is_some() => {
            let parameters = tool.get("input_schema").or_else(|| tool.get("parameters"));
            function(tool, parameters)
        }
        // Built-in provider tools such as web search.
        _ => tool.clone(),
    };
    vec![definition]
}
/// Normalizes a provider's tool choice to `auto`, `none`, `required`, or a
/// named function. Unrecognized choices are omitted rather than guessed.
fn tool_choice(choice: &Value) -> Option<Value> {
    let named = |name: Option<&Value>| {
        let name = name.and_then(Value::as_str)?;
        Some(json!({"type": "function", "function": {"name": name}}))
    };
    let mode = |mode: &str| match mode.to_ascii_lowercase().as_str() {
        // Google's VALIDATED mode lets the model choose, with schema checks.
        "auto" | "validated" => Some(json!("auto")),
        "none" => Some(json!("none")),
        "any" | "required" => Some(json!("required")),
        _ => None,
    };
    if let Some(choice) = choice.as_str() {
        return mode(choice);
    }
    // Google `functionCallingConfig`.
    if let Some(google) = choice.get("mode").and_then(Value::as_str) {
        let allowed = choice
            .get("allowedFunctionNames")
            .and_then(Value::as_array)
            .filter(|names| names.len() == 1);
        return match (google.eq_ignore_ascii_case("any"), allowed) {
            (true, Some(names)) => named(names.first()),
            _ => mode(google),
        };
    }
    // Bedrock `toolChoice`.
    if let Some(tool) = choice.get("tool") {
        return named(tool.get("name"));
    }
    if choice.get("auto").is_some() {
        return mode("auto");
    }
    if choice.get("any").is_some() {
        return mode("any");
    }
    match choice.get("type").and_then(Value::as_str)? {
        "function" => named(
            choice
                .pointer("/function/name")
                .or_else(|| choice.get("name")),
        ),
        // Anthropic.
        "tool" => named(choice.get("name")),
        other => mode(other),
    }
}
/// Pi runs every tool it reports, so tool spans are always approved.
fn tool_metadata(name: &str, call: &str, parent_call: Option<&str>, extra: Value) -> Value {
    let mut metadata = json!({
        "tool_name": name,
        "tool_call_id": call,
        "parent_tool_call_id": parent_call,
    });
    if let (Some(metadata), Value::Object(extra)) = (metadata.as_object_mut(), extra) {
        metadata.extend(extra);
    }
    with_tool_approval(without_nulls(metadata), Some(ToolApproval::Approved))
}
fn skill_from_read(tool: &str, args: &Value) -> Option<SkillLoad> {
    if tool != "read" {
        return None;
    }
    let path = args
        .get("path")
        .or_else(|| args.get("filePath"))
        .or_else(|| args.get("file_path"))
        .and_then(Value::as_str)?;
    skill_file_load(path)
}
fn explicit_skill(input: &str) -> Option<&str> {
    let word = input.strip_prefix("/skill:")?.split_whitespace().next()?;
    super::tool::is_skill_name(word).then_some(word)
}
fn format_error(tool: &str, v: Option<&Value>) -> String {
    bash_status(tool, v).unwrap_or_else(|| error_text(v, "Tool execution failed"))
}
/// Pi's bash tool appends its terminal status after the captured command
/// output, so the status line identifies the failure better than the first line.
fn bash_status(tool: &str, v: Option<&Value>) -> Option<String> {
    if tool != "bash" {
        return None;
    }
    let text = v?
        .get("content")?
        .as_array()?
        .iter()
        .filter(|block| block["type"] == "text")
        .find_map(|block| block["text"].as_str())?;
    let status = text.lines().map(str::trim).rfind(|line| !line.is_empty())?;
    [
        "Command exited with code ",
        "Command timed out after ",
        "Command aborted",
    ]
    .iter()
    .any(|prefix| status.starts_with(prefix))
    .then(|| status.to_string())
}
