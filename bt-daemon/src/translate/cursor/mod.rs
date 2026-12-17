//! Hook-led Cursor tracing. Native tool IDs are authoritative; generation IDs
//! from tool hooks are deliberately not treated as user-turn IDs (CLI drift).
//! Transcripts add observable messages only. Model inputs/times are reconstructed,
//! and neither missing tool contents nor unverified token counts are invented.

mod hooks;

use super::git::GitMetadataCache;
use super::recent::{RecentMap, RecentSet};
use super::{
    local_username, AgentTranslator, SessionCtx, SpanOp, SpanRow, SpanType, TranslatorFactory,
};
use crate::agents::cursor::schema::{Role, TranscriptRecord};
use crate::agents::usage::TokenMetrics;
use crate::{ids, wire::Envelope};
use hooks::{
    CursorHook, Hook, ImportStopHook, PromptHook, ResponseHook, SessionEndHook, Specialized,
    StopHook, SubagentStartHook, SubagentStopHook, ToolHook, ToolPhase, TranscriptMirror,
    TurnUsage,
};
pub(crate) use hooks::{IMPORT_CHECKPOINT, IMPORT_START, IMPORT_STOP};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

const MAX_HISTORY_BYTES: usize = 2 * 1024 * 1024;
const MAX_HISTORY_MESSAGES: usize = 256;
const MAX_RECORD_BYTES: usize = 1024 * 1024;
const BYTE_BUDGET: u64 = 64 * 1024;
const MAX_OPEN_TOOLS: usize = 256;

// Automatic metadata allowlist. Explicit user destination metadata is handled
// separately. Keep this list aligned with docs/cursor-tracing-audit.md.
const CURSOR_METADATA_FIELDS: &[&str] = &[
    "source",
    "session_id",
    "username",
    "os",
    "workspace",
    "trace_cursor_version",
    "trace_plugin_version",
    "git_origin_url",
    "git_branch",
    "git_commit_sha",
    "model",
    "model_params",
    "input_reconstructed",
    "start_time_estimated",
    "history_truncated",
    "output_truncated",
    "token_usage_scope",
    "token_usage_model_status",
    "status",
    "result_completeness",
    "tool_name",
    "tool_kind",
    "skill_name",
    "skill_path",
    "pre_read_content",
    "failure_type",
    "is_interrupt",
    "tool_approval",
    "subagent_type",
    "subagent_id",
    "spawning_tool_call_id",
    "native_duration_ms",
    "recursive_activity_verified",
    "observation_only",
    "completion_observed",
    "replacement_context_available",
];

impl TranslatorFactory for crate::agents::Cursor {
    fn create(&self, session_id: &str) -> Box<dyn AgentTranslator> {
        Box::new(CursorTranslator::new(
            session_id,
            GitMetadataCache::shared(),
        ))
    }
}

#[derive(Default, Serialize, Deserialize)]
struct History {
    messages: VecDeque<Arc<Value>>,
    #[serde(skip)]
    snapshot: super::Messages,
    bytes: usize,
    truncated: bool,
}
impl History {
    fn push(&mut self, message: Value) -> Option<Arc<Value>> {
        let message = crate::attachments::history_message(message);
        let size = message.to_string().len();
        if size > MAX_HISTORY_BYTES {
            self.truncated = true;
            return None;
        }
        self.bytes += size;
        self.messages.push_back(message.clone());
        while self.messages.len() > MAX_HISTORY_MESSAGES || self.bytes > MAX_HISTORY_BYTES {
            if let Some(old) = self.messages.pop_front() {
                self.snapshot = Default::default();
                self.bytes -= old.to_string().len();
                self.truncated = true;
            }
        }
        Some(message)
    }
    fn snapshot(&mut self) -> super::Messages {
        self.snapshot
            .append(self.messages.range(self.snapshot.len()..).cloned());
        self.snapshot.clone()
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Turn {
    ordinal: u64,
    id: String,
    prompt: Option<String>,
    output: Option<String>,
    start: i64,
    end: Option<i64>,
    boundary: i64,
    model_seq: u64,
    emitted_text: String,
    usage: TokenMetrics,
    #[serde(default)]
    usage_model: TurnModel,
}

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
enum TurnModel {
    #[default]
    Unknown,
    Single(String),
    Mixed,
}

impl TurnModel {
    fn observe(&mut self, model: &str) {
        match self {
            Self::Unknown => *self = Self::Single(model.to_owned()),
            Self::Single(known) if known != model => *self = Self::Mixed,
            _ => {}
        }
    }

    fn metadata(&self) -> Value {
        let (status, model) = match self {
            Self::Unknown => ("unknown", None),
            Self::Single(model) => ("single", Some(model)),
            Self::Mixed => ("mixed", None),
        };
        json!({"token_usage_scope":"turn", "token_usage_model_status":status, "model":model})
    }
}
#[derive(PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ModelContent {
    Text {
        text: String,
    },
    Thinking {
        text: String,
    },
    ToolUse {
        id: String,
        name: String,
        input: Option<Value>,
    },
}
impl ModelContent {
    fn text(&self) -> Option<&str> {
        match self {
            Self::Text { text } => Some(text),
            _ => None,
        }
    }
    fn encoded_len(&self) -> usize {
        serde_json::to_vec(self).map_or(0, |encoded| encoded.len())
    }
}

#[derive(Serialize, Deserialize)]
struct ModelStep {
    #[serde(with = "super::state::row")]
    row: SpanRow,
    content: Vec<ModelContent>,
    text: String,
    bytes: usize,
    truncated: bool,
}
impl ModelStep {
    fn push(&mut self, value: ModelContent) {
        if let Some(text) = value.text() {
            if !self.text.is_empty() && self.text == text {
                self.content.retain(|part| part.text().is_none());
                self.text.clear();
                self.bytes = self.content.iter().map(ModelContent::encoded_len).sum();
            }
        }
        if self.content.contains(&value) {
            return;
        }
        let size = value.encoded_len();
        if self.bytes + size > MAX_HISTORY_BYTES || self.content.len() >= MAX_HISTORY_MESSAGES {
            self.truncated = true;
            return;
        }
        self.bytes += size;
        if let Some(text) = value.text() {
            self.text.push_str(text);
        }
        self.content.push(value);
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Tool {
    #[serde(with = "super::state::row")]
    row: SpanRow,
    #[serde(default)]
    raw_name: Option<String>,
    turn: String,
    call_id: String,
    ended: bool,
}
#[derive(Default, Serialize, Deserialize)]
struct TranscriptCursor {
    path: String,
    offset: u64,
    partial: Vec<u8>,
    oversize: bool,
    assistant_records: u64,
    prompt_owners: RecentMap<u64, (String, String)>,
}
impl TranscriptCursor {
    fn read_batch(&mut self, path: &str, through: u64) -> anyhow::Result<(Vec<Value>, bool, bool)> {
        let Ok(mut file) = std::fs::File::open(path) else {
            return Ok((Vec::new(), false, true));
        };
        file.seek(SeekFrom::Start(self.offset))?;
        let mut bytes = Vec::new();
        file.take((through - self.offset).min(BYTE_BUDGET))
            .read_to_end(&mut bytes)?;
        if bytes.is_empty() {
            return Ok((Vec::new(), false, true));
        }
        self.offset += bytes.len() as u64;
        let mut records = Vec::new();
        let mut truncated = false;
        for byte in bytes {
            if byte == b'\n' {
                if !self.oversize {
                    match serde_json::from_slice::<Value>(&self.partial) {
                        Ok(record) => records.push(record),
                        Err(_) => truncated = true,
                    }
                }
                self.partial.clear();
                self.oversize = false;
            } else if !self.oversize {
                if self.partial.len() >= MAX_RECORD_BYTES {
                    self.partial.clear();
                    self.oversize = true;
                    truncated = true;
                } else {
                    self.partial.push(byte);
                }
            }
        }
        Ok((records, truncated, self.offset >= through))
    }
}
#[derive(Serialize, Deserialize)]
struct CursorTranslator {
    namespace: String,
    root: String,
    trace_root: String,
    root_parents: Vec<String>,
    started: bool,
    last_ms: i64,
    cwd: Option<String>,
    model: Option<String>,
    model_params: Option<Value>,
    #[serde(skip, default = "GitMetadataCache::shared")]
    git: Arc<GitMetadataCache>,
    turn_seq: u64,
    turn: Option<Turn>,
    model_step: Option<ModelStep>,
    history: History,
    tools: BTreeMap<String, Tool>,
    open_tool_order: VecDeque<String>,
    completed: RecentMap<String, Tool>,
    seen: RecentSet<String>,
    prompt_generations: RecentMap<String, Turn>,
    transcript: TranscriptCursor,
    transcript_users: u64,
    transcript_owner: Option<String>,
    transcript_unattributed: bool,
    pending: Option<Envelope>,
    #[serde(with = "super::state::rows")]
    subagents: BTreeMap<String, SpanRow>,
    compact_seq: u64,
}
impl CursorTranslator {
    fn new(namespace: &str, git: Arc<GitMetadataCache>) -> Self {
        let root = ids::span_id(namespace, "session");
        Self {
            namespace: namespace.into(),
            trace_root: root.clone(),
            root,
            root_parents: Vec::new(),
            started: false,
            last_ms: 0,
            cwd: None,
            model: None,
            model_params: None,
            git,
            turn_seq: 0,
            turn: None,
            model_step: None,
            history: History::default(),
            tools: BTreeMap::new(),
            open_tool_order: VecDeque::new(),
            completed: RecentMap::default(),
            seen: RecentSet::default(),
            prompt_generations: RecentMap::default(),
            transcript: TranscriptCursor::default(),
            transcript_users: 0,
            transcript_owner: None,
            transcript_unattributed: false,
            pending: None,
            subagents: BTreeMap::new(),
            compact_seq: 0,
        }
    }
    fn row(&self, id: String, parent: String, name: &str, kind: SpanType) -> SpanRow {
        // Every non-root Cursor span is parented directly to its turn.
        let turn_span_id = (parent != self.root).then(|| parent.clone());
        SpanRow {
            span_id: id,
            root_span_id: self.trace_root.clone(),
            parent_span_ids: vec![parent],
            turn_span_id,
            name: name.into(),
            span_type: kind,
            ..Default::default()
        }
    }
    fn root(&mut self, e: &Envelope, hook: &Hook, ctx: &SessionCtx, ops: &mut Vec<SpanOp>) {
        self.last_ms = self.last_ms.max(e.ts_ms);
        let previous_cwd = self.cwd.clone();
        if let Some(cwd) = hook.cwd() {
            self.cwd = Some(cwd.into());
        }
        if let Some(model) = hook.model() {
            if self.model.as_deref() != Some(model) {
                self.model_params = None;
            }
            self.model = Some(model.to_owned());
        }
        if matches!(hook.kind, CursorHook::BeforeSubmitPrompt(_)) {
            self.model_params = None;
        }
        if let Some(params) = hook.model_params() {
            self.model_params = Some(params.clone());
        }
        if self.started {
            if previous_cwd != self.cwd {
                ops.push(SpanOp::Merge(SpanRow {
                    span_id: self.root.clone(),
                    root_span_id: self.trace_root.clone(),
                    parent_span_ids: self.root_parents.clone(),
                    name: "Cursor session".into(),
                    span_type: SpanType::Task,
                    metadata: Some(json!({"workspace":self.cwd})),
                    ..Default::default()
                }));
            }
            return;
        }
        self.started = true;
        self.trace_root = self.root.clone();
        self.root_parents.clear();
        let mut metadata = json!({"source":"cursor", "session_id":ctx.session_id,
            "username":local_username(), "os":std::env::consts::OS, "workspace":self.cwd,
            "trace_cursor_version":e.source_version, "trace_plugin_version":e.plugin_version});
        if let CursorHook::ImportStart(start) = &hook.kind {
            metadata["start_time_estimated"] = json!(start.start_time_estimated);
        }
        ops.push(SpanOp::Insert(SpanRow {
            span_id: self.root.clone(),
            root_span_id: self.trace_root.clone(),
            parent_span_ids: self.root_parents.clone(),
            name: "Cursor session".into(),
            span_type: SpanType::Task,
            start_ms: Some(e.ts_ms),
            metadata: Some(metadata),
            tags: None,
            ..Default::default()
        }));
    }
    fn ensure_turn(
        &mut self,
        ts: i64,
        prompt: Option<String>,
        generation: Option<&str>,
        origin: &str,
        ops: &mut Vec<SpanOp>,
    ) {
        if self.turn.as_ref().is_some_and(|t| t.end.is_none()) {
            return;
        }
        self.turn_seq += 1;
        let key = generation
            .map(|g| format!("turn:prompt:{g}"))
            .unwrap_or_else(|| format!("turn:observed:{}", self.turn_seq));
        let id = ids::span_id(&self.namespace, &key);
        let mut row = self.row(
            id.clone(),
            self.root.clone(),
            &format!("Turn {}", self.turn_seq),
            SpanType::Task,
        );
        row.is_turn = true;
        row.start_ms = Some(ts);
        row.input = prompt.as_ref().map(|p| json!(p));
        row.metadata = Some(
            json!({"turn_boundary_source":origin, "start_time_estimated":origin != "beforeSubmitPrompt", "generation_id":generation}),
        );
        row.turn_span_id = Some(id.clone());
        ops.push(SpanOp::Insert(row));
        let turn = Turn {
            ordinal: self.turn_seq,
            id,
            prompt: prompt.clone(),
            output: None,
            start: ts,
            end: None,
            boundary: ts,
            model_seq: 0,
            emitted_text: String::new(),
            usage: TokenMetrics::default(),
            usage_model: TurnModel::default(),
        };
        if let Some(g) = generation {
            self.prompt_generations.insert(g.into(), turn.clone());
        }
        self.turn = Some(turn);
        if let Some(p) = prompt {
            self.history.push(json!({"role":"user","content":p}));
        }
    }
    fn prompt(&mut self, e: &Envelope, hook: &Hook, prompt: &PromptHook, ops: &mut Vec<SpanOp>) {
        let first = ops.len();
        self.prompt_text(e, hook, prompt, ops);
        let mut files = Vec::new();
        for file in &prompt.attachments {
            if file.get("type").and_then(Value::as_str) != Some("file") {
                continue;
            }
            let Some(path) = file.get("file_path").and_then(Value::as_str) else {
                continue;
            };
            let Ok(data) = std::fs::read(path) else {
                continue;
            };
            let filename = std::path::Path::new(path)
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("attachment")
                .to_owned();
            files.push(crate::attachments::Attachment::new(
                filename,
                "application/octet-stream".into(),
                data,
            ));
        }
        for op in &mut ops[first..] {
            let (SpanOp::Insert(row) | SpanOp::Merge(row)) = op;
            if row.span_type == SpanType::Task && row.input.is_some() {
                let mut content = vec![json!({"type":"text","text":prompt.prompt})];
                for file in &files {
                    content.push(json!({"type":"_bt_attachment","digest":file.digest,"filename":file.filename,"content_type":file.content_type}));
                }
                if !files.is_empty() {
                    row.input = Some(Value::Array(content));
                    row.attachments.extend(files.iter().cloned());
                }
            }
        }
    }

    fn prompt_text(
        &mut self,
        e: &Envelope,
        hook: &Hook,
        prompt: &PromptHook,
        ops: &mut Vec<SpanOp>,
    ) {
        let prompt = prompt.prompt.as_str();
        let generation = hook.generation_id();
        if generation.is_some_and(|g| self.prompt_generations.get(g).is_some()) {
            return;
        }
        let has_native_prompt = self.turn.as_ref().is_some_and(|current| {
            self.prompt_generations
                .iter()
                .any(|(_, t)| t.id == current.id)
        });
        // A delayed native prompt can enrich the transcript/first-hook turn.
        if let Some(turn) = self.turn.as_mut().filter(|t| {
            !has_native_prompt
                && t.end.is_none()
                && (t.prompt.is_none() || t.prompt.as_deref() == Some(prompt))
        }) {
            let add = turn.prompt.is_none();
            turn.prompt = Some(prompt.into());
            let copy = turn.clone();
            if let Some(g) = generation {
                self.prompt_generations.insert(g.into(), copy.clone());
            }
            let mut row = self.row(
                copy.id,
                self.root.clone(),
                &format!("Turn {}", self.turn_seq),
                SpanType::Task,
            );
            row.input = Some(json!(prompt));
            row.metadata = Some(
                json!({"turn_boundary_source":"beforeSubmitPrompt","generation_id":generation}),
            );
            ops.push(SpanOp::Merge(row));
            if add {
                self.history.push(json!({"role":"user","content":prompt}));
            }
            return;
        }
        self.close_turn(e.ts_ms, Some("superseded"), None, ops);
        self.ensure_turn(
            e.ts_ms,
            Some(prompt.into()),
            generation,
            "beforeSubmitPrompt",
            ops,
        );
    }
    fn ensure_model(&mut self, ts: i64, ops: &mut Vec<SpanOp>) {
        if self.model_step.is_some() {
            return;
        }
        if self.turn.is_none() {
            self.ensure_turn(ts, None, None, "hook_order", ops);
        }
        let Some(turn) = self.turn.as_mut() else {
            return;
        };
        turn.model_seq += 1;
        let parent = turn.id.clone();
        let start = turn.boundary;
        let seq = turn.model_seq;
        let mut row = self.row(
            ids::span_id(&self.namespace, &format!("llm:{parent}:{seq}")),
            parent,
            "Cursor completion",
            SpanType::Llm,
        );
        row.start_ms = Some(start);
        row.message_history = Some(super::Exchange::new(self.history.snapshot()));
        row.metadata = Some(
            json!({"input_reconstructed":true,"start_time_estimated":true,"model_call_grouping":"observable_output_and_tool_boundaries",
            "model":self.model,"model_params":self.model_params,"history_truncated":self.history.truncated,"usage_scope":"unverified"}),
        );
        self.model_step = Some(ModelStep {
            row,
            content: Vec::new(),
            text: String::new(),
            bytes: 0,
            truncated: false,
        });
    }
    fn mark_history_truncated(&mut self) {
        self.history.truncated = true;
        if let Some(metadata) = self
            .model_step
            .as_mut()
            .and_then(|step| step.row.metadata.as_mut())
        {
            metadata["history_truncated"] = json!(true);
        }
    }
    fn model_content(&mut self, content: ModelContent, ts: i64, ops: &mut Vec<SpanOp>) {
        if let Some(turn) = self.turn.as_mut().filter(|turn| turn.end.is_some()) {
            // Late output belongs to the closed turn. Its receipt time does
            // not establish another model request or extend model latency.
            if let Some(text) = content.text() {
                self.history
                    .push(json!({"role":"assistant","content":text}));
                self.seen.insert(format!(
                    "output-text:{}:{}",
                    turn.id,
                    ids::span_id(&self.namespace, text)
                ));
                if turn.emitted_text.len() + text.len() <= MAX_HISTORY_BYTES {
                    turn.emitted_text.push_str(text);
                } else {
                    self.history.truncated = true;
                }
            }
            return;
        }
        self.ensure_model(ts, ops);
        if let Some(step) = self.model_step.as_mut() {
            step.push(content);
        }
    }
    fn close_model(&mut self, ts: i64, ops: &mut Vec<SpanOp>) {
        let Some(mut step) = self.model_step.take() else {
            return;
        };
        step.row.end_ms = Some(ts.max(step.row.start_ms.unwrap_or(ts)));
        if let Some(turn) = self
            .turn
            .as_mut()
            .filter(|t| step.row.parent_span_ids.first() == Some(&t.id))
        {
            let text = step
                .content
                .iter()
                .filter_map(ModelContent::text)
                .collect::<String>();
            if turn.emitted_text.len() + text.len() <= MAX_HISTORY_BYTES {
                turn.emitted_text.push_str(&text);
            }
        }
        if let Some(owner) = step.row.parent_span_ids.first() {
            for text in step.content.iter().filter_map(ModelContent::text) {
                self.seen.insert(format!(
                    "output-text:{owner}:{}",
                    ids::span_id(&self.namespace, text)
                ));
            }
        }
        let message = assistant_message(&step.content);
        // Tool requests establish a tool-call boundary. Other hooks do not
        // report the provider's finish reason, so leave that value unknown.
        let finish_reason = message.get("tool_calls").map(|_| "tool_calls");
        step.row.output = Some(json!([{
            "index": 0, "finish_reason": finish_reason, "message": message,
        }]));
        if let Some(metadata) = step.row.metadata.as_mut().and_then(Value::as_object_mut) {
            metadata.insert("output_truncated".into(), json!(step.truncated));
        }
        if let Some(message) = self.history.push(message) {
            step.row.message_history = step
                .row
                .message_history
                .take()
                .map(|history| history.with_output([message]));
        }
        ops.push(SpanOp::Insert(step.row));
        if let Some(turn) = &mut self.turn {
            turn.boundary = ts.max(turn.boundary);
        }
    }
    fn close_turn(
        &mut self,
        ts: i64,
        status: Option<&str>,
        error_message: Option<&str>,
        ops: &mut Vec<SpanOp>,
    ) {
        self.close_model(ts, ops);
        let Some(turn) = self.turn.as_mut().filter(|t| t.end.is_none()) else {
            return;
        };
        turn.end = Some(ts.max(turn.start));
        let copy = turn.clone();
        let saved = self
            .prompt_generations
            .iter()
            .find(|(_, saved)| saved.id == copy.id)
            .map(|(generation, saved)| (generation.clone(), saved.clone()));
        if let Some((generation, mut saved)) = saved {
            saved.usage_model = copy.usage_model;
            if saved.usage != TokenMetrics::default() {
                ops.push(self.turn_usage_row(&saved, true));
            }
            self.prompt_generations.insert(generation, saved);
        }
        let mut row = self.row(
            copy.id,
            self.root.clone(),
            &format!("Turn {}", self.turn_seq),
            SpanType::Task,
        );
        row.end_ms = copy.end;
        row.output = copy.output.map(|s| json!(s));
        row.metadata = Some(json!({"status":status}));
        if let Some(status @ ("error" | "aborted")) = status {
            row.error = Some(error_message.unwrap_or(status).into());
        }
        let turn_id = row.span_id.clone();
        ops.push(SpanOp::Merge(row));
        let stranded: Vec<String> = self
            .tools
            .iter()
            .filter(|(_, tool)| tool.turn == turn_id)
            .map(|(id, _)| id.clone())
            .collect();
        for id in stranded {
            if let Some(tool) = self.remove_open_tool(&id) {
                self.incomplete_tool(tool, ts, ops);
            }
        }
    }
    fn tool(
        &mut self,
        e: &Envelope,
        hook: &Hook,
        phase: &ToolPhase,
        tool_hook: &ToolHook,
        ops: &mut Vec<SpanOp>,
    ) {
        let call_id = tool_hook.tool_use_id.as_str();
        let key = call_id.to_string();
        let terminal = !matches!(phase, ToolPhase::Pre);
        let late_incomplete = self
            .completed
            .get(&key)
            .filter(|t| {
                t.row
                    .metadata
                    .as_ref()
                    .and_then(|m| m.get("status"))
                    .and_then(Value::as_str)
                    == Some("incomplete")
            })
            .cloned();
        if self.completed.get(&key).is_some() && (late_incomplete.is_none() || !terminal) {
            return;
        }
        if let Some(tool) = late_incomplete {
            self.completed.remove(&key);
            self.insert_open_tool(key.clone(), tool, e.ts_ms, ops);
        }

        if !self.tools.contains_key(&key) {
            let native_turn = hook
                .generation_id()
                .and_then(|g| self.prompt_generations.get(g))
                .map(|t| t.id.clone());
            if native_turn.is_none() {
                self.ensure_turn(e.ts_ms, None, None, "hook_order", ops);
            }
            let Some(turn) = native_turn.or_else(|| self.turn.as_ref().map(|turn| turn.id.clone()))
            else {
                return;
            };
            let name = tool_hook.tool_name.as_str();
            let mut row = self.row(
                ids::span_id(&self.namespace, &format!("tool:{call_id}")),
                turn.clone(),
                name,
                SpanType::Tool,
            );
            let duration = phase.duration().filter(|n| n.is_finite() && *n >= 0.0);
            row.start_ms = Some(if terminal {
                e.ts_ms
                    .saturating_sub(duration.unwrap_or(0.0).min(i64::MAX as f64) as i64)
            } else {
                e.ts_ms
            });
            row.input = Some(Value::Object(tool_hook.tool_input.clone()));
            row.metadata = Some(
                json!({"tool_use_id":call_id,"generation_id":hook.generation_id(),"turn_attribution":"active_prompt_boundary",
                "start_time_estimated":terminal,"result_completeness":"unknown","parent_tool_call_id":tool_hook.parent_tool_call_id}),
            );
            ops.push(SpanOp::Insert(row.clone()));
            self.insert_open_tool(
                key.clone(),
                Tool {
                    row,
                    raw_name: Some(name.to_owned()),
                    turn,
                    call_id: call_id.into(),
                    ended: false,
                },
                e.ts_ms,
                ops,
            );
        }
        if !terminal {
            let Some(tool) = self.tools.get(&key) else {
                return;
            };
            if self
                .turn
                .as_ref()
                .is_none_or(|t| t.id != tool.turn || t.end.is_some())
            {
                return;
            }
            let content = ModelContent::ToolUse {
                id: call_id.to_owned(),
                name: tool.row.name.clone(),
                input: tool.row.input.clone(),
            };
            if tool_hook.parent_tool_call_id.is_none() {
                self.observe_active_model(hook);
            }
            self.model_content(content, e.ts_ms, ops);
            self.close_model(e.ts_ms, ops);
            return;
        }
        let current = self.turn.as_ref().is_some_and(|t| {
            self.tools.get(&key).is_some_and(|tool| t.id == tool.turn) && t.end.is_none()
        });
        if current {
            let terminal_only = self.tools.get(&key).and_then(|tool| {
                tool.row
                    .metadata
                    .as_ref()
                    .is_some_and(|metadata| {
                        metadata
                            .get("start_time_estimated")
                            .and_then(Value::as_bool)
                            == Some(true)
                    })
                    .then(|| {
                        (
                            tool.row.start_ms.unwrap_or(e.ts_ms),
                            tool.call_id.clone(),
                            tool.row.name.clone(),
                            tool.row.input.clone(),
                        )
                    })
            });
            if let Some((boundary, call_id, name, input)) = terminal_only {
                if tool_hook.parent_tool_call_id.is_none() {
                    self.observe_active_model(hook);
                }
                // Without preToolUse, the duration is the only available
                // tool-request boundary. Tool execution is not model latency.
                self.model_content(
                    ModelContent::ToolUse {
                        id: call_id,
                        name,
                        input,
                    },
                    boundary,
                    ops,
                );
                self.close_model(boundary, ops);
            }
        }
        let Some(mut tool) = self.remove_open_tool(&key) else {
            return;
        };
        tool.ended = true;
        tool.row.end_ms = Some(e.ts_ms.max(tool.row.start_ms.unwrap_or(e.ts_ms)));
        let output = match phase {
            ToolPhase::Post(result) => Some(json!(result.tool_output)),
            _ => None,
        };
        if tool
            .row
            .metadata
            .as_ref()
            .is_some_and(|m| m.get("result_source").is_some())
        {
            tool.row.metadata.get_or_insert_with(|| json!({}))["native_tool_result"] =
                output.unwrap_or(Value::Null);
        } else {
            tool.row.output = output;
        }
        let mut metadata = tool.row.metadata.take().unwrap_or(json!({}));
        metadata["status"] = json!(if matches!(phase, ToolPhase::Failure(_)) {
            "error"
        } else {
            "completed"
        });
        if let Some(duration) = phase.duration().filter(|n| n.is_finite() && *n >= 0.0) {
            metadata["native_duration_ms"] = json!(duration);
        }
        if let ToolPhase::Failure(failure) = phase {
            tool.row.error = Some(failure.error_message.clone());
            metadata["failure_type"] = json!(failure.failure_type);
            metadata["is_interrupt"] = json!(failure.is_interrupt);
            if failure.failure_type == "permission_denied" {
                metadata["tool_approval"] = json!("denied");
            }
        }
        if matches!(phase, ToolPhase::Post(_)) && tool_hook.tool_name == "Read" {
            #[derive(Deserialize)]
            struct ReadInput {
                #[serde(alias = "path")]
                file_path: String,
            }
            let args = serde::de::value::MapDeserializer::<_, serde_json::Error>::new(
                tool_hook
                    .tool_input
                    .iter()
                    .map(|(key, value)| (key.as_str(), value)),
            );
            let path = ReadInput::deserialize(args)
                .ok()
                .or_else(|| ReadInput::deserialize(tool.row.input.as_ref()?).ok());
            if let Some(skill) =
                path.and_then(|input| super::tool::skill_file_load(&input.file_path))
            {
                tool.row.name = skill.display_name();
                if let Some(fields) = metadata.as_object_mut() {
                    fields.insert("tool_name".into(), json!(tool_hook.tool_name));
                    skill.insert_metadata(fields, &[]);
                }
            }
        }
        tool.row.metadata = Some(metadata);
        tool.row.late_merge_key = Some(format!(
            "cursor-tool-terminal:{call_id}:{}",
            ids::span_id(&self.namespace, &e.payload.to_string())
        ));
        ops.push(SpanOp::Merge(tool.row.clone()));
        if current {
            if let Some(output) = tool.row.output.as_ref() {
                self.history
                    .push(json!({"role":"tool", "tool_call_id":call_id,
                    "content":tool_result_content(Some(output))}));
            } else {
                // Do not invent an empty result when the hook omitted the
                // content that the model received.
                self.history.truncated = true;
            }
        }
        if let Some(t) = self.turn.as_mut().filter(|t| t.id == tool.turn) {
            t.boundary = t.boundary.max(e.ts_ms);
        }
        self.completed.insert(key, tool);
    }
    fn incomplete_tool(&mut self, mut tool: Tool, ts: i64, ops: &mut Vec<SpanOp>) {
        tool.row.end_ms = Some(ts.max(tool.row.start_ms.unwrap_or(ts)));
        tool.row.metadata.get_or_insert_with(|| json!({}))["status"] = json!("incomplete");
        tool.ended = true;
        ops.push(SpanOp::Merge(tool.row.clone()));
        self.completed.insert(tool.call_id.clone(), tool);
    }
    fn insert_open_tool(&mut self, key: String, tool: Tool, ts: i64, ops: &mut Vec<SpanOp>) {
        if self.tools.contains_key(&key) {
            self.open_tool_order.retain(|candidate| candidate != &key);
        }
        while self.tools.len() >= MAX_OPEN_TOOLS {
            let Some(oldest) = self.open_tool_order.pop_front() else {
                break;
            };
            if let Some(old) = self.tools.remove(&oldest) {
                self.incomplete_tool(old, ts, ops);
            }
        }
        self.open_tool_order.push_back(key.clone());
        self.tools.insert(key, tool);
    }
    fn remove_open_tool(&mut self, key: &str) -> Option<Tool> {
        self.open_tool_order.retain(|candidate| candidate != key);
        self.tools.remove(key)
    }
    fn specialized(&mut self, e: &Envelope, hook: &Specialized, ops: &mut Vec<SpanOp>) {
        let explicit_id = hook.tool_use_id();
        let candidates: Vec<String> = self
            .tools
            .iter()
            .chain(self.completed.iter())
            .filter_map(|(id, tool)| {
                if !hook.accepts(tool.raw_name.as_deref().unwrap_or(&tool.row.name)) {
                    return None;
                }
                if let Some(native) = explicit_id {
                    return (native == id).then(|| id.clone());
                }
                if self.turn.as_ref().is_none_or(|t| t.id != tool.turn) {
                    return None;
                }
                let input = tool.row.input.as_ref()?;
                hook.matches_input(input).then(|| id.clone())
            })
            .collect();
        if candidates.len() != 1 {
            return;
        }
        let id = &candidates[0];
        let Some(mut copy) = self
            .tools
            .get(id)
            .cloned()
            .or_else(|| self.completed.get(id).cloned())
        else {
            return;
        };
        if let Specialized::ReadFile(read) = hook {
            copy.row.metadata.get_or_insert_with(|| json!({}))["pre_read_content"] =
                json!(read.content);
            copy.row.metadata.get_or_insert_with(|| json!({}))["pre_read_content_source"] =
                json!("beforeReadFile");
            ops.push(SpanOp::Merge(copy.row.clone()));
            if copy.ended {
                self.completed.insert(id.clone(), copy);
            } else {
                self.tools.insert(id.clone(), copy);
            }
            return;
        }
        if let Some(output) = hook.result() {
            let output = &output;
            copy.row.output = Some(output.clone());
            copy.row.metadata.get_or_insert_with(|| json!({}))["result_source"] = json!(e.event);
            copy.row.metadata.get_or_insert_with(|| json!({}))["result_completeness"] =
                json!("native_specialized_payload");
            copy.row.late_merge_key = Some(format!("cursor-specialized:{}:{}", id, e.event));
            ops.push(SpanOp::Merge(copy.row.clone()));
            if copy.ended {
                for message in &mut self.history.messages {
                    if message.get("tool_call_id").and_then(Value::as_str) == Some(id) {
                        self.history.snapshot = Default::default();
                        let mut updated = message.as_ref().clone();
                        updated["content"] = json!(tool_result_content(Some(output)));
                        *message = crate::attachments::history_message(updated);
                    }
                }
                self.history.bytes = self
                    .history
                    .messages
                    .iter()
                    .map(|m| m.to_string().len())
                    .sum();
                while self.history.bytes > MAX_HISTORY_BYTES {
                    if let Some(old) = self.history.messages.pop_front() {
                        self.history.bytes -= old.to_string().len();
                        self.history.truncated = true;
                    } else {
                        break;
                    }
                }
            }
            if copy.ended {
                self.completed.insert(id.clone(), copy);
            } else {
                self.tools.insert(id.clone(), copy);
            }
        }
    }
    fn transcript_batch(
        &mut self,
        e: &Envelope,
        hook: &Hook,
        ops: &mut Vec<SpanOp>,
    ) -> anyhow::Result<bool> {
        let Some(TranscriptMirror::Captured {
            mirror: path,
            through,
        }) = &hook.transcript_mirror
        else {
            return Ok(true);
        };
        let (path, through) = (path.as_str(), *through);
        if self.transcript.path != path {
            self.transcript = TranscriptCursor {
                path: path.into(),
                ..Default::default()
            };
            self.transcript_users = 0;
            self.transcript_owner = None;
            self.transcript_unattributed = false;
        }
        if self.transcript.offset >= through {
            return Ok(true);
        }
        let (records, truncated, complete) = self.transcript.read_batch(path, through)?;
        self.history.truncated |= truncated;
        for raw in records {
            let record =
                super::decode::decode::<TranscriptRecord>("cursor", "transcript record", &raw)?;
            let role = record.role();
            if role == Some(Role::User) {
                self.transcript.assistant_records = 0;
                // User ownership must be resolved again after a rewrite:
                // a truncated view may put a later native turn at line 1.
                self.transcript_record(&raw, &record, e.ts_ms, ops);
            } else {
                if role == Some(Role::Assistant) {
                    self.transcript.assistant_records += 1;
                }
                let key = format!(
                    "transcript:{:?}:{}:{}:{}",
                    role.map(Role::as_str),
                    self.transcript_owner.as_deref().unwrap_or("unattributed"),
                    self.transcript.assistant_records,
                    ids::span_id(&self.namespace, &raw.to_string())
                );
                if self.seen.insert(key) {
                    self.transcript_record(&raw, &record, e.ts_ms, ops);
                }
            }
        }
        Ok(complete)
    }
    /// `raw` is the record as saved, which keys late merges for idempotence.
    fn transcript_record(
        &mut self,
        raw: &Value,
        record: &TranscriptRecord,
        ts: i64,
        ops: &mut Vec<SpanOp>,
    ) {
        let role = record.role();
        let content = record.text();
        if role == Some(Role::User) {
            let Some(full_prompt) = content else {
                return;
            };
            self.transcript_users += 1;
            self.transcript_unattributed = false;
            let prompt = transcript_prompt(&full_prompt).to_string();
            if let Some((known_prompt, id)) = self
                .transcript
                .prompt_owners
                .get(&self.transcript_users)
                .cloned()
            {
                if known_prompt.trim() == prompt.trim() {
                    self.transcript_owner = Some(id);
                    return;
                }
            }
            let native_matches = self
                .prompt_generations
                .iter()
                .filter(|(_, t)| {
                    t.prompt
                        .as_deref()
                        .is_some_and(|p| p.trim() == prompt.trim())
                })
                .map(|(_, t)| t.id.clone())
                .filter(|id| {
                    !self
                        .transcript
                        .prompt_owners
                        .iter()
                        .any(|(_, (_, owner))| owner == id)
                })
                .collect::<std::collections::BTreeSet<_>>();
            if native_matches.len() == 1 {
                let Some(id) = native_matches.into_iter().next() else {
                    return;
                };
                self.transcript
                    .prompt_owners
                    .insert(self.transcript_users, (prompt.clone(), id.clone()));
                self.transcript_owner = Some(id);
                return;
            }
            if native_matches.len() > 1 {
                // A rewritten mirror has a generation-local ordinal. If its
                // prompt matches several native turns, do not guess which one
                // owns the following assistant records.
                self.transcript_owner = None;
                self.transcript_unattributed = true;
                self.history.truncated = true;
                return;
            }
            let matching = self.turn.as_ref().is_some_and(|t| {
                t.end.is_none()
                    && (t.prompt.is_none()
                        || t.prompt
                            .as_deref()
                            .is_some_and(|p| p.trim() == prompt.trim()))
            });
            if matching {
                let Some(turn) = self.turn.as_mut() else {
                    return;
                };
                let add = turn.prompt.is_none();
                turn.prompt = Some(prompt.clone());
                let id = turn.id.clone();
                let mut row = self.row(
                    id.clone(),
                    self.root.clone(),
                    &format!("Turn {}", self.turn_seq),
                    SpanType::Task,
                );
                row.input = Some(json!(prompt));
                ops.push(SpanOp::Merge(row));
                if add {
                    self.history.push(json!({"role":"user","content":prompt}));
                }
                self.transcript
                    .prompt_owners
                    .insert(self.transcript_users, (prompt.clone(), id));
            } else {
                self.close_turn(ts, Some("transcript_boundary"), None, ops);
                self.ensure_turn(ts, Some(prompt), None, "transcript_user_message", ops);
                if let Some(turn) = &self.turn {
                    self.transcript.prompt_owners.insert(
                        self.transcript_users,
                        (turn.prompt.clone().unwrap_or_default(), turn.id.clone()),
                    );
                }
            }
            self.transcript_unattributed = false;
            self.transcript_owner = self
                .transcript
                .prompt_owners
                .get(&self.transcript_users)
                .map(|(_, id)| id.clone());
        } else if role == Some(Role::Assistant) {
            if self.transcript_unattributed {
                self.history.truncated = true;
                return;
            }
            if let Some(text) = content {
                if text.is_empty() {
                    return;
                }
                if let Some(owner) = self
                    .transcript_owner
                    .as_ref()
                    .or_else(|| self.turn.as_ref().map(|t| &t.id))
                {
                    let key = format!(
                        "output-text:{owner}:{}",
                        ids::span_id(&self.namespace, &text)
                    );
                    if self.seen.contains(&key) {
                        return;
                    }
                }
                if let Some(owner) = self
                    .transcript_owner
                    .clone()
                    .filter(|id| self.turn.as_ref().is_none_or(|t| &t.id != id))
                {
                    // Delayed history cannot be assigned to an individual model
                    // request. Enrich its known user turn without reparenting the
                    // active model step or inventing a historical call.
                    let mut row = self.row(owner, self.root.clone(), "", SpanType::Task);
                    row.output = Some(json!(text));
                    row.metadata = Some(
                        json!({"late_transcript_enrichment":true,"historical_model_grouping_available":false}),
                    );
                    row.late_merge_key = Some(format!(
                        "cursor-transcript:{}",
                        ids::span_id(&self.namespace, &raw.to_string())
                    ));
                    ops.push(SpanOp::Merge(row));
                    self.mark_history_truncated();
                    return;
                }
                if self
                    .turn
                    .as_ref()
                    .is_some_and(|t| t.output.as_deref() == Some(&text))
                {
                    return;
                }
                self.model_content(ModelContent::Text { text: text.clone() }, ts, ops);
                if let Some(t) = &mut self.turn {
                    t.output = Some(text);
                }
                self.merge_late_answer(ops);
                // Tool inputs have no IDs and may differ from hook arguments;
                // they do not create a second copy of the native tool span.
            }
        }
    }
    fn merge_late_answer(&mut self, ops: &mut Vec<SpanOp>) {
        let Some(turn) = self.turn.as_ref().filter(|t| t.end.is_some()).cloned() else {
            return;
        };
        let mut row = self.row(turn.id, self.root.clone(), "", SpanType::Task);
        row.output = turn.output.map(|s| json!(s));
        row.metadata = Some(json!({"late_output_enrichment":true}));
        row.late_merge_key = Some(format!(
            "cursor-late-answer:{}:{}",
            row.span_id,
            ids::span_id(
                &self.namespace,
                &row.output.as_ref().unwrap_or(&Value::Null).to_string()
            )
        ));
        ops.push(SpanOp::Merge(row));
    }
    fn subagent_start(&mut self, e: &Envelope, hook: &SubagentStartHook, ops: &mut Vec<SpanOp>) {
        let id = hook.subagent_id.as_str();
        if self.subagents.contains_key(id) {
            return;
        }
        self.ensure_turn(e.ts_ms, None, None, "hook_order", ops);
        let spawn = hook.tool_call_id.as_deref();
        let Some(turn) = spawn
            .and_then(|call| self.tools.get(call).or_else(|| self.completed.get(call)))
            .map(|tool| tool.turn.clone())
            .or_else(|| self.turn.as_ref().map(|turn| turn.id.clone()))
        else {
            return;
        };
        let mut row = self.row(
            ids::span_id(&self.namespace, &format!("subagent:{id}")),
            turn,
            "Cursor subagent",
            SpanType::Task,
        );
        row.start_ms = Some(e.ts_ms);
        row.input = Some(user_prompt(&hook.task));
        row.metadata = Some(
            json!({"subagent_id":id,"spawning_tool_call_id":spawn,"model":hook.subagent_model,"subagent_type":hook.subagent_type,"recursive_activity_verified":false}),
        );
        if self.subagents.len() >= MAX_OPEN_TOOLS {
            return;
        }
        self.subagents.insert(id.into(), row.clone());
        ops.push(SpanOp::Insert(row));
    }
    fn subagent_stop(&mut self, e: &Envelope, hook: &SubagentStopHook, ops: &mut Vec<SpanOp>) {
        let status = hook.status.as_deref().unwrap_or("unknown");
        let error = matches!(status, "error" | "aborted").then(|| status.to_owned());
        let correlated_id = hook
            .subagent_id
            .as_deref()
            .filter(|id| self.subagents.contains_key(*id))
            .map(str::to_owned)
            .or_else(|| {
                if hook.subagent_id.is_some()
                    || (hook.task.is_none() && hook.subagent_type.is_none())
                {
                    return None;
                }
                let mut matching_ids = self.subagents.iter().filter_map(|(id, row)| {
                    let task_matches = hook
                        .task
                        .as_ref()
                        .is_none_or(|task| row.input.as_ref() == Some(&user_prompt(task)));
                    let type_matches = hook.subagent_type.as_ref().is_none_or(|kind| {
                        row.metadata
                            .as_ref()
                            .and_then(|metadata| metadata.get("subagent_type"))
                            .and_then(Value::as_str)
                            == Some(kind.as_str())
                    });
                    (task_matches && type_matches).then(|| id.clone())
                });
                let candidate = matching_ids.next()?;
                matching_ids.next().is_none().then_some(candidate)
            });
        if let Some(id) = correlated_id {
            if let Some(mut row) = self.subagents.remove(&id) {
                if let Some(duration) = hook.duration_ms.and_then(|ms| i64::try_from(ms).ok()) {
                    row.start_ms = Some(e.ts_ms.saturating_sub(duration));
                }
                row.end_ms = Some(e.ts_ms.max(row.start_ms.unwrap_or(e.ts_ms)));
                row.output = hook.summary.as_ref().map(|summary| json!(summary));
                let metadata = row.metadata.get_or_insert_with(|| json!({}));
                metadata["status"] = json!(status);
                if hook.subagent_id.is_none() {
                    metadata["stop_correlated_without_id"] = json!(true);
                }
                if let Some(duration) = hook.duration_ms {
                    metadata["native_duration_ms"] = json!(duration);
                }
                row.error = error;
                ops.push(SpanOp::Merge(row));
                return;
            }
        }
        // The documented stop payload omits an ID. If no unique open start is
        // available, retain the terminal result as an observation rather than
        // guessing which child it belongs to.
        self.ensure_turn(e.ts_ms, None, None, "hook_order", ops);
        let Some((id, parent)) = self.turn.as_ref().map(|turn| {
            let id = hook.subagent_id.clone().unwrap_or_else(|| {
                ids::span_id(
                    &self.namespace,
                    &format!(
                        "subagent-stop-observation:{}:{}:{}:{}:{}",
                        e.ts_ms,
                        status,
                        hook.subagent_type.as_deref().unwrap_or(""),
                        hook.task.as_deref().unwrap_or(""),
                        hook.summary.as_deref().unwrap_or("")
                    ),
                )
            });
            (id, turn.id.clone())
        }) else {
            return;
        };
        let mut row = self.row(
            ids::span_id(&self.namespace, &format!("subagent:{id}")),
            parent,
            "Cursor subagent",
            SpanType::Task,
        );
        let duration = hook.duration_ms.and_then(|ms| i64::try_from(ms).ok());
        row.start_ms = Some(duration.map_or(e.ts_ms, |duration| e.ts_ms.saturating_sub(duration)));
        row.end_ms = Some(e.ts_ms);
        row.input = hook.task.as_ref().map(|task| user_prompt(task));
        row.output = hook.summary.as_ref().map(|summary| json!(summary));
        row.metadata = Some(json!({
            "subagent_id": hook.subagent_id,
            "subagent_type": hook.subagent_type,
            "description": hook.description,
            "native_duration_ms": hook.duration_ms,
            "recursive_activity_verified": false,
            "start_time_estimated": true,
            "result_completeness": "terminal_observation_only",
            "stop_correlation": if hook.subagent_id.is_some() { "id_unmatched" } else { "ambiguous_or_missing_start" },
            "status": status,
        }));
        row.error = error;
        ops.push(SpanOp::Insert(row));
    }
    fn observe_active_model(&mut self, hook: &Hook) {
        // Only model activity contributes here. Session and prompt hooks
        // describe selection, and subagent hooks can describe a different run.
        let Some(turn) = self.turn.as_mut().filter(|turn| turn.end.is_none()) else {
            return;
        };
        let owner = hook
            .generation_id()
            .and_then(|generation| self.prompt_generations.get(generation));
        if let Some(model) = hook
            .usage_model()
            .filter(|_| owner.is_none_or(|owner| owner.id == turn.id))
        {
            turn.usage_model.observe(model);
        }
    }

    fn turn_usage(&mut self, hook: &Hook, usage: &TurnUsage, ops: &mut Vec<SpanOp>) {
        // Verified interactive CLI/desktop emissions are totals for one user
        // generation, repeated on response and stop. Merge, never sum.
        let Some((generation, mut turn)) = hook
            .generation_id()
            .and_then(|g| Some((g, self.prompt_generations.get(g)?.clone())))
        else {
            return;
        };
        let previous_model = turn.usage_model.clone();
        let current = self.turn.as_mut().filter(|current| current.id == turn.id);
        let closed = current.as_ref().is_none_or(|current| current.end.is_some());
        if let Some(current) = current {
            if let Some(model) = hook.usage_model() {
                current.usage_model.observe(model);
            }
            turn.usage_model = current.usage_model.clone();
        } else if let Some(model) = hook.usage_model() {
            turn.usage_model.observe(model);
        }
        let previous_usage = turn.usage.clone();
        usage.merge_into(&mut turn.usage);
        if turn.usage != previous_usage
            || (closed
                && turn.usage != TokenMetrics::default()
                && turn.usage_model != previous_model)
        {
            ops.push(self.turn_usage_row(&turn, closed));
        }
        self.prompt_generations.insert(generation.into(), turn);
    }

    fn turn_usage_row(&self, turn: &Turn, closed: bool) -> SpanOp {
        let mut row = self.row(
            turn.id.clone(),
            self.root.clone(),
            &format!("Turn {}", turn.ordinal),
            SpanType::Task,
        );
        let metrics = json!(turn.usage);
        // While the turn is running, later work may report another model.
        let metadata = if closed {
            turn.usage_model.metadata()
        } else {
            json!({"token_usage_scope":"turn"})
        };
        let usage_id = ids::span_id(&self.namespace, &json!([metrics, metadata]).to_string());
        row.metrics = Some(metrics);
        row.metadata = Some(metadata);
        // A stop/response can enrich a row already closed by a transcript boundary.
        row.late_merge_key = Some(format!("cursor-turn-usage:{}:{usage_id}", row.span_id));
        SpanOp::Merge(row)
    }
    fn reduce_hook(&mut self, e: &Envelope, hook: &Hook, ops: &mut Vec<SpanOp>) {
        // Deduplicate on the native payload as received, without daemon fields.
        let mut native = e.payload.clone();
        if let Some(map) = native.as_object_mut() {
            map.retain(|k, _| !k.starts_with("_bt_"));
        }
        let generation = hook.generation_id();
        let scope = if hook.tool_use_id().is_some() {
            "native_tool".to_string()
        } else if matches!(
            hook.kind,
            CursorHook::BeforeSubmitPrompt(_)
                | CursorHook::AfterAgentResponse(_)
                | CursorHook::Stop(_)
                | CursorHook::ImportStop(_)
        ) {
            generation
                .map(str::to_string)
                .unwrap_or_else(|| format!("capture:{}", e.ts_ms))
        } else if matches!(
            hook.kind,
            CursorHook::SessionStart
                | CursorHook::ImportStart(_)
                | CursorHook::SessionEnd(_)
                | CursorHook::Specialized(_)
        ) {
            format!("capture:{}", e.ts_ms)
        } else {
            self.turn.as_ref().map(|t| t.id.clone()).unwrap_or_default()
        };
        let fingerprint = format!(
            "hook:{}:{scope}:{}",
            e.event,
            ids::span_id(&self.namespace, &native.to_string())
        );
        if !self.seen.insert(fingerprint) {
            return;
        }
        match &hook.kind {
            CursorHook::BeforeSubmitPrompt(prompt) => self.prompt(e, hook, prompt, ops),
            CursorHook::Tool(phase, tool) => self.tool(e, hook, phase, tool, ops),
            CursorHook::AfterAgentThought(thought) => {
                self.model_content(
                    ModelContent::Thinking {
                        text: thought.text.clone(),
                    },
                    e.ts_ms,
                    ops,
                );
                self.observe_active_model(hook);
            }
            CursorHook::AfterAgentResponse(response) => {
                self.response(e, hook, response, &native, ops)
            }
            CursorHook::Stop(stop) => self.stop(e, hook, stop, &native, ops),
            CursorHook::ImportStop(stop) => self.import_stop(e, stop, ops),
            CursorHook::SessionEnd(end) => self.session_end(e, end, ops),
            CursorHook::SubagentStart(start) => self.subagent_start(e, start, ops),
            CursorHook::SubagentStop(stop) => self.subagent_stop(e, stop, ops),
            CursorHook::PreCompact => self.compact(e, native, ops),
            CursorHook::Specialized(specialized) => self.specialized(e, specialized, ops),
            CursorHook::SessionStart
            | CursorHook::ImportStart(_)
            | CursorHook::ImportCheckpoint
            | CursorHook::Other => {}
        }
    }
    fn response(
        &mut self,
        e: &Envelope,
        hook: &Hook,
        response: &ResponseHook,
        native: &Value,
        ops: &mut Vec<SpanOp>,
    ) {
        let owner = hook
            .generation_id()
            .and_then(|g| self.prompt_generations.get(g))
            .map(|t| t.id.clone());
        if let Some(owner) = owner
            .as_ref()
            .filter(|id| self.turn.as_ref().is_none_or(|t| &t.id != *id))
        {
            let mut row = self.row(owner.clone(), self.root.clone(), "", SpanType::Task);
            row.output = Some(json!(response.text));
            row.metadata = Some(
                json!({"late_output_enrichment":true,"historical_model_grouping_available":false}),
            );
            row.late_merge_key = Some(format!(
                "cursor-response:{}",
                ids::span_id(&self.namespace, &native.to_string())
            ));
            ops.push(SpanOp::Merge(row));
            self.mark_history_truncated();
            self.turn_usage(hook, &response.usage, ops);
            return;
        }
        let text = response.text.as_str();
        if self
            .turn
            .as_ref()
            .is_none_or(|t| t.output.as_deref() != Some(text))
        {
            let unseen = self
                .turn
                .as_ref()
                .and_then(|t| text.strip_prefix(&t.emitted_text))
                .unwrap_or(text);
            if !unseen.is_empty() {
                self.model_content(
                    ModelContent::Text {
                        text: unseen.to_owned(),
                    },
                    e.ts_ms,
                    ops,
                );
            }
            if let Some(t) = &mut self.turn {
                t.output = Some(text.into());
            }
        }
        if owner.is_none() {
            self.observe_active_model(hook);
        }
        self.turn_usage(hook, &response.usage, ops);
        self.close_model(e.ts_ms, ops);
        self.merge_late_answer(ops);
    }
    fn stop(
        &mut self,
        e: &Envelope,
        hook: &Hook,
        stop: &StopHook,
        native: &Value,
        ops: &mut Vec<SpanOp>,
    ) {
        self.turn_usage(hook, &stop.usage, ops);
        let prior = hook
            .generation_id()
            .and_then(|g| self.prompt_generations.get(g))
            .filter(|t| self.turn.as_ref().is_none_or(|current| current.id != t.id))
            .cloned();
        let Some(prior) = prior else {
            self.close_turn(e.ts_ms, Some(&stop.status), None, ops);
            return;
        };
        let mut row = self.row(prior.id, self.root.clone(), "", SpanType::Task);
        row.end_ms = Some(e.ts_ms.max(prior.start));
        row.metadata = Some(json!({"status":stop.status}));
        if matches!(stop.status.as_str(), "error" | "aborted") {
            row.error = Some(stop.status.clone());
        }
        row.late_merge_key = Some(format!(
            "cursor-stop:{}",
            ids::span_id(&self.namespace, &native.to_string())
        ));
        ops.push(SpanOp::Merge(row));
    }
    /// An imported transcript has no generation ids, so its end closes the
    /// active turn with the transcript's final status.
    fn import_stop(&mut self, e: &Envelope, stop: &ImportStopHook, ops: &mut Vec<SpanOp>) {
        self.close_turn(
            e.ts_ms,
            stop.status.as_deref(),
            stop.error_message.as_deref(),
            ops,
        );
    }
    fn session_end(&mut self, e: &Envelope, end: &SessionEndHook, ops: &mut Vec<SpanOp>) {
        self.close_turn(
            e.ts_ms,
            Some(&end.reason),
            end.error_message.as_deref(),
            ops,
        );
        let mut row = self.row(
            self.root.clone(),
            self.root.clone(),
            "Cursor session",
            SpanType::Task,
        );
        row.parent_span_ids = self.root_parents.clone();
        row.end_ms = Some(e.ts_ms);
        row.metadata = Some(json!({"status":end.reason,"final_status":end.final_status}));
        row.output = self
            .turn
            .as_ref()
            .and_then(|t| t.output.as_ref())
            .map(|s| json!(s));
        if end.reason == "error" {
            row.error = Some(
                end.error_message
                    .as_deref()
                    .unwrap_or("Cursor session failed")
                    .into(),
            );
        }
        ops.push(SpanOp::Merge(row));
    }
    fn compact(&mut self, e: &Envelope, native: Value, ops: &mut Vec<SpanOp>) {
        self.close_model(e.ts_ms, ops);
        self.compact_seq += 1;
        let mut row = self.row(
            ids::span_id(&self.namespace, &format!("compaction:{}", self.compact_seq)),
            self.root.clone(),
            "Cursor compaction requested",
            SpanType::Task,
        );
        row.start_ms = Some(e.ts_ms);
        row.input = Some(native);
        row.end_ms = Some(e.ts_ms);
        row.tags = Some(vec!["compaction".into()]);
        row.metadata = Some(
            json!({"observation_only":true,"completion_observed":false,"replacement_context_available":false}),
        );
        ops.push(SpanOp::Insert(row));
        // No observable replacement context: do not carry stale precompact
        // history forward as if it were the new model request.
        self.history = History {
            truncated: true,
            ..Default::default()
        };
    }
    fn enrich(&self, ops: &mut [SpanOp], _ctx: &SessionCtx) {
        self.git.enrich_rows(self.cwd.as_deref(), ops);
        for op in ops {
            let (SpanOp::Insert(row) | SpanOp::Merge(row)) = op;
            if let Some(metadata) = row.metadata.as_mut().and_then(Value::as_object_mut) {
                // Only the reviewed Cursor fields reach span metadata. Raw
                // correlation/enrichment fields remain in the durable journal.
                metadata.retain(|key, value| {
                    CURSOR_METADATA_FIELDS.contains(&key.as_str())
                        // A delayed conflicting model observation clears the
                        // model previously assigned to a turn's usage.
                        && (!value.is_null() || (key == "model" && row.metrics.is_some()))
                        && !(matches!(
                            key.as_str(),
                            "start_time_estimated"
                                | "history_truncated"
                                | "output_truncated"
                                | "is_interrupt"
                        ) && value == &json!(false))
                });
            }
        }
    }
}
impl AgentTranslator for CursorTranslator {
    fn handle(&mut self, e: &Envelope, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        anyhow::ensure!(
            self.pending.is_none(),
            "Cursor pending transcript work must be drained before the next hook"
        );
        // Decode before touching any state, so a payload in an unexpected
        // format leaves the translator where it was.
        let hook = Hook::decode(&e.event, &e.payload)?;
        let mut ops = Vec::new();
        self.root(e, &hook, ctx, &mut ops);
        if self.transcript_batch(e, &hook, &mut ops)? {
            self.reduce_hook(e, &hook, &mut ops);
        } else {
            self.pending = Some(e.clone());
        }
        self.enrich(&mut ops, ctx);
        Ok(ops)
    }
    fn drain_pending(&mut self, ctx: &SessionCtx) -> anyhow::Result<Option<Vec<SpanOp>>> {
        let Some(e) = self.pending.take() else {
            return Ok(None);
        };
        // `handle` already decoded this payload; decoding again is cheap.
        let hook = Hook::decode(&e.event, &e.payload)?;
        let mut ops = Vec::new();
        if self.transcript_batch(&e, &hook, &mut ops)? {
            self.reduce_hook(&e, &hook, &mut ops);
        } else {
            self.pending = Some(e);
        }
        self.enrich(&mut ops, ctx);
        Ok(Some(ops))
    }
    fn finalize(&mut self, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        let mut ops = Vec::new();
        self.close_turn(self.last_ms, Some("capture_ended"), None, &mut ops);
        let tools = std::mem::take(&mut self.tools);
        self.open_tool_order.clear();
        for (_, tool) in tools {
            self.incomplete_tool(tool, self.last_ms, &mut ops);
        }
        for (_, mut row) in std::mem::take(&mut self.subagents) {
            row.end_ms = Some(self.last_ms.max(row.start_ms.unwrap_or(self.last_ms)));
            row.metadata.get_or_insert_with(|| json!({}))["status"] = json!("incomplete");
            ops.push(SpanOp::Merge(row));
        }
        if self.started {
            ops.push(SpanOp::Merge(SpanRow {
                span_id: self.root.clone(),
                root_span_id: self.trace_root.clone(),
                parent_span_ids: self.root_parents.clone(),
                name: "Cursor session".into(),
                span_type: SpanType::Task,
                end_ms: Some(self.last_ms),
                ..Default::default()
            }));
        }
        self.enrich(&mut ops, ctx);
        Ok(ops)
    }
}
fn user_prompt(text: &str) -> Value {
    json!([{ "role": "user", "content": text }])
}

fn assistant_message(content: &[ModelContent]) -> Value {
    let mut text = String::new();
    let mut reasoning = Vec::new();
    let mut calls = Vec::new();
    for part in content {
        match part {
            ModelContent::Text { text: value } => text.push_str(value),
            ModelContent::Thinking { text: value } => {
                reasoning.push(json!({"type":"summary_text", "text":value}))
            }
            ModelContent::ToolUse { id, name, input } => calls.push(json!({
                "id": id, "type": "function",
                "function": {"name": name, "arguments": tool_result_content(input.as_ref())},
            })),
        }
    }
    let mut message = json!({"role":"assistant", "content":text});
    if !reasoning.is_empty() {
        message["reasoning"] = json!([{"type":"reasoning", "summary":reasoning}]);
    }
    if !calls.is_empty() {
        if text.is_empty() {
            message["content"] = Value::Null;
        }
        message["tool_calls"] = Value::Array(calls);
    }
    message
}

fn tool_result_content(value: Option<&Value>) -> String {
    match value {
        Some(Value::String(text)) => text.clone(),
        Some(value) => value.to_string(),
        None => String::new(),
    }
}

/// CLI saved messages wrap the submitted prompt in native timestamp/query tags.
/// Use the exact observed wrapper only for correlation with the prompt hook.
fn transcript_prompt(text: &str) -> &str {
    if text.starts_with("<timestamp>") {
        if let Some((_, query)) = text.split_once("</timestamp>\n<user_query>\n") {
            if let Some(query) = query.strip_suffix("\n</user_query>") {
                return query;
            }
        }
    }
    text
}
