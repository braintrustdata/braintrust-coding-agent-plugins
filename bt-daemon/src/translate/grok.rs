//! Grok transcript-authoritative translator.
//!
//! Hooks are wake-up and flush signals. `updates.jsonl` is the authoritative
//! trace data source; `events.jsonl` is independently tailed, best-effort tool
//! enrichment for legacy Grok. The unified CLI reports turns directly in hooks.

mod agent_host;

use super::git::GitMetadataCache;
use super::recent::{RecentMap, RecentSet};
use super::tool::nonempty_error_text;
use super::{
    local_username, AgentTranslator, SessionCtx, SpanOp, SpanRow, SpanType, TranslatorFactory,
};
use crate::agents::grok::HookTranscript;
use crate::agents::usage::CamelCaseUsage as NativeUsage;
use crate::ids;
use crate::json::Extensions;
use crate::transcript_mirror::{GrokReferences, Reference};
use crate::wire::Envelope;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

const CATCH_UP_BYTE_BUDGET: u64 = 64 * 1024;
const CATCH_UP_RECORD_BUDGET: usize = 256;
const MAX_RECORD_BYTES: usize = 1024 * 1024;
const CURSOR_TAIL_BYTES: usize = 128;
const MAX_OPEN_TOOLS: usize = 256;
const MAX_OUTPUT_CHUNKS: usize = 2_048;
const MAX_OUTPUT_BYTES: usize = 2 * 1024 * 1024;
const MAX_SYSTEM_PROMPT_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Clone, Default, Serialize, Deserialize)]
struct NativeRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    params: Option<NativeParams>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "type")]
    kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    duration_ms: Option<serde_json::Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ts: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    timestamp: Option<i64>,
    #[serde(flatten, deserialize_with = "crate::json::deserialize_extensions")]
    extra: Extensions,
}
#[derive(Clone, Default, Serialize, Deserialize)]
struct NativeParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    update: Option<NativeUpdate>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "_meta")]
    meta: Option<NativeMeta>,
    #[serde(flatten, deserialize_with = "crate::json::deserialize_extensions")]
    extra: Extensions,
}
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct NativeUpdate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    session_update: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "_meta")]
    meta: Option<NativeMeta>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::agents::schema::deserialize_present"
    )]
    content: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    title: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::agents::schema::deserialize_present"
    )]
    raw_input: Option<Value>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::agents::schema::deserialize_present"
    )]
    raw_output: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    usage: Option<NativeUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none", rename = "prompt_id")]
    prompt_id: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "stop_reason"
    )]
    stop_reason: Option<String>,
    #[serde(flatten, deserialize_with = "crate::json::deserialize_extensions")]
    extra: Extensions,
}
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct NativeMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prompt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prompt_index: Option<PromptIndex>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stream_start_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    agent_timestamp_ms: Option<i64>,
    #[serde(flatten, deserialize_with = "crate::json::deserialize_extensions")]
    extra: Extensions,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum PromptIndex {
    Text(String),
    Number(serde_json::Number),
}

impl TranslatorFactory for crate::agents::Grok {
    fn create(&self, session_id: &str) -> Box<dyn AgentTranslator> {
        Box::new(GrokTranslator::new(session_id, GitMetadataCache::shared()))
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct BoundedOutput {
    values: Vec<Value>,
    bytes: usize,
    omitted_chunks: u64,
    omitted_bytes: u64,
}

impl BoundedOutput {
    fn push(&mut self, value: Value) {
        let bytes = serde_json::to_vec(&value)
            .map(|encoded| encoded.len())
            .unwrap_or(MAX_OUTPUT_BYTES.saturating_add(1));
        if self.values.len() >= MAX_OUTPUT_CHUNKS
            || self.bytes.saturating_add(bytes) > MAX_OUTPUT_BYTES
        {
            self.omitted_chunks = self.omitted_chunks.saturating_add(1);
            self.omitted_bytes = self.omitted_bytes.saturating_add(bytes as u64);
            return;
        }
        self.bytes += bytes;
        self.values.push(value);
    }

    fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    fn add_truncation_metadata(&self, metadata: &mut Map<String, Value>, prefix: &str) {
        if self.omitted_chunks == 0 {
            return;
        }
        metadata.insert(format!("{prefix}_truncated"), json!(true));
        metadata.insert(
            format!("{prefix}_omitted_chunks"),
            json!(self.omitted_chunks),
        );
        metadata.insert(format!("{prefix}_omitted_bytes"), json!(self.omitted_bytes));
    }

    fn message_content(&self) -> Option<Value> {
        if self.values.is_empty() {
            None
        } else if self.values.iter().all(Value::is_string) {
            let mut text = String::with_capacity(self.bytes);
            for value in &self.values {
                if let Value::String(chunk) = value {
                    text.push_str(chunk);
                }
            }
            Some(Value::String(text))
        } else if self.values.len() == 1 {
            self.values.first().cloned()
        } else {
            Some(Value::Array(self.values.clone()))
        }
    }

    fn into_value(self) -> Value {
        Value::Array(self.values)
    }

    fn into_message_content(self) -> Value {
        if self.values.iter().all(Value::is_string) {
            let mut text = String::with_capacity(self.bytes);
            for value in self.values {
                if let Value::String(chunk) = value {
                    text.push_str(&chunk);
                }
            }
            Value::String(text)
        } else if self.values.len() == 1 {
            self.values.into_iter().next().unwrap_or(Value::Null)
        } else {
            Value::Array(self.values)
        }
    }
}
#[derive(Serialize, Deserialize)]
struct OpenTurn {
    span_id: String,
    key: String,
    model: Option<String>,
    prompt_id: Option<String>,
    llm_span_ids: Vec<String>,
    user_input: BoundedOutput,
    user_input_dirty: bool,
    assistant_output: BoundedOutput,
    /// Retirement saved this open turn before its defensive finalize marked
    /// it incomplete. A native completion must clear that marker.
    #[serde(default)]
    retired_before_completion: bool,
}
#[derive(Serialize, Deserialize)]
struct TurnCompletion {
    metrics: Option<Value>,
    error: Option<String>,
    late_merge_key: Option<String>,
}
#[derive(Serialize, Deserialize)]
struct OpenLlm {
    span_id: String,
    parent_span_id: String,
    prompt_id: Option<String>,
    stream_start_ms: Option<i64>,
    output: BoundedOutput,
    reasoning: BoundedOutput,
    start_ms: i64,
    last_ms: i64,
}
#[derive(Serialize, Deserialize)]
struct OpenTool {
    span_id: String,
    parent_span_id: String,
    start_ms: i64,
    #[serde(default)]
    skill_read: Option<SkillRead>,
}
#[derive(Serialize, Deserialize)]
struct CompletedTool {
    span_id: String,
    parent_span_id: String,
    end_ms: i64,
    terminal_update_seen: bool,
    /// The terminal update already recorded a native failure message.
    failure_recorded: bool,
    #[serde(default)]
    skill_read: Option<SkillRead>,
}

#[derive(Serialize, Deserialize)]
struct SkillRead {
    tool_name: String,
    skill: super::tool::SkillLoad,
}

impl SkillRead {
    fn from_update(update: &NativeUpdate) -> Option<Self> {
        #[derive(Deserialize)]
        struct ReadInput<'a> {
            path: &'a str,
        }

        let tool_name = update
            .title
            .as_deref()
            .filter(|name| *name == "read_file")?;
        let input = ReadInput::deserialize(update.raw_input.as_ref()?).ok()?;
        Some(Self {
            tool_name: tool_name.to_owned(),
            skill: super::tool::skill_file_load(input.path)?,
        })
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct TranscriptCursor {
    path: Option<String>,
    offset: u64,
    partial: Vec<u8>,
    discarding_oversize: bool,
    tail: Vec<u8>,
}

impl TranscriptCursor {
    fn reset(&mut self, path: &str) {
        self.path = Some(path.to_string());
        self.offset = 0;
        self.partial.clear();
        self.discarding_oversize = false;
        self.tail.clear();
    }

    fn remember(&mut self, bytes: &[u8]) {
        self.tail.extend_from_slice(bytes);
        if self.tail.len() > CURSOR_TAIL_BYTES {
            self.tail.drain(..self.tail.len() - CURSOR_TAIL_BYTES);
        }
    }
}
#[derive(Serialize, Deserialize)]
struct TranscriptRecord {
    end_offset: u64,
    value: NativeRecord,
}
#[derive(Serialize, Deserialize)]
struct TranscriptBatch {
    cursor: TranscriptCursor,
    records: Vec<TranscriptRecord>,
    complete: bool,
    reset: bool,
}

#[derive(Clone, Serialize, Deserialize)]
struct PendingWork {
    event: Envelope,
}
#[derive(Serialize, Deserialize)]
struct GrokTranslator {
    session_id: String,
    session_span_id: String,
    root_span_id: String,
    session_parent_span_ids: Vec<String>,
    root_open: bool,
    root_closed: bool,
    root_generation: u32,
    turn_seq: u32,
    current_turn: Option<OpenTurn>,
    open_llm: Option<OpenLlm>,
    open_tools: BTreeMap<String, OpenTool>,
    completed_tools: RecentMap<String, CompletedTool>,
    pending_tool_events: RecentMap<String, NativeRecord>,
    emitted_turns: RecentSet<String>,
    emitted_chunks: RecentSet<String>,
    updates: TranscriptCursor,
    events: TranscriptCursor,
    system_prompt: Option<String>,
    first_llm_span_id: Option<String>,
    first_llm_parent_span_id: Option<String>,
    first_llm_user_input: Option<Value>,
    pending: Option<PendingWork>,
    #[serde(default)]
    agent_host: bool,
    #[serde(default)]
    pending_prompt: Option<agent_host::PendingPrompt>,
    cwd: Option<String>,
    /// Latest session title captured with a hook.
    #[serde(default)]
    session_title: Option<String>,
    /// Name last merged onto the session root.
    #[serde(default)]
    session_name: Option<String>,
    #[serde(skip, default = "GitMetadataCache::shared")]
    git: Arc<GitMetadataCache>,
    last_ts_ms: i64,
}

impl GrokTranslator {
    fn new(session_id: &str, git: Arc<GitMetadataCache>) -> Self {
        let root = ids::span_id(session_id, "session");
        Self {
            session_id: session_id.to_string(),
            session_span_id: root.clone(),
            root_span_id: root,
            session_parent_span_ids: Vec::new(),
            root_open: false,
            root_closed: false,
            root_generation: 0,
            turn_seq: 0,
            current_turn: None,
            open_llm: None,
            open_tools: BTreeMap::new(),
            completed_tools: RecentMap::default(),
            pending_tool_events: RecentMap::default(),
            emitted_turns: RecentSet::default(),
            emitted_chunks: RecentSet::default(),
            updates: TranscriptCursor::default(),
            events: TranscriptCursor::default(),
            system_prompt: None,
            first_llm_span_id: None,
            first_llm_parent_span_id: None,
            first_llm_user_input: None,
            pending: None,
            agent_host: false,
            pending_prompt: None,
            cwd: None,
            session_title: None,
            session_name: None,
            git,
            last_ts_ms: 0,
        }
    }

    fn reset_transcript_state(&mut self) {
        self.turn_seq = 0;
        self.current_turn = None;
        self.open_llm = None;
        self.open_tools.clear();
        self.completed_tools = RecentMap::default();
        self.pending_tool_events = RecentMap::default();
        self.emitted_turns.clear();
        self.emitted_chunks.clear();
        self.first_llm_span_id = None;
        self.first_llm_parent_span_id = None;
        self.first_llm_user_input = None;
        self.last_ts_ms = 0;
    }

    fn ensure_root(&mut self, ts_ms: i64, event: &Envelope, ops: &mut Vec<SpanOp>) {
        if self.root_open {
            return;
        }
        if self.root_closed {
            self.root_closed = false;
            self.root_open = true;
            self.root_generation = self.root_generation.saturating_add(1);
            ops.push(SpanOp::Merge(SpanRow {
                span_id: self.session_span_id.clone(),
                root_span_id: self.root_span_id.clone(),
                parent_span_ids: self.session_parent_span_ids.clone(),
                end_ms: Some(ts_ms),
                metadata: Some(json!({
                    "resumed": true,
                    "resume_generation": self.root_generation
                })),
                late_merge_key: Some(format!("session:resume:{}", self.root_generation)),
                ..Default::default()
            }));
            return;
        }
        self.root_span_id = self.session_span_id.clone();
        self.session_parent_span_ids.clear();
        self.root_open = true;

        let mut metadata = serde_json::Map::new();
        metadata.retain(|key, _| !key.starts_with("_bt_"));
        metadata.insert("source".into(), json!("grok"));
        metadata.insert("session_id".into(), json!(self.session_id));
        let (name, trace_source) = if self.agent_host {
            ("Grok Build TUI", "hook")
        } else {
            ("Grok", "session_transcript")
        };
        metadata.insert("trace_source".into(), json!(trace_source));
        metadata.insert("username".into(), json!(local_username()));
        for field in ["cwd", "workspaceRoot", "permissionMode", "transcriptPath"] {
            if let Some(value) = event.payload.get(field) {
                metadata.insert(field.into(), value.clone());
            }
        }
        if let Some(version) = &event.source_version {
            metadata.insert("grok_version".into(), json!(version));
        }
        if let Some(version) = &event.plugin_version {
            metadata.insert("plugin_version".into(), json!(version));
        }
        ops.push(SpanOp::Insert(SpanRow {
            span_id: self.session_span_id.clone(),
            root_span_id: self.root_span_id.clone(),
            parent_span_ids: self.session_parent_span_ids.clone(),
            name: name.into(),
            span_type: SpanType::Task,
            start_ms: Some(ts_ms),
            metadata: Some(Value::Object(metadata)),
            ..Default::default()
        }));
    }

    /// Rename the session root to the latest captured title once the root
    /// exists. Grok's automatic titles and `/rename` both rewrite the same
    /// field, so the title applied last wins regardless of its source.
    fn sync_session_name(&mut self, ops: &mut Vec<SpanOp>) {
        if !(self.root_open || self.root_closed) {
            return;
        }
        let Some(title) = &self.session_title else {
            return;
        };
        if self.session_name.as_ref() == Some(title) {
            return;
        }
        self.session_name = Some(title.clone());
        ops.push(SpanOp::Merge(SpanRow {
            span_id: self.session_span_id.clone(),
            root_span_id: self.root_span_id.clone(),
            parent_span_ids: self.session_parent_span_ids.clone(),
            name: title.clone(),
            ..Default::default()
        }));
    }

    fn sync_user_input(&mut self, ops: &mut Vec<SpanOp>) {
        let session_span_id = self.session_span_id.clone();
        let Some(turn) = self.current_turn.as_mut() else {
            return;
        };
        if !turn.user_input_dirty {
            return;
        }
        let turn_span_id = turn.span_id.clone();
        let first_llm_parent = self.first_llm_parent_span_id.clone();
        let input = turn.user_input.message_content();
        let mut metadata = Map::new();
        turn.user_input
            .add_truncation_metadata(&mut metadata, "input");
        turn.user_input_dirty = false;
        ops.push(SpanOp::Merge(SpanRow {
            span_id: turn.span_id.clone(),
            root_span_id: self.root_span_id.clone(),
            parent_span_ids: vec![session_span_id],
            input: input.clone(),
            metadata: (!metadata.is_empty()).then_some(Value::Object(metadata)),
            ..Default::default()
        }));

        if self.turn_seq == 1 {
            self.first_llm_user_input = input;
            if let Some(span_id) = self.first_llm_span_id.clone() {
                let mut metadata = Map::new();
                add_first_llm_input_metadata(
                    &mut metadata,
                    self.system_prompt.is_some(),
                    self.first_llm_user_input.is_some(),
                );
                ops.push(SpanOp::Merge(SpanRow {
                    span_id,
                    root_span_id: self.root_span_id.clone(),
                    parent_span_ids: vec![first_llm_parent
                        .clone()
                        .unwrap_or_else(|| turn_span_id.clone())],
                    input: first_llm_input(
                        self.system_prompt.as_deref(),
                        self.first_llm_user_input.as_ref(),
                    ),
                    metadata: Some(Value::Object(metadata)),
                    ..Default::default()
                }));
            }
        }
    }

    fn process_update(
        &mut self,
        record: &NativeRecord,
        record_end_offset: u64,
        event: &Envelope,
        ts_ms: i64,
        ops: &mut Vec<SpanOp>,
    ) {
        let Some(params) = record.params.as_ref() else {
            return;
        };
        let Some(update) = params.update.as_ref() else {
            return;
        };
        let Some(kind) = update.session_update.as_deref() else {
            return;
        };
        // Each listener notification is a complete prompt. Without a native
        // ID, identical text can be submitted in separate turns.
        let unidentified_hook_prompt = self.agent_host
            && kind == "user_message_chunk"
            && update
                .meta
                .as_ref()
                .and_then(|meta| meta.prompt_id.as_ref())
                .is_none();
        if !unidentified_hook_prompt
            && matches!(
                kind,
                "user_message_chunk" | "agent_thought_chunk" | "agent_message_chunk"
            )
        {
            if kind != "user_message_chunk" && self.current_turn.is_none() {
                return;
            }
            let serialized = serde_json::to_value(record)
                .and_then(|value| serde_json::to_string(&value))
                .unwrap_or_default();
            let chunk_identity = if kind == "user_message_chunk" {
                serialized
            } else {
                format!("{record_end_offset}:{serialized}")
            };
            let chunk_key = ids::span_id(&self.session_id, &format!("chunk:{chunk_identity}"));
            if !self.emitted_chunks.insert(chunk_key) {
                return;
            }
        }
        self.last_ts_ms = self.last_ts_ms.max(ts_ms);
        if kind != "user_message_chunk" {
            self.sync_user_input(ops);
        }
        match kind {
            "user_message_chunk" => {
                let meta = update.meta.as_ref().or(params.meta.as_ref());
                let next_number = self.turn_seq.saturating_add(1);
                let turn_key = turn_key(meta, next_number);
                if self
                    .current_turn
                    .as_ref()
                    .is_some_and(|turn| turn.key == turn_key)
                {
                    if let Some(content) = update.content.as_ref() {
                        let Some(turn) = self.current_turn.as_mut() else {
                            return;
                        };
                        turn.user_input.push(content_value(content));
                        turn.user_input_dirty = true;
                    }
                    return;
                }
                if self.emitted_turns.contains(&turn_key) {
                    return;
                }
                self.emitted_turns.insert(turn_key.clone());
                self.close_incomplete_turn(ts_ms, "new_turn", None, false, false, ops);
                self.ensure_root(ts_ms, event, ops);
                self.turn_seq = next_number;
                let span_id = ids::span_id(&self.session_id, &format!("turn:{turn_key}"));
                let model = meta.and_then(|m| m.model_id.clone());
                let prompt_id = meta.and_then(|m| m.prompt_id.clone());
                let mut user_input = BoundedOutput::default();
                if let Some(content) = update.content.as_ref() {
                    user_input.push(content_value(content));
                }
                let input = user_input.message_content();
                if self.first_llm_span_id.is_none() {
                    self.first_llm_user_input = input.clone();
                }
                ops.push(SpanOp::Insert(SpanRow {
                    span_id: span_id.clone(),
                    root_span_id: self.root_span_id.clone(),
                    parent_span_ids: vec![self.session_span_id.clone()],
                    name: format!("Turn {}", self.turn_seq),
                    span_type: SpanType::Task,
                    is_turn: true,
                    start_ms: Some(ts_ms),
                    input,
                    metadata: Some(json!({"transcript_turn_key": turn_key})),
                    turn_span_id: Some(span_id.clone()),
                    ..Default::default()
                }));
                self.current_turn = Some(OpenTurn {
                    span_id,
                    key: turn_key,
                    model,
                    prompt_id,
                    llm_span_ids: Vec::new(),
                    user_input,
                    user_input_dirty: false,
                    assistant_output: BoundedOutput::default(),
                    retired_before_completion: false,
                });
            }
            "agent_thought_chunk" | "agent_message_chunk" => {
                if self.current_turn.is_none() {
                    return;
                }
                let meta = params.meta.as_ref().or(update.meta.as_ref());
                let prompt_id = meta.and_then(|m| m.prompt_id.clone());
                let stream_start_ms = meta.and_then(|m| m.stream_start_ms);
                let needs_new = self.open_llm.as_ref().is_none_or(|llm| {
                    identities_differ(
                        llm.prompt_id.as_deref(),
                        llm.stream_start_ms,
                        prompt_id.as_deref(),
                        stream_start_ms,
                    )
                });
                if needs_new {
                    let boundary_ms = stream_start_ms.unwrap_or(ts_ms);
                    self.close_llm(
                        boundary_ms,
                        "new_stream",
                        Some("llm:new_stream".into()),
                        ops,
                    );
                    let Some(turn) = self.current_turn.as_ref() else {
                        return;
                    };
                    let sequence = turn.llm_span_ids.len() + 1;
                    let llm_parent_span_id = turn.span_id.clone();
                    let turn_key = turn.key.clone();
                    let model = turn.model.clone().unwrap_or_else(|| "Grok".into());
                    let identity_prompt = prompt_id.as_deref().unwrap_or("unknown");
                    let identity_stream = stream_start_ms
                        .map(|value| value.to_string())
                        .unwrap_or_else(|| "unknown".into());
                    let span_id = ids::span_id(
                        &self.session_id,
                        &format!(
                            "turn:{turn_key}:llm:{identity_prompt}:{identity_stream}:{sequence}"
                        ),
                    );
                    let is_first_llm = self.first_llm_span_id.is_none();
                    let input = if is_first_llm {
                        self.first_llm_span_id = Some(span_id.clone());
                        self.first_llm_parent_span_id = Some(llm_parent_span_id.clone());
                        first_llm_input(
                            self.system_prompt.as_deref(),
                            self.first_llm_user_input.as_ref(),
                        )
                    } else {
                        None
                    };
                    let mut metadata = Map::new();
                    metadata.insert("model".into(), json!(model.clone()));
                    metadata.insert("trace_source".into(), json!("session_transcript"));
                    metadata.insert("input_unavailable".into(), json!(true));
                    metadata.insert("llm_sequence".into(), json!(sequence));
                    metadata.insert("transcript_turn_key".into(), json!(turn_key));
                    if is_first_llm {
                        add_first_llm_input_metadata(
                            &mut metadata,
                            self.system_prompt.is_some(),
                            self.first_llm_user_input.is_some(),
                        );
                    }
                    if let Some(prompt_id) = &prompt_id {
                        metadata.insert("prompt_id".into(), json!(prompt_id));
                    }
                    if let Some(stream_start_ms) = stream_start_ms {
                        metadata.insert("stream_start_ms".into(), json!(stream_start_ms));
                        metadata.insert("boundary_source".into(), json!("streamStartMs"));
                    }
                    ops.push(SpanOp::Insert(SpanRow {
                        span_id: span_id.clone(),
                        root_span_id: self.root_span_id.clone(),
                        parent_span_ids: vec![llm_parent_span_id.clone()],
                        turn_span_id: Some(llm_parent_span_id.clone()),
                        name: format!("{model} call {sequence}"),
                        span_type: SpanType::Llm,
                        start_ms: Some(boundary_ms),
                        input,
                        metadata: Some(Value::Object(metadata)),
                        ..Default::default()
                    }));
                    if let Some(turn) = self.current_turn.as_mut() {
                        turn.llm_span_ids.push(span_id.clone());
                    }
                    self.open_llm = Some(OpenLlm {
                        span_id,
                        parent_span_id: llm_parent_span_id,
                        prompt_id: prompt_id.clone(),
                        stream_start_ms,
                        output: BoundedOutput::default(),
                        reasoning: BoundedOutput::default(),
                        start_ms: boundary_ms,
                        last_ms: ts_ms.max(boundary_ms),
                    });
                } else if let Some(llm) = self.open_llm.as_mut() {
                    if llm.prompt_id.is_none() {
                        llm.prompt_id = prompt_id.clone();
                    }
                    if llm.stream_start_ms.is_none() {
                        llm.stream_start_ms = stream_start_ms;
                    }
                }
                if let (Some(prompt_id), Some(turn)) = (prompt_id, self.current_turn.as_mut()) {
                    turn.prompt_id.get_or_insert(prompt_id);
                }
                let is_reasoning = kind == "agent_thought_chunk";
                if let Some(content) = update.content.as_ref() {
                    if let Some(llm) = self.open_llm.as_mut() {
                        llm.last_ms = llm.last_ms.max(ts_ms);
                        if is_reasoning {
                            llm.reasoning.push(content_value(content));
                        } else {
                            llm.output.push(content_value(content));
                        }
                    }
                    if !is_reasoning {
                        if let Some(turn) = self.current_turn.as_mut() {
                            turn.assistant_output.push(content.clone());
                        }
                    }
                }
            }
            "tool_call" => {
                self.close_llm(ts_ms, "tool_call", Some("llm:tool_call".into()), ops);
                let Some(tool_parent_span_id) =
                    self.current_turn.as_ref().map(|turn| turn.span_id.clone())
                else {
                    return;
                };
                let Some(call_id) = update.tool_call_id.as_deref() else {
                    return;
                };
                if self.open_tools.contains_key(call_id) {
                    return;
                }
                let call_key = call_id.to_string();
                if let Some(completed) = self.completed_tools.remove(&call_key) {
                    self.completed_tools.insert(call_key, completed);
                    return;
                }
                self.evict_open_tool_if_needed(ts_ms, ops);
                let span_id = ids::span_id(&self.session_id, &format!("tool:{call_id}"));
                let name = update.title.as_deref().unwrap_or("Tool").to_string();
                ops.push(SpanOp::Insert(SpanRow {
                    span_id: span_id.clone(),
                    root_span_id: self.root_span_id.clone(),
                    parent_span_ids: vec![tool_parent_span_id.clone()],
                    turn_span_id: Some(tool_parent_span_id.clone()),
                    name,
                    span_type: SpanType::Tool,
                    start_ms: Some(ts_ms),
                    input: update.raw_input.as_ref().cloned(),
                    metadata: Some(json!({"tool_call_id": call_id})),
                    ..Default::default()
                }));
                self.open_tools.insert(
                    call_key,
                    OpenTool {
                        span_id,
                        parent_span_id: tool_parent_span_id,
                        start_ms: ts_ms,
                        skill_read: SkillRead::from_update(update),
                    },
                );
            }
            "tool_call_update" => {
                self.close_llm(ts_ms, "tool_update", Some("llm:tool_update".into()), ops);
                let Some(call_id) = update.tool_call_id.as_deref() else {
                    return;
                };
                let status = update.status.as_deref();
                if !matches!(status, Some("completed" | "failed" | "error" | "cancelled")) {
                    return;
                }
                let call_key = call_id.to_string();
                let (tool, allow_late_merge) = if let Some(tool) = self.open_tools.remove(call_id) {
                    (tool, false)
                } else if let Some(completed) = self.completed_tools.remove(&call_key) {
                    if completed.terminal_update_seen {
                        self.completed_tools.insert(call_key, completed);
                        return;
                    }
                    (
                        OpenTool {
                            span_id: completed.span_id,
                            parent_span_id: completed.parent_span_id,
                            start_ms: completed.end_ms,
                            skill_read: completed.skill_read,
                        },
                        true,
                    )
                } else {
                    let Some(turn) = self.current_turn.as_ref() else {
                        return;
                    };
                    let span_id = ids::span_id(&self.session_id, &format!("tool:{call_id}"));
                    let parent_span_id = turn.span_id.clone();
                    ops.push(SpanOp::Insert(SpanRow {
                        span_id: span_id.clone(),
                        root_span_id: self.root_span_id.clone(),
                        parent_span_ids: vec![parent_span_id.clone()],
                        turn_span_id: Some(parent_span_id.clone()),
                        name: update.title.as_deref().unwrap_or("Tool").to_string(),
                        span_type: SpanType::Tool,
                        start_ms: Some(ts_ms),
                        input: update.raw_input.as_ref().cloned(),
                        metadata: Some(json!({
                            "tool_call_id": call_id,
                            "missing_start": true
                        })),
                        ..Default::default()
                    }));
                    (
                        OpenTool {
                            span_id,
                            parent_span_id,
                            start_ms: ts_ms,
                            skill_read: None,
                        },
                        false,
                    )
                };
                let end_ms = ts_ms.max(tool.start_ms);
                let failed = matches!(status, Some("failed" | "error"));
                self.completed_tools.insert(
                    call_key.clone(),
                    CompletedTool {
                        span_id: tool.span_id.clone(),
                        parent_span_id: tool.parent_span_id.clone(),
                        end_ms,
                        terminal_update_seen: true,
                        failure_recorded: failed,
                        skill_read: None,
                    },
                );
                let cancelled = status == Some("cancelled");
                let mut metadata = Map::new();
                if let Some(kind) = update.kind.as_ref() {
                    metadata.insert("kind".into(), json!(kind));
                }
                if let Some(status) = status {
                    metadata.insert("status".into(), json!(status));
                }
                if cancelled {
                    metadata.insert("cancelled".into(), json!(true));
                }
                let mut name = String::new();
                if status == Some("completed") {
                    if let Some(read) = SkillRead::from_update(update).or(tool.skill_read) {
                        name = read.skill.display_name();
                        metadata.insert("tool_name".into(), json!(read.tool_name));
                        read.skill.insert_metadata(&mut metadata, &[]);
                    }
                }
                if allow_late_merge {
                    metadata.insert("incomplete".into(), json!(false));
                    metadata.insert("close_reason".into(), json!("tool_call_update"));
                }
                ops.push(SpanOp::Merge(SpanRow {
                    span_id: tool.span_id,
                    name,
                    root_span_id: self.root_span_id.clone(),
                    parent_span_ids: vec![tool.parent_span_id],
                    end_ms: Some(end_ms),
                    output: update
                        .raw_output
                        .as_ref()
                        .or(update.content.as_ref())
                        .cloned(),
                    error: failed.then(|| {
                        tool_failure_text(update)
                            .unwrap_or_else(|| format!("Grok tool {}", status.unwrap_or("failed")))
                    }),
                    metadata: (!metadata.is_empty()).then_some(Value::Object(metadata)),
                    late_merge_key: allow_late_merge.then(|| "tool:terminal_update".to_string()),
                    ..Default::default()
                }));
                self.apply_pending_tool_event(&call_key, ops);
            }
            "turn_completed" => {
                let Some(turn) = self.current_turn.as_ref() else {
                    return;
                };
                let usage = update.usage.as_ref();
                let metrics = usage.map(usage_metrics);
                let native_model_calls = usage.and_then(|value| value.model_calls);
                let reconstructed_model_calls = turn.llm_span_ids.len() as u64;
                if let (Some(llm_span_id), Some(metrics)) = (turn.llm_span_ids.last(), &metrics) {
                    ops.push(SpanOp::Merge(SpanRow {
                        span_id: llm_span_id.clone(),
                        root_span_id: self.root_span_id.clone(),
                        parent_span_ids: vec![turn.span_id.clone()],
                        metrics: Some(metrics.clone()),
                        metadata: Some(json!({
                            "usage_scope": "turn",
                            "usage_attribution": "last_llm"
                        })),
                        late_merge_key: Some("llm:turn_usage".into()),
                        ..Default::default()
                    }));
                }
                let mut metadata = Map::new();
                if let Some(prompt_id) = update.prompt_id.as_ref() {
                    metadata.insert("prompt_id".into(), json!(prompt_id));
                }
                if let Some(stop_reason) = update.stop_reason.as_ref() {
                    metadata.insert("stop_reason".into(), json!(stop_reason));
                }
                if let Some(model_usage) = usage.and_then(|value| value.model_usage.as_ref()) {
                    metadata.insert("model_usage".into(), json!(model_usage));
                }
                if native_model_calls.is_some_and(|native| native != reconstructed_model_calls) {
                    metadata.insert(
                        "model_call_count_mismatch".into(),
                        json!({
                            "native": native_model_calls,
                            "reconstructed": reconstructed_model_calls
                        }),
                    );
                }
                if let (Some(expected), Some(actual)) =
                    (turn.prompt_id.as_deref(), update.prompt_id.as_deref())
                {
                    if expected != actual {
                        metadata.insert(
                            "prompt_id_mismatch".into(),
                            json!({"observed": expected, "completed": actual}),
                        );
                    }
                }
                // Span metadata merges key by key, so the retirement
                // finalize's `incomplete: true` survives unless overwritten.
                if turn.retired_before_completion {
                    metadata.insert("incomplete".into(), json!(false));
                }
                self.close_turn(
                    ts_ms,
                    "turn_completed",
                    metadata,
                    TurnCompletion {
                        metrics,
                        error: None,
                        late_merge_key: Some("turn_completed".into()),
                    },
                    ops,
                );
            }
            _ => {}
        }
    }

    fn process_event(&mut self, record: &NativeRecord, ops: &mut Vec<SpanOp>) {
        if record.kind.as_deref() != Some("tool_completed") {
            return;
        }
        let Some(call_id) = record.tool_call_id.as_deref() else {
            return;
        };
        let key = call_id.to_string();
        let Some(completed) = self.completed_tools.remove(&key) else {
            self.pending_tool_events.insert(key, record.clone());
            return;
        };
        let native_end_ms = record_ts_ms(record).unwrap_or(completed.end_ms);
        let end_ms = native_end_ms.max(completed.end_ms);
        let span_id = completed.span_id.clone();
        self.completed_tools.insert(
            key,
            CompletedTool {
                span_id: completed.span_id,
                parent_span_id: completed.parent_span_id.clone(),
                end_ms,
                terminal_update_seen: completed.terminal_update_seen,
                failure_recorded: completed.failure_recorded,
                skill_read: completed.skill_read,
            },
        );
        let outcome = record.outcome.as_deref();
        let cancelled = matches!(outcome, Some("cancelled" | "canceled"));
        // Keep the precise message from the terminal update instead of
        // overwriting it with the hook's bare outcome.
        let failed =
            !cancelled && !matches!(outcome, Some("success") | None) && !completed.failure_recorded;
        let mut metadata = Map::new();
        if let Some(duration) = record.duration_ms.as_ref() {
            metadata.insert("duration_ms".into(), json!(duration));
        }
        if let Some(outcome) = record.outcome.as_ref() {
            metadata.insert("outcome".into(), json!(outcome));
        }
        if cancelled {
            metadata.insert("cancelled".into(), json!(true));
        }
        ops.push(SpanOp::Merge(SpanRow {
            span_id,
            root_span_id: self.root_span_id.clone(),
            parent_span_ids: vec![completed.parent_span_id],
            end_ms: Some(end_ms),
            metadata: Some(Value::Object(metadata)),
            error: failed.then(|| format!("Grok tool outcome: {}", outcome.unwrap_or("error"))),
            late_merge_key: Some("tool:event_completion".into()),
            ..Default::default()
        }));
    }

    fn apply_pending_tool_event(&mut self, call_id: &String, ops: &mut Vec<SpanOp>) {
        if let Some(record) = self.pending_tool_events.remove(call_id) {
            self.process_event(&record, ops);
        }
    }

    fn close_llm(
        &mut self,
        end_ms: i64,
        reason: &str,
        late_merge_key: Option<String>,
        ops: &mut Vec<SpanOp>,
    ) {
        let Some(llm) = self.open_llm.take() else {
            return;
        };
        let mut metadata = Map::new();
        metadata.insert("close_reason".into(), json!(reason));
        llm.output.add_truncation_metadata(&mut metadata, "output");
        llm.reasoning
            .add_truncation_metadata(&mut metadata, "reasoning");
        let has_reasoning = !llm.reasoning.is_empty();
        let mut output = json!({
            "role": "assistant",
            "content": llm.output.into_message_content(),
        });
        if has_reasoning {
            output["reasoning"] = json!([{
                "id": "reasoning",
                "content": llm.reasoning.into_message_content(),
            }]);
        }
        ops.push(SpanOp::Merge(SpanRow {
            span_id: llm.span_id,
            root_span_id: self.root_span_id.clone(),
            parent_span_ids: vec![llm.parent_span_id],
            end_ms: Some(end_ms.max(llm.last_ms).max(llm.start_ms)),
            output: Some(Value::Array(vec![output])),
            metadata: Some(Value::Object(metadata)),
            late_merge_key,
            ..Default::default()
        }));
    }

    fn evict_open_tool_if_needed(&mut self, end_ms: i64, ops: &mut Vec<SpanOp>) {
        if self.open_tools.len() < MAX_OPEN_TOOLS {
            return;
        }
        let Some(call_id) = self.open_tools.keys().next().cloned() else {
            return;
        };
        let Some(tool) = self.open_tools.remove(&call_id) else {
            return;
        };
        let end_ms = end_ms.max(tool.start_ms);
        self.completed_tools.insert(
            call_id.clone(),
            CompletedTool {
                span_id: tool.span_id.clone(),
                parent_span_id: tool.parent_span_id.clone(),
                end_ms,
                terminal_update_seen: false,
                failure_recorded: false,
                skill_read: tool.skill_read,
            },
        );
        ops.push(SpanOp::Merge(SpanRow {
            span_id: tool.span_id,
            root_span_id: self.root_span_id.clone(),
            parent_span_ids: vec![tool.parent_span_id],
            end_ms: Some(end_ms),
            metadata: Some(json!({
                "incomplete": true,
                "close_reason": "open_tool_limit"
            })),
            ..Default::default()
        }));
        self.apply_pending_tool_event(&call_id, ops);
    }

    fn close_tools(&mut self, end_ms: i64, reason: &str, ops: &mut Vec<SpanOp>) {
        for (call_id, tool) in std::mem::take(&mut self.open_tools) {
            let end_ms = end_ms.max(tool.start_ms);
            self.completed_tools.insert(
                call_id.clone(),
                CompletedTool {
                    span_id: tool.span_id.clone(),
                    parent_span_id: tool.parent_span_id.clone(),
                    end_ms,
                    terminal_update_seen: false,
                    failure_recorded: false,
                    skill_read: tool.skill_read,
                },
            );
            ops.push(SpanOp::Merge(SpanRow {
                span_id: tool.span_id,
                root_span_id: self.root_span_id.clone(),
                parent_span_ids: vec![tool.parent_span_id],
                end_ms: Some(end_ms),
                metadata: Some(json!({"incomplete": true, "close_reason": reason})),
                ..Default::default()
            }));
            self.apply_pending_tool_event(&call_id, ops);
        }
    }

    fn close_turn(
        &mut self,
        end_ms: i64,
        reason: &str,
        mut metadata: Map<String, Value>,
        completion: TurnCompletion,
        ops: &mut Vec<SpanOp>,
    ) {
        self.sync_user_input(ops);
        let end_ms = end_ms.max(self.last_ts_ms);
        let late_merge_key = completion.late_merge_key.as_deref();
        self.close_llm(
            end_ms,
            reason,
            late_merge_key.map(|key| format!("llm:{key}")),
            ops,
        );
        self.close_tools(end_ms, reason, ops);
        let Some(turn) = self.current_turn.take() else {
            return;
        };
        metadata.insert("close_reason".into(), json!(reason));
        turn.assistant_output
            .add_truncation_metadata(&mut metadata, "assistant_output");
        ops.push(SpanOp::Merge(SpanRow {
            span_id: turn.span_id,
            root_span_id: self.root_span_id.clone(),
            parent_span_ids: vec![self.session_span_id.clone()],
            end_ms: Some(end_ms),
            output: Some(turn.assistant_output.into_value()),
            metadata: Some(Value::Object(metadata)),
            metrics: completion.metrics,
            error: completion.error,
            late_merge_key: late_merge_key.map(|key| format!("turn:{key}")),
            ..Default::default()
        }));
    }

    fn close_incomplete_turn(
        &mut self,
        end_ms: i64,
        reason: &str,
        error: Option<String>,
        cancelled: bool,
        allow_late_merge: bool,
        ops: &mut Vec<SpanOp>,
    ) {
        if self.current_turn.is_none() {
            return;
        }
        let mut metadata = Map::new();
        metadata.insert("incomplete".into(), json!(true));
        if cancelled {
            metadata.insert("cancelled".into(), json!(true));
        }
        self.close_turn(
            end_ms,
            reason,
            metadata,
            TurnCompletion {
                metrics: None,
                error,
                late_merge_key: allow_late_merge.then(|| reason.to_string()),
            },
            ops,
        );
    }

    fn process_system_prompt(&mut self, reference: Option<&Reference>, ops: &mut Vec<SpanOp>) {
        if self.system_prompt.is_some() {
            return;
        }
        let prompt = match read_text_snapshot(reference) {
            Ok(prompt) => prompt,
            Err(error) => {
                tracing::debug!(
                    session_id = %self.session_id,
                    error = %error,
                    "Grok system prompt snapshot unavailable"
                );
                return;
            }
        };
        let Some(prompt) = prompt else {
            return;
        };
        let Some(input) = first_llm_input(Some(&prompt), self.first_llm_user_input.as_ref()) else {
            return;
        };
        self.system_prompt = Some(prompt);
        if let Some(span_id) = self.first_llm_span_id.clone() {
            let mut metadata = Map::new();
            add_first_llm_input_metadata(&mut metadata, true, self.first_llm_user_input.is_some());
            ops.push(SpanOp::Merge(SpanRow {
                span_id,
                root_span_id: self.root_span_id.clone(),
                parent_span_ids: self.first_llm_parent_span_id.clone().into_iter().collect(),
                input: Some(input),
                metadata: Some(Value::Object(metadata)),
                ..Default::default()
            }));
        }
    }

    fn process_event_enrichment(
        &mut self,
        reference: Option<&Reference>,
        ops: &mut Vec<SpanOp>,
    ) -> bool {
        let Some(reference) = reference else {
            return true;
        };
        let events = match read_new_records(Some(reference), &self.events) {
            Ok(events) => events,
            Err(error) => {
                tracing::debug!(
                    session_id = %self.session_id,
                    error = %error,
                    "Grok events transcript enrichment unavailable"
                );
                return true;
            }
        };
        if events.reset {
            self.pending_tool_events = RecentMap::default();
        }
        let complete = events.complete;
        self.events = events.cursor;
        for record in events.records {
            self.process_event(&record.value, ops);
        }
        complete
    }

    fn process_transcripts(
        &mut self,
        event: &Envelope,
        mirrors: Option<&GrokReferences>,
    ) -> anyhow::Result<(Vec<SpanOp>, bool)> {
        let mut ops = Vec::new();
        let Some(mirrors) = mirrors else {
            return Ok((ops, true));
        };
        // Updates are authoritative and advance before optional event
        // enrichment. Both fixed captured boundaries are drained before a
        // terminal hook is finalized.
        let updates = read_new_records(mirrors.updates.as_ref(), &self.updates)?;
        if updates.reset {
            self.reset_transcript_state();
        }
        let updates_complete = updates.complete;
        self.updates = updates.cursor;
        self.process_system_prompt(mirrors.system_prompt.as_ref(), &mut ops);
        for record in updates.records {
            let ts_ms = record_ts_ms(&record.value).unwrap_or(event.ts_ms);
            self.process_update(&record.value, record.end_offset, event, ts_ms, &mut ops);
        }
        let events_complete = self.process_event_enrichment(mirrors.events.as_ref(), &mut ops);
        Ok((ops, updates_complete && events_complete))
    }

    fn finish_hook(&mut self, event: &Envelope, ops: &mut Vec<SpanOp>) {
        let terminal_ms = self.last_ts_ms.max(event.ts_ms);
        match event.event.as_str() {
            // Transcript `turn_completed` is authoritative. A passive stop hook
            // can race the final transcript write, so closing here would make
            // later catch-up records lose their turn parent.
            "Stop" | "stop" => {}
            "StopFailure" | "stop_failure" => {
                self.last_ts_ms = terminal_ms;
                self.close_incomplete_turn(
                    terminal_ms,
                    event.event.as_str(),
                    Some("Grok turn failed".into()),
                    false,
                    true,
                    ops,
                );
            }
            "StopCancelled" | "stop_cancelled" => {
                self.last_ts_ms = terminal_ms;
                self.close_incomplete_turn(
                    terminal_ms,
                    event.event.as_str(),
                    None,
                    true,
                    true,
                    ops,
                );
            }
            "SessionEnd" | "session_end" => {
                self.last_ts_ms = terminal_ms;
                self.close_incomplete_turn(
                    terminal_ms,
                    event.event.as_str(),
                    None,
                    false,
                    true,
                    ops,
                );
                if self.root_open {
                    self.root_open = false;
                    self.root_closed = true;
                    ops.push(SpanOp::Merge(SpanRow {
                        span_id: self.session_span_id.clone(),
                        root_span_id: self.root_span_id.clone(),
                        parent_span_ids: self.session_parent_span_ids.clone(),
                        end_ms: Some(terminal_ms),
                        late_merge_key: Some(format!("session:terminal:{}", self.root_generation)),
                        ..Default::default()
                    }));
                }
            }
            _ => {}
        }
    }
}

impl AgentTranslator for GrokTranslator {
    fn handle(&mut self, event: &Envelope, _ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        anyhow::ensure!(
            self.pending.is_none(),
            "Grok translator has pending catch-up work; drain it before handling another event"
        );
        if let Some(cwd) = event.payload.get("cwd").and_then(Value::as_str) {
            self.cwd = Some(cwd.to_string());
        }
        let transcript = HookTranscript::decode(&event.payload)?;
        if let Some(title) = transcript
            .session_title
            .as_deref()
            .map(str::trim)
            .filter(|title| !title.is_empty())
        {
            self.session_title = Some(title.to_owned());
        }
        self.agent_host |= transcript.is_agent_host();
        let (mut ops, complete) = if self.agent_host {
            (self.process_agent_host_hook(event)?, true)
        } else {
            if transcript.path().is_some() || transcript.mirrors.is_some() {
                self.pending_prompt = None;
            } else if matches!(
                event.event.as_str(),
                "UserPromptSubmit" | "user_prompt_submit"
            ) {
                // The first prompt can precede the transcript path. Legacy
                // hooks may omit these fields and are reduced from transcripts.
                self.pending_prompt = agent_host::PendingPrompt::decode(event).ok();
            }
            self.process_transcripts(event, transcript.mirrors.as_ref())?
        };
        self.sync_session_name(&mut ops);
        if complete {
            self.finish_hook(event, &mut ops);
        } else {
            self.pending = Some(PendingWork {
                event: event.clone(),
            });
        }
        self.git.enrich_rows(self.cwd.as_deref(), &mut ops);
        Ok(ops)
    }

    fn drain_pending(&mut self, _ctx: &SessionCtx) -> anyhow::Result<Option<Vec<SpanOp>>> {
        let Some(pending) = self.pending.clone() else {
            return Ok(None);
        };
        let transcript = HookTranscript::decode(&pending.event.payload)?;
        let (mut ops, complete) =
            self.process_transcripts(&pending.event, transcript.mirrors.as_ref())?;
        self.sync_session_name(&mut ops);
        if complete {
            self.pending = None;
            self.finish_hook(&pending.event, &mut ops);
        }
        self.git.enrich_rows(self.cwd.as_deref(), &mut ops);
        Ok(Some(ops))
    }

    fn prepare_retirement(&mut self) {
        if let Some(turn) = &mut self.current_turn {
            turn.retired_before_completion = true;
        }
    }

    fn finalize(&mut self, _ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        anyhow::ensure!(
            self.pending.is_none(),
            "Grok translator has pending catch-up work; drain it before finalizing"
        );
        let mut ops = Vec::new();
        self.close_incomplete_turn(self.last_ts_ms, "finalize", None, false, false, &mut ops);
        if self.root_open {
            self.root_open = false;
            self.root_closed = true;
            ops.push(SpanOp::Merge(SpanRow {
                span_id: self.session_span_id.clone(),
                root_span_id: self.root_span_id.clone(),
                parent_span_ids: self.session_parent_span_ids.clone(),
                end_ms: Some(self.last_ts_ms),
                late_merge_key: Some(format!("session:finalize:{}", self.root_generation)),
                ..Default::default()
            }));
        }
        self.git.enrich_rows(self.cwd.as_deref(), &mut ops);
        Ok(ops)
    }
}

fn first_llm_input(system_prompt: Option<&str>, user_message: Option<&Value>) -> Option<Value> {
    let mut messages = Vec::with_capacity(2);
    if let Some(system_prompt) = system_prompt {
        messages.push(json!({"role": "system", "content": system_prompt}));
    }
    if let Some(user_message) = user_message {
        messages.push(json!({"role": "user", "content": user_message}));
    }
    (!messages.is_empty()).then_some(Value::Array(messages))
}

fn add_first_llm_input_metadata(
    metadata: &mut Map<String, Value>,
    has_system_prompt: bool,
    has_user_message: bool,
) {
    if has_system_prompt {
        metadata.insert("system_prompt_included".into(), json!(true));
    }
    if has_user_message {
        metadata.insert("user_message_included".into(), json!(true));
    }
    let scope = match (has_system_prompt, has_user_message) {
        (true, true) => Some("system_and_user"),
        (true, false) => Some("system_prompt_only"),
        (false, true) => Some("user_message_only"),
        (false, false) => None,
    };
    if let Some(scope) = scope {
        metadata.insert("input_scope".into(), json!(scope));
    }
}

fn read_text_snapshot(reference: Option<&Reference>) -> anyhow::Result<Option<String>> {
    let Some(reference) = reference else {
        return Ok(None);
    };
    let Some(path) = reference.read_path() else {
        return Ok(None);
    };
    let mut file = std::fs::File::open(path)?;
    let file_len = file.metadata()?.len();
    let through = reference.through.unwrap_or(file_len);
    anyhow::ensure!(
        file_len >= through,
        "Grok system prompt mirror {path} is shorter than captured boundary {through}"
    );
    anyhow::ensure!(
        through <= MAX_SYSTEM_PROMPT_BYTES,
        "Grok system prompt exceeds {MAX_SYSTEM_PROMPT_BYTES} bytes"
    );
    let mut bytes = vec![0; through as usize];
    file.read_exact(&mut bytes)?;
    let prompt = String::from_utf8(bytes)?;
    Ok((!prompt.is_empty()).then_some(prompt))
}

fn read_new_records(
    reference: Option<&Reference>,
    cursor: &TranscriptCursor,
) -> anyhow::Result<TranscriptBatch> {
    let Some(reference) = reference else {
        return Ok(TranscriptBatch {
            cursor: cursor.clone(),
            records: Vec::new(),
            complete: true,
            reset: false,
        });
    };
    let Some(path) = reference.read_path() else {
        return Ok(TranscriptBatch {
            cursor: cursor.clone(),
            records: Vec::new(),
            complete: true,
            reset: false,
        });
    };

    let captured_through = reference.through;
    let mut file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound && captured_through == Some(0) =>
        {
            let mut next = cursor.clone();
            if next.path.as_deref() != Some(path) || next.offset != 0 {
                next.reset(path);
            }
            return Ok(TranscriptBatch {
                cursor: next,
                records: Vec::new(),
                complete: true,
                reset: false,
            });
        }
        Err(error) => return Err(error.into()),
    };
    let file_len = file.metadata()?.len();
    let through = captured_through.unwrap_or(file_len);
    anyhow::ensure!(
        file_len >= through,
        "Grok transcript mirror {path} is shorter than captured boundary {through}"
    );

    let mut next = cursor.clone();
    let should_reset = next.path.as_deref() != Some(path)
        || next.offset > through
        || !cursor_tail_matches(&mut file, &next)?;
    let reset = should_reset && next.path.is_some();
    if should_reset {
        next.reset(path);
    }
    if next.offset == through {
        return Ok(TranscriptBatch {
            cursor: next,
            records: Vec::new(),
            complete: true,
            reset,
        });
    }

    file.seek(SeekFrom::Start(next.offset))?;
    let read_len = (through - next.offset).min(CATCH_UP_BYTE_BUDGET) as usize;
    let mut bytes = vec![0; read_len];
    file.read_exact(&mut bytes)?;
    let read_from = next.offset;

    let mut records = Vec::new();
    let mut completed_lines = 0usize;
    let mut consumed = 0usize;
    for byte in bytes.iter().copied() {
        consumed += 1;
        if next.discarding_oversize {
            if byte == b'\n' {
                next.discarding_oversize = false;
                completed_lines += 1;
            }
        } else if byte == b'\n' {
            if next.partial.last() == Some(&b'\r') {
                next.partial.pop();
            }
            if let Ok(value) = serde_json::from_slice(&next.partial) {
                records.push(TranscriptRecord {
                    end_offset: read_from.saturating_add(consumed as u64),
                    value,
                });
            }
            next.partial.clear();
            completed_lines += 1;
        } else if next.partial.len() < MAX_RECORD_BYTES {
            next.partial.push(byte);
        } else {
            next.partial.clear();
            next.discarding_oversize = true;
        }

        if completed_lines >= CATCH_UP_RECORD_BUDGET {
            break;
        }
    }
    next.offset = next.offset.saturating_add(consumed as u64);
    next.remember(&bytes[..consumed]);
    let complete = next.offset == through;
    if complete && !next.discarding_oversize && !next.partial.is_empty() {
        if let Ok(value) = serde_json::from_slice(&next.partial) {
            records.push(TranscriptRecord {
                end_offset: next.offset,
                value,
            });
            next.partial.clear();
        }
    }

    Ok(TranscriptBatch {
        complete,
        cursor: next,
        records,
        reset,
    })
}

fn cursor_tail_matches(
    file: &mut std::fs::File,
    cursor: &TranscriptCursor,
) -> anyhow::Result<bool> {
    if cursor.offset == 0 || cursor.tail.is_empty() {
        return Ok(true);
    }
    if cursor.offset < cursor.tail.len() as u64 {
        return Ok(false);
    }
    file.seek(SeekFrom::Start(cursor.offset - cursor.tail.len() as u64))?;
    let mut observed = vec![0; cursor.tail.len()];
    if file.read_exact(&mut observed).is_err() {
        return Ok(false);
    }
    Ok(observed == cursor.tail)
}

fn turn_key(meta: Option<&NativeMeta>, sequence: u32) -> String {
    if let Some(prompt_id) = meta.and_then(|value| value.prompt_id.as_deref()) {
        return format!("prompt:{prompt_id}");
    }
    if let Some(index) = meta.and_then(|value| value.prompt_index.as_ref()) {
        if let Ok(index) = serde_json::to_string(index) {
            return format!("prompt-index:{index}");
        }
    }
    format!("sequence:{sequence}")
}

fn identities_differ(
    open_prompt_id: Option<&str>,
    open_stream_start_ms: Option<i64>,
    prompt_id: Option<&str>,
    stream_start_ms: Option<i64>,
) -> bool {
    matches!((open_prompt_id, prompt_id), (Some(open), Some(next)) if open != next)
        || matches!(
            (open_stream_start_ms, stream_start_ms),
            (Some(open), Some(next)) if open != next
        )
}

fn record_ts_ms(record: &NativeRecord) -> Option<i64> {
    record
        .params
        .as_ref()
        .and_then(|params| params.meta.as_ref())
        .and_then(|meta| meta.agent_timestamp_ms)
        .or_else(|| {
            record
                .ts
                .as_deref()
                .and_then(|ts| chrono::DateTime::parse_from_rfc3339(ts).ok())
                .map(|ts| ts.timestamp_millis())
        })
        .or_else(|| record.timestamp.map(|seconds| seconds.saturating_mul(1000)))
}

fn content_value(content: &Value) -> Value {
    content
        .get("text")
        .cloned()
        .unwrap_or_else(|| content.clone())
}

fn usage_metrics(usage: &NativeUsage) -> Value {
    let mut metrics = Map::new();
    if let Some(value) = &usage.input_tokens {
        metrics.insert("prompt_tokens".into(), json!(value));
    }
    if let Some(value) = &usage.output_tokens {
        metrics.insert("completion_tokens".into(), json!(value));
    }
    if let Some(value) = &usage.total_tokens {
        metrics.insert("tokens".into(), json!(value));
    }
    if let Some(value) = &usage.cached_read_tokens {
        metrics.insert("prompt_cached_tokens".into(), json!(value));
    }
    if let Some(value) = &usage.cache_creation_tokens {
        metrics.insert("prompt_cache_creation_tokens".into(), json!(value));
    }
    if let Some(value) = &usage.reasoning_tokens {
        metrics.insert("completion_reasoning_tokens".into(), json!(value));
    }
    if let Some(value) = &usage.api_duration_ms {
        metrics.insert("api_duration_ms".into(), json!(value));
    }
    if let Some(value) = &usage.cost_usd_ticks {
        metrics.insert("cost_usd_ticks".into(), json!(value));
    }
    if let Some(value) = &usage.model_calls {
        metrics.insert("model_calls".into(), json!(value));
    }
    Value::Object(metrics)
}

/// Grok's readable failure text is in ACP `content`; `rawOutput` is its
/// serialized `ToolOutput` enum, which only carries text in a variant payload.
fn tool_failure_text(update: &NativeUpdate) -> Option<String> {
    let raw = update.raw_output.as_ref();
    if let Some(raw) = raw.filter(|raw| raw["type"] == "Bash") {
        if raw["timed_out"] == true {
            return Some("Command timed out".into());
        }
        if let Some(signal) = raw["signal"].as_str() {
            return Some(format!("Command terminated by signal {signal}"));
        }
    }
    if let Some(text) = update.content.as_ref().and_then(nonempty_error_text) {
        return Some(text);
    }
    let raw = raw?;
    // Variant payloads such as `{"type":"ReadFile","FileNotFound":"..."}` or,
    // for MCP, `{"type":"MCP","output":{"Error":"..."}}`.
    let variant = |value: &Value| {
        value.as_object()?.iter().find_map(|(key, value)| {
            if key.starts_with(|c: char| c.is_ascii_uppercase()) {
                nonempty_error_text(value)
            } else {
                None
            }
        })
    };
    variant(raw)
        .or_else(|| variant(&raw["output"]))
        .or_else(|| nonempty_error_text(raw))
}
