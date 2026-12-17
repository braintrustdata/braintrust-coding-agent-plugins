//! Codex translator.
//!
//! Ported from the TS `trace-codex` event-processor. Codex hook events are only
//! *triggers*; the session transcript ("rollout" JSONL at `transcript_path`) is
//! the source of truth for LLM calls, token usage, and execution order. On each
//! hook event this reads the relevant transcript from a saved byte offset and
//! turns new records into spans.
//!
//! Hierarchy: root (session, task) → turn (task) → { llm, tool } spans.
//! Subagents get their own transcript *scope* whose turns hang under a
//! `subagent` root span that is a sibling of the `spawn_agent` tool span (both
//! under the spawning turn). Compaction turns are relabeled `compaction` with a
//! synthetic llm span showing the before/after context.
//!
//! Turn-terminal transcript *polling* (TS waits up to 10s for a late
//! `task_complete`) is replaced by re-reading on the next event and on
//! `flush()`. Native turn ids keep those late records correlated even when a
//! newer turn has already started.

use super::git::GitMetadataCache;
use super::recent::{RecentMap, RecentSet};
use super::tool::{
    add_tool_approval, compile_skill_regex, explicit_skill_metadata, is_skill_name,
    prompt_skill_names, push_unique, tool_approval_metadata, SkillLoad, ToolApproval,
};
use super::{
    local_username, AgentTranslator, SessionCtx, SpanOp, SpanRow, SpanType, TranslatorFactory,
};
use crate::agents::usage::SnakeCaseUsage;
use crate::ids;
use crate::transcript_mirror::TranscriptPayload;
use crate::wire::Envelope;
use regex::Regex;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

mod compact_hook;
mod payload_kind;
mod read_lines;
mod rollout_record;
mod session_start_hook;
mod subagent_start_hook;
mod turn_context_payload;
mod working_directory_payload;

use compact_hook::CompactHook;
use read_lines::read_new_lines;
use rollout_record::RolloutRecord;
use session_start_hook::SessionStartHook;
use subagent_start_hook::SubagentStartHook;
use turn_context_payload::TurnContextPayload;

mod tool_output;

const SPAWN_AGENT_TOOL: &str = "spawn_agent";
const MISSING_TOOL_OUTPUT_ERROR: &str = "Tool output missing before turn ended";
const MAX_OPEN_TOOL_SPAN_MS: i64 = 24 * 60 * 60 * 1000;
/// A hook can arrive after a daemon restart or against an existing rollout.
/// Keep a single translator batch small even when the unread suffix is large.
const CATCH_UP_BYTE_BUDGET: usize = 64 * 1024;

fn decode<T: DeserializeOwned>(value: &Value) -> Option<T> {
    serde_json::from_value(value.clone()).ok()
}

impl TranslatorFactory for crate::agents::Codex {
    fn create(&self, session_id: &str) -> Box<dyn AgentTranslator> {
        let root_span_id = ids::span_id(session_id, "root");
        Box::new(CodexTranslator {
            session_id: session_id.to_string(),
            root_span_id: root_span_id.clone(),
            effective_root_span_id: root_span_id,
            external_parent_span_id: None,
            root_opened: false,
            main_root_start_ms: None,
            first_observed_ms: None,
            session_source: None,
            permission_mode: None,
            root_cwd: None,
            main_path: None,
            // The main scope is created lazily once we learn its transcript path.
            scopes: HashMap::new(),
            spawn_turn_by_call_id: RecentMap::default(),
            turn_owners: RecentMap::default(),
            spawn_turn_by_agent_id: RecentMap::default(),
            compaction_trigger_by_turn: RecentMap::default(),
            compaction_spans: RecentSet::default(),
            pending: None,
            thread_name: None,
            emitted_thread_name: None,
            git: GitMetadataCache::shared(),
        })
    }
}

#[derive(PartialEq, Eq, Clone, Copy, Serialize, Deserialize)]
enum ScopeKind {
    Main,
    Subagent,
}
#[derive(Serialize, Deserialize)]
struct OpenTurn {
    turn_id: String,
    span_id: String,
    start_ms: i64,
    last_child_end_ms: Option<i64>,
    llm_seq: u32,
    explicit_skill_names: Vec<String>,
    input_source: Option<TurnInputSource>,
    native_prompt_seen: bool,
    #[serde(default)]
    request: Option<TurnRequest>,
    #[serde(default)]
    continuation: Option<TurnContinuation>,
}

#[derive(Serialize, Deserialize)]
enum TurnContinuation {
    Interrupted {
        span_id: String,
        request: Option<TurnRequest>,
    },
    Handoff {
        prompt_text: Option<String>,
    },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum TurnRequest {
    Text(String),
    // Keep normalized multimodal input intact, including native extension
    // blocks that the transcript parser preserves verbatim.
    Multimodal(Vec<Value>),
}

impl From<TurnRequest> for Value {
    fn from(request: TurnRequest) -> Value {
        match request {
            TurnRequest::Text(text) => Value::String(text),
            TurnRequest::Multimodal(parts) => Value::Array(parts),
        }
    }
}

#[derive(PartialEq, Eq, Clone, Copy, Serialize, Deserialize)]
enum TurnInputSource {
    Native,
    Authoritative,
}
#[derive(Serialize, Deserialize)]
struct OpenLlm {
    span_id: String,
    turn_id: String,
    start_ms: i64,
    last_output_ms: i64,
    output: Vec<Value>,
    output_preset: bool,
    /// Retirement saved this open LLM before its defensive finalize marked
    /// usage unavailable. A later `token_count` with usage must clear that.
    #[serde(default)]
    retired_before_close: bool,
}
#[derive(Serialize, Deserialize)]
struct OpenTool {
    span_id: String,
    turn_id: String,
    start_ms: i64,
    name: String,
    #[serde(default)]
    skill: Option<SkillLoad>,
    #[serde(default)]
    explicit_skill: bool,
    #[serde(default)]
    polling_session: Option<String>,
}
#[derive(Serialize, Deserialize)]
struct Scope {
    path: String,
    kind: ScopeKind,
    offset: u64,
    /// Parent span id for this scope's turn spans (main root, or subagent root).
    turn_parent_span_id: String,
    /// Whether this scope's session/root span has been emitted.
    root_created: bool,
    model: Option<String>,
    current_cwd: Option<String>,
    open_turns: Vec<OpenTurn>,
    #[serde(default)]
    pending_continuation: Option<TurnContinuation>,
    #[serde(default)]
    latest_turn_id: Option<String>,
    message_history: super::Messages,
    open_llm: Option<OpenLlm>,
    open_tools: HashMap<String, OpenTool>, // call_id -> native tool invocation
    #[serde(default)]
    running_skill_tools: RecentMap<String, OpenTool>,
    last_turn_end_ms: Option<i64>,
    last_turn_output: Option<Value>,
    turn_seq: u32,
    // Subagent-only:
    agent_id: Option<String>,
    agent_type: Option<String>,
    spawning_turn_span_id: Option<String>,
    /// User turn that owns this subagent's work; `None` for the main scope.
    owner_turn_span_id: Option<String>,
    subagent_ended: bool,
}

impl Scope {
    /// T3 injects provider handoff coverage and historical messages before the
    /// new native turn starts. Only the latest historical user request can
    /// explain a promptless continuation, and only if that run was interrupted.
    fn record_between_turns_user_message(&mut self, text: &str) {
        if self.kind != ScopeKind::Main || !self.open_turns.is_empty() {
            return;
        }
        if text.starts_with("Context handoff (delta_since_target_last_seen):\n")
            || text.starts_with("Context handoff (full_thread_summary):\n")
        {
            self.pending_continuation = Some(TurnContinuation::Handoff { prompt_text: None });
        } else if let Some((header, body)) = text.split_once('\n').filter(|(header, _)| {
            header.starts_with("[Historical user; user_message; ") && header.ends_with(']')
        }) {
            if let Some(TurnContinuation::Handoff { prompt_text }) = &mut self.pending_continuation
            {
                *prompt_text = (header.ends_with("; run-status=interrupted]") && !body.is_empty())
                    .then(|| body.to_owned());
            }
        } else if !is_injected_user_context(text) {
            self.pending_continuation = None;
        }
    }

    fn turn_owner(&self, turn_span_id: &str) -> String {
        self.owner_turn_span_id
            .clone()
            .unwrap_or_else(|| turn_span_id.to_owned())
    }
}
#[derive(Serialize, Deserialize)]
enum DeferredHook {
    None,
    PostToolUse(Value),
    SubagentStop {
        path: Option<String>,
        ts: i64,
    },
    Stop {
        is_main: bool,
        payload: Value,
        ts: i64,
    },
    PostCompact {
        payload: Value,
        ts: i64,
    },
}
#[derive(Serialize, Deserialize)]
enum PendingWork {
    Hook {
        path: String,
        hook_ts: i64,
        through_ms: Option<i64>,
        through_bytes: Option<u64>,
        after: DeferredHook,
    },
    CatchUp {
        paths: Vec<String>,
        bounds: Option<std::collections::HashMap<String, u64>>,
        next_path: usize,
        finalize: bool,
    },
}
#[derive(Serialize, Deserialize)]
struct CodexTranslator {
    session_id: String,
    /// The daemon-owned session row. Child spans always parent to this id.
    root_span_id: String,
    /// The destination trace root, which may be supplied by an attached parent.
    effective_root_span_id: String,
    external_parent_span_id: Option<String>,
    root_opened: bool,
    main_root_start_ms: Option<i64>,
    first_observed_ms: Option<i64>,
    session_source: Option<String>,
    permission_mode: Option<String>,
    root_cwd: Option<String>,
    main_path: Option<String>,
    scopes: HashMap<String, Scope>,
    spawn_turn_by_call_id: RecentMap<String, String>,
    spawn_turn_by_agent_id: RecentMap<String, String>,
    turn_owners: RecentMap<String, String>,
    compaction_trigger_by_turn: RecentMap<String, String>,
    compaction_spans: RecentSet<String>,
    pending: Option<PendingWork>,
    /// The latest thread name captured with this session's hooks.
    #[serde(default)]
    thread_name: Option<String>,
    /// The name last written to the main root span. A capture repeating it
    /// does not emit another rename.
    #[serde(default)]
    emitted_thread_name: Option<String>,
    #[serde(skip, default = "GitMetadataCache::shared")]
    git: Arc<GitMetadataCache>,
}

impl AgentTranslator for CodexTranslator {
    fn handle(&mut self, event: &Envelope, _ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        anyhow::ensure!(
            self.pending.is_none(),
            "Codex translator has pending catch-up work; drain it before handling another event"
        );
        self.first_observed_ms.get_or_insert(event.ts_ms);
        let payload = &event.payload;
        let mut ops = Vec::new();
        // Subagent hooks carry the parent's session id; a name captured for
        // any other thread never renames this session's root. Imports run
        // under a namespaced session id, so compare the native thread id.
        if let Some(captured) =
            crate::agents::codex::ThreadName::decode(payload).filter(|captured| {
                captured.thread_id == crate::ids::native_session_id(&event.session_id)
            })
        {
            self.thread_name = Some(captured.name);
        }

        // --- hook-specific side effects (before catch-up) ---
        match event.event.as_str() {
            "SessionStart" => {
                if let Some(hook) = decode::<SessionStartHook>(payload) {
                    self.session_source = hook.source;
                    self.permission_mode = hook.permission_mode;
                    self.update_open_main_root_source(&mut ops);
                }
            }
            "SubagentStart" => {
                if let Some(hook) = decode::<SubagentStartHook>(payload) {
                    self.handle_subagent_start(event, hook);
                }
            }
            "PreCompact" | "PostCompact" => {
                if let Some(hook) = decode::<CompactHook>(payload) {
                    self.record_compaction_trigger(event, hook, &mut ops);
                }
            }
            _ => {}
        }

        // --- pick the scope and catch up its transcript ---
        let agent_id = str_field(payload, "agent_id");
        let path = effective_transcript_path(event);

        if let Some(path) = path {
            if agent_id.is_none() {
                self.main_path.get_or_insert(path.clone());
                self.ensure_main_scope(&path);
            }
            let fields = TranscriptPayload::decode(payload)?;
            let import_through_ms = fields.import_through_ms;
            let through_bytes = fields.mirror.and_then(|mirror| mirror.through);
            let after = self.deferred_hook(event, agent_id.is_none());
            if self.catch_up_chunk(
                &path,
                event.ts_ms,
                import_through_ms,
                through_bytes,
                &mut ops,
            ) {
                self.finish_deferred_hook(after, &mut ops);
            } else {
                self.pending = Some(PendingWork::Hook {
                    path,
                    hook_ts: event.ts_ms,
                    through_ms: import_through_ms,
                    through_bytes,
                    after,
                });
            }
        } else {
            self.finish_deferred_hook(self.deferred_hook(event, agent_id.is_none()), &mut ops);
        }
        // A root opened during this catch-up already carries the name; an
        // existing root is renamed here. A root that opens during pending
        // catch-up picks the name up in `open_root`.
        self.rename_main_root(event.ts_ms, &mut ops);

        Ok(ops)
    }

    fn drain_pending(&mut self, _ctx: &SessionCtx) -> anyhow::Result<Option<Vec<SpanOp>>> {
        let Some(pending) = self.pending.take() else {
            return Ok(None);
        };
        let mut ops = Vec::new();
        match pending {
            PendingWork::Hook {
                path,
                hook_ts,
                through_ms,
                through_bytes,
                after,
            } => {
                if self.catch_up_chunk(&path, hook_ts, through_ms, through_bytes, &mut ops) {
                    self.finish_deferred_hook(after, &mut ops);
                } else {
                    self.pending = Some(PendingWork::Hook {
                        path,
                        hook_ts,
                        through_ms,
                        through_bytes,
                        after,
                    });
                }
            }
            PendingWork::CatchUp {
                paths,
                bounds,
                mut next_path,
                finalize,
            } => {
                while next_path < paths.len() {
                    let path = &paths[next_path];
                    if self.catch_up_chunk(
                        path,
                        0,
                        None,
                        bounds.as_ref().and_then(|b| b.get(path).copied()),
                        &mut ops,
                    ) {
                        if finalize {
                            if let Some(mut scope) = self.scopes.remove(path) {
                                self.close_dangling(&mut scope, None, &mut ops);
                                self.scopes.insert(path.clone(), scope);
                            }
                        }
                        next_path += 1;
                    }
                    // Return after any completed scope or a bounded partial read.
                    // This keeps catch-up over many scopes bounded as well.
                    if !ops.is_empty() || next_path < paths.len() {
                        self.pending = (next_path < paths.len()).then_some(PendingWork::CatchUp {
                            paths,
                            bounds,
                            next_path,
                            finalize,
                        });
                        break;
                    }
                }
            }
        }
        Ok(Some(ops))
    }

    fn checkpoint(&mut self, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        self.start_catch_up(ctx, false, None)
    }

    fn finalize(&mut self, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        self.start_catch_up(ctx, true, None)
    }

    fn prepare_retirement(&mut self) {
        for llm in self
            .scopes
            .values_mut()
            .filter_map(|scope| scope.open_llm.as_mut())
        {
            llm.retired_before_close = true;
        }
    }
    fn checkpoint_at(
        &mut self,
        ctx: &SessionCtx,
        bounds: &std::collections::HashMap<String, u64>,
    ) -> anyhow::Result<Vec<SpanOp>> {
        self.start_catch_up(ctx, false, Some(bounds))
    }
    fn finalize_at(
        &mut self,
        ctx: &SessionCtx,
        bounds: &std::collections::HashMap<String, u64>,
    ) -> anyhow::Result<Vec<SpanOp>> {
        self.start_catch_up(ctx, true, Some(bounds))
    }
}

impl CodexTranslator {
    fn turn_parent_span_ids(&self, turn_id: &str) -> Vec<String> {
        vec![ids::span_id(&self.session_id, &format!("turn:{turn_id}"))]
    }

    fn scope_root_parent_span_ids(&self, scope: &Scope) -> Vec<String> {
        match scope.kind {
            ScopeKind::Main => self.external_parent_span_id.clone().into_iter().collect(),
            ScopeKind::Subagent => vec![scope
                .spawning_turn_span_id
                .clone()
                .unwrap_or_else(|| self.root_span_id.clone())],
        }
    }

    fn start_catch_up(
        &mut self,
        ctx: &SessionCtx,
        finalize: bool,
        bounds: Option<&std::collections::HashMap<String, u64>>,
    ) -> anyhow::Result<Vec<SpanOp>> {
        anyhow::ensure!(
            self.pending.is_none(),
            "Codex translator has pending catch-up work; drain it before checkpointing"
        );
        // Re-read each scope to catch a late task_complete. Finalization also
        // closes dangling work whose terminal native event never arrived.
        let paths: Vec<String> = self.scopes.keys().cloned().collect();
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        self.pending = Some(PendingWork::CatchUp {
            paths,
            bounds: bounds.cloned(),
            next_path: 0,
            finalize,
        });
        Ok(self.drain_pending(ctx)?.unwrap_or_default())
    }

    fn ensure_main_scope(&mut self, path: &str) {
        if self.scopes.contains_key(path) {
            return;
        }
        let turn_parent = self.root_span_id.clone();
        self.scopes.insert(
            path.to_string(),
            Scope::new(path, ScopeKind::Main, turn_parent),
        );
    }

    /// Apply the latest captured thread name to an open main root. Whichever
    /// name, automatic or explicit, was captured last wins.
    fn rename_main_root(&mut self, ts_ms: i64, ops: &mut Vec<SpanOp>) {
        if !self.root_opened || self.thread_name == self.emitted_thread_name {
            return;
        }
        let Some(name) = self.thread_name.clone() else {
            return;
        };
        ops.push(SpanOp::Merge(SpanRow {
            span_id: self.root_span_id.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: self.external_parent_span_id.clone().into_iter().collect(),
            name: name.clone(),
            late_merge_key: Some(format!("session:name:{ts_ms}")),
            ..Default::default()
        }));
        self.emitted_thread_name = Some(name);
    }

    fn update_open_main_root_source(&self, ops: &mut Vec<SpanOp>) {
        let Some(source) = &self.session_source else {
            return;
        };
        if !self.root_opened {
            return;
        }
        let model = self
            .main_path
            .as_ref()
            .and_then(|path| self.scopes.get(path))
            .and_then(|scope| scope.model.clone());
        ops.push(SpanOp::Merge(SpanRow {
            span_id: self.root_span_id.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: self.external_parent_span_id.clone().into_iter().collect(),
            input: Some(json!({
                "model": model,
                "cwd": self.root_cwd,
                "source": source,
            })),
            metadata: Some(json!({
                "source": "codex",
                "session_source": source,
            })),
            ..Default::default()
        }));
    }

    fn record_compaction_trigger(
        &mut self,
        event: &Envelope,
        hook: CompactHook,
        ops: &mut Vec<SpanOp>,
    ) {
        let turn_id = hook.turn_id;
        let trigger = hook.trigger.unwrap_or_else(|| "manual".to_string());
        self.compaction_trigger_by_turn
            .insert(turn_id.clone(), trigger.clone());
        // Back-fill onto an already-built compaction span.
        if self.compaction_spans.remove(&turn_id) {
            self.compaction_trigger_by_turn.remove(&turn_id);
            let span_id = ids::span_id(&self.session_id, &format!("turn:{turn_id}"));
            let parent_span_ids = effective_transcript_path(event)
                .and_then(|path| self.scopes.get(&path))
                .map(|scope| vec![scope.turn_parent_span_id.clone()])
                .unwrap_or_else(|| vec![self.root_span_id.clone()]);
            ops.push(SpanOp::Merge(SpanRow {
                span_id,
                root_span_id: self.effective_root_span_id.clone(),
                parent_span_ids,
                metadata: Some(json!({ "compaction": { "trigger": trigger } })),
                ..Default::default()
            }));
        }
    }

    fn record_spawned_agent(&mut self, payload: &Value) {
        if str_field(payload, "tool_name").as_deref() != Some(SPAWN_AGENT_TOOL) {
            return;
        }
        let Some(call_id) = str_field(payload, "tool_use_id") else {
            return;
        };
        let agent_id = payload.get("tool_response").and_then(|r| match r {
            Value::String(s) => serde_json::from_str::<Value>(s)
                .ok()
                .and_then(|v| v.get("agent_id").and_then(Value::as_str).map(String::from)),
            Value::Object(_) => r.get("agent_id").and_then(Value::as_str).map(String::from),
            _ => None,
        });
        let Some(agent_id) = agent_id else { return };
        if let Some(turn_span) = self.spawn_turn_by_call_id.remove(&call_id) {
            self.spawn_turn_by_agent_id.insert(agent_id, turn_span);
        }
    }

    fn handle_subagent_start(&mut self, event: &Envelope, hook: SubagentStartHook) {
        let Some(path) = effective_transcript_path(event) else {
            return;
        };
        let agent_id = hook.agent_id;
        if self.scopes.contains_key(&path) {
            return;
        }
        let parent = self
            .spawn_turn_by_agent_id
            .remove(&agent_id)
            .unwrap_or_else(|| self.root_span_id.clone());
        let subagent_root = ids::span_id(&self.session_id, &format!("subagent:{agent_id}"));
        let mut scope = Scope::new(&path, ScopeKind::Subagent, subagent_root);
        scope.agent_id = Some(agent_id);
        scope.agent_type = hook
            .agent_type
            .as_ref()
            .and_then(Value::as_str)
            .map(str::to_owned);
        scope.owner_turn_span_id = (parent != self.root_span_id).then(|| {
            self.turn_owners
                .get(&parent)
                .cloned()
                .unwrap_or_else(|| parent.clone())
        });
        scope.spawning_turn_span_id = Some(parent);
        self.scopes.insert(path, scope);
    }

    fn deferred_hook(&self, event: &Envelope, is_main_scope: bool) -> DeferredHook {
        match event.event.as_str() {
            // Catch up first: this same hook may be the first observation of
            // the spawn_agent transcript record that establishes call -> turn.
            "PostToolUse" => DeferredHook::PostToolUse(event.payload.clone()),
            "SubagentStop" => DeferredHook::SubagentStop {
                path: effective_transcript_path(event),
                ts: event.ts_ms,
            },
            // Codex writes task_complete slightly after the Stop hook in real
            // sessions. Do this only after the entire bounded catch-up finishes.
            "Stop" => DeferredHook::Stop {
                is_main: is_main_scope,
                payload: event.payload.clone(),
                ts: event.ts_ms,
            },
            "PostCompact" => DeferredHook::PostCompact {
                payload: event.payload.clone(),
                ts: event.ts_ms,
            },
            _ => DeferredHook::None,
        }
    }

    fn finish_deferred_hook(&mut self, after: DeferredHook, ops: &mut Vec<SpanOp>) {
        match after {
            DeferredHook::None => {}
            DeferredHook::PostToolUse(payload) => self.record_spawned_agent(&payload),
            DeferredHook::SubagentStop { path, ts } => {
                if let Some(path) = path {
                    self.close_subagent(&path, ts, ops);
                }
            }
            DeferredHook::Stop {
                is_main: true,
                payload,
                ts,
            } => {
                self.close_main_turn(&payload, ts, ops);
                self.end_main_root(ts, ops);
            }
            DeferredHook::Stop { is_main: false, .. } => {}
            DeferredHook::PostCompact { payload, ts } => {
                self.close_compaction_turn(&payload, ts, ops)
            }
        }
    }

    /// Read a bounded batch of transcript lines for `path` and process them
    /// against its scope. `true` means the requested catch-up is complete.
    fn catch_up_chunk(
        &mut self,
        path: &str,
        hook_ts: i64,
        through_ms: Option<i64>,
        through_bytes: Option<u64>,
        ops: &mut Vec<SpanOp>,
    ) -> bool {
        let Some(mut scope) = self.scopes.remove(path) else {
            return true;
        };
        let read = read_new_lines(
            &scope.path,
            &mut scope.offset,
            through_ms,
            through_bytes,
            CATCH_UP_BYTE_BUDGET,
        );
        for line in read.lines {
            if let Ok(rec) = serde_json::from_str::<RolloutRecord>(&line) {
                self.process_record(&mut scope, &rec, hook_ts, ops);
            }
        }
        self.scopes.insert(path.to_string(), scope);
        read.complete
    }

    fn process_record(
        &mut self,
        scope: &mut Scope,
        rec: &RolloutRecord,
        hook_ts: i64,
        ops: &mut Vec<SpanOp>,
    ) {
        let op_start = ops.len();
        let ts = rec.timestamp_ms.unwrap_or(hook_ts);
        let kind = rec.kind.as_deref().unwrap_or("");
        let payload = &rec.payload;
        if let Some(cwd) = rec.working_directory() {
            scope.current_cwd = Some(cwd);
        }

        match kind {
            "session_meta" => self.open_root(scope, payload, ts, ops),
            "turn_context" => {
                if let Some(context) = decode::<TurnContextPayload>(payload) {
                    if let Some(m) = context.model {
                        let model_turn_id = context.turn_id;
                        scope.model = Some(m.clone());
                        if scope.root_created {
                            let (input, metadata) = if scope.kind == ScopeKind::Main {
                                (
                                    json!({
                                        "model": m,
                                        "cwd": self.root_cwd,
                                        "source": self.session_source,
                                    }),
                                    json!({
                                        "model": m,
                                        "source": "codex",
                                    }),
                                )
                            } else {
                                (json!({ "model": m }), json!({ "model": m }))
                            };
                            ops.push(SpanOp::Merge(SpanRow {
                                span_id: scope.turn_parent_span_id.clone(),
                                root_span_id: self.effective_root_span_id.clone(),
                                parent_span_ids: self.scope_root_parent_span_ids(scope),
                                input: Some(input),
                                metadata: Some(metadata),
                                ..Default::default()
                            }));
                        }
                        if let Some(turn) = model_turn_id.as_deref().and_then(|turn_id| {
                            scope.open_turns.iter().find(|turn| turn.turn_id == turn_id)
                        }) {
                            ops.push(SpanOp::Merge(SpanRow {
                                span_id: turn.span_id.clone(),
                                root_span_id: self.effective_root_span_id.clone(),
                                parent_span_ids: vec![scope.turn_parent_span_id.clone()],
                                metadata: Some(json!({ "model": m })),
                                ..Default::default()
                            }));
                        }
                    }
                }
            }
            "event_msg" => {
                let sub = rec.payload_kind();
                match sub.as_str() {
                    "task_started" => self.open_turn(scope, payload, ts, ops),
                    "user_message" => self.set_turn_input(scope, payload, ops),
                    "token_count" => self.close_llm_with_tokens(scope, payload, ts, ops),
                    "task_complete" => self.close_turn(scope, payload, ts, ops),
                    "turn_aborted" => self.abort_turn(scope, payload, ts, ops),
                    _ => {}
                }
            }
            "response_item" => {
                let sub = rec.payload_kind();
                match sub.as_str() {
                    "message" => self.on_message(scope, payload, ts, ops),
                    "reasoning" => self.on_reasoning(scope, payload, ts, ops),
                    "function_call" | "custom_tool_call" | "tool_search_call" => {
                        self.on_tool_call(scope, payload, ts, ops)
                    }
                    "function_call_output" | "custom_tool_call_output" | "tool_search_output" => {
                        self.on_tool_output(scope, payload, ts, ops)
                    }
                    _ => {}
                }
            }
            "compacted" => self.on_compacted(scope, payload, ts, ops),
            _ => {}
        }
        let cwd = scope.current_cwd.as_deref().or(self.root_cwd.as_deref());
        self.git.enrich_rows(cwd, &mut ops[op_start..]);
    }

    fn open_root(&mut self, scope: &mut Scope, payload: &Value, ts: i64, ops: &mut Vec<SpanOp>) {
        match scope.kind {
            ScopeKind::Main => {
                if self.root_opened {
                    return;
                }
                self.root_opened = true;
                let name = match (&self.thread_name, str_field(payload, "cwd")) {
                    (Some(thread_name), _) => thread_name.clone(),
                    (None, Some(cwd)) => format!("codex: {}", basename(&cwd)),
                    (None, None) => "codex session".to_string(),
                };
                self.emitted_thread_name = self.thread_name.clone();
                let cwd = str_field(payload, "cwd");
                self.root_cwd = cwd.clone();
                let root_start_ms = self
                    .first_observed_ms
                    .map_or(ts, |first_observed| ts.max(first_observed));
                self.main_root_start_ms = Some(root_start_ms);
                let mut md = Map::new();
                for k in ["id", "cwd", "cli_version"] {
                    if let Some(v) = str_field(payload, k) {
                        md.insert(
                            if k == "id" {
                                "session_id".into()
                            } else {
                                k.to_string()
                            },
                            json!(v),
                        );
                    }
                }
                // `source` is the stable integration identity used to classify
                // traces. The native SessionStart lifecycle source is separate.
                md.insert("source".into(), json!("codex"));
                md.insert("_bt_defer_root".into(), json!(true));
                if let Some(session_source) = &self.session_source {
                    md.insert("session_source".into(), json!(session_source));
                }
                if let Some(pm) = &self.permission_mode {
                    md.insert("permission_mode".into(), json!(pm));
                }
                if let Some(tp) = &self.main_path {
                    md.insert("transcript_path".into(), json!(tp));
                }
                if let Some(m) = &scope.model {
                    md.insert("model".into(), json!(m));
                }

                md.insert("username".into(), json!(local_username()));
                scope.root_created = true;
                ops.push(SpanOp::Insert(SpanRow {
                    span_id: self.root_span_id.clone(),
                    root_span_id: self.effective_root_span_id.clone(),
                    parent_span_ids: self.scope_root_parent_span_ids(scope),
                    name,
                    span_type: SpanType::Task,
                    start_ms: Some(root_start_ms),
                    input: Some(json!({
                        "model": scope.model,
                        "cwd": cwd,
                        "source": self.session_source,
                    })),
                    metadata: Some(Value::Object(md)),
                    tags: None,
                    ..Default::default()
                }));
            }
            ScopeKind::Subagent => {
                if scope.root_created {
                    return;
                }
                scope.root_created = true;
                let agent_id = scope.agent_id.clone().unwrap_or_default();
                let parent = scope
                    .spawning_turn_span_id
                    .clone()
                    .unwrap_or_else(|| self.root_span_id.clone());
                ops.push(SpanOp::Insert(SpanRow {
                    span_id: scope.turn_parent_span_id.clone(),
                    root_span_id: self.effective_root_span_id.clone(),
                    parent_span_ids: vec![parent],
                    turn_span_id: scope.owner_turn_span_id.clone(),
                    name: format!("subagent: {agent_id}"),
                    span_type: SpanType::Task,
                    start_ms: Some(ts),
                    metadata: Some(json!({
                        "agent_id": agent_id,
                        "agent_type": scope.agent_type,
                        "transcript_path": scope.path,
                    })),
                    tags: None,
                    ..Default::default()
                }));
            }
        }
    }

    fn open_turn(&mut self, scope: &mut Scope, payload: &Value, ts: i64, ops: &mut Vec<SpanOp>) {
        let turn_id = str_field(payload, "turn_id").unwrap_or_else(|| {
            scope.turn_seq += 1;
            format!("turn-{}", scope.turn_seq)
        });
        if scope.open_turns.iter().any(|turn| turn.turn_id == turn_id) {
            return;
        }
        let span_id = ids::span_id(&self.session_id, &format!("turn:{turn_id}"));
        // Native compaction hooks identify maintenance turns before catch-up.
        let is_turn = self.compaction_trigger_by_turn.get(&turn_id).is_none()
            && !self.compaction_spans.contains(&turn_id);
        // A maintenance turn is not a user turn; inside a subagent it still
        // belongs to the user turn that spawned the subagent.
        let owner = if is_turn {
            Some(scope.turn_owner(&span_id))
        } else {
            scope.owner_turn_span_id.clone()
        };
        if let Some(owner) = &owner {
            self.turn_owners.insert(span_id.clone(), owner.clone());
        }
        ops.push(SpanOp::Insert(SpanRow {
            span_id: span_id.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: vec![scope.turn_parent_span_id.clone()],
            name: format!("turn: {turn_id}"),
            span_type: SpanType::Task,
            is_turn,
            start_ms: Some(ts),
            metadata: Some(json!({ "turn_id": turn_id, "model": scope.model })),
            turn_span_id: owner,
            ..Default::default()
        }));
        if is_turn {
            scope.latest_turn_id = Some(turn_id.clone());
        }
        scope.open_turns.push(OpenTurn {
            turn_id,
            span_id,
            start_ms: ts,
            last_child_end_ms: None,
            llm_seq: 0,
            explicit_skill_names: Vec::new(),
            input_source: None,
            native_prompt_seen: false,
            request: None,
            continuation: if is_turn {
                scope.pending_continuation.take()
            } else {
                None
            },
        });
    }

    fn set_turn_input(&mut self, scope: &mut Scope, payload: &Value, ops: &mut Vec<SpanOp>) {
        let text = str_field(payload, "message")
            .or_else(|| str_field(payload, "text"))
            .or_else(|| str_field(payload, "prompt"));
        let Some(text) = text else { return };
        self.set_turn_input_text(scope, text, TurnInputSource::Authoritative, ops);
    }

    fn set_turn_input_text(
        &mut self,
        scope: &mut Scope,
        text: String,
        source: TurnInputSource,
        ops: &mut Vec<SpanOp>,
    ) {
        let turn_parent_span_id = scope.turn_parent_span_id.clone();
        if let Some(turn) = scope.open_turns.last_mut() {
            match source {
                TurnInputSource::Authoritative => {
                    turn.input_source = Some(TurnInputSource::Authoritative);
                }
                TurnInputSource::Native => {
                    // A rollout can contain several user-role rows for one turn:
                    // injected runtime context, the initiating prompt, and later
                    // steering/context rows. In the absence of the authoritative
                    // event_msg, retain the first non-injected native prompt.
                    if turn.native_prompt_seen || is_injected_user_context(&text) {
                        return;
                    }
                    turn.native_prompt_seen = true;
                    if turn.input_source.is_some() {
                        return;
                    }
                    turn.input_source = Some(TurnInputSource::Native);
                }
            }
            turn.request = Some(TurnRequest::Text(text.clone()));
            turn.continuation = None;
            // Explicit skill mentions in the selected prompt (e.g. `$skill`,
            // `/skills name`) are user intent. Native injected context is
            // filtered before reaching this point, so it cannot contribute
            // attribution when the legacy authoritative event is absent.
            for name in explicit_skill_names(&text) {
                push_unique(&mut turn.explicit_skill_names, name);
            }
            ops.push(SpanOp::Merge(SpanRow {
                span_id: turn.span_id.clone(),
                root_span_id: self.effective_root_span_id.clone(),
                parent_span_ids: vec![turn_parent_span_id],
                input: Some(json!(text)),
                metadata: explicit_skill_metadata(&turn.explicit_skill_names),
                ..Default::default()
            }));
        }
    }

    /// When the user invokes a skill (`$name` or the skill picker), Codex
    /// resolves it and injects a `<skill>` row carrying the skill's name and
    /// instructions. That row, not the prompt text, proves the request: shell
    /// variables like `$HOME` never resolve to one.
    fn record_injected_skills(&mut self, scope: &mut Scope, text: &str, ops: &mut Vec<SpanOp>) {
        if !text.trim_start().starts_with("<skill") {
            return;
        }
        let names = injected_skill_names(text);
        let turn_parent_span_id = scope.turn_parent_span_id.clone();
        let Some(turn) = scope.open_turns.last_mut() else {
            return;
        };
        if names.is_empty() {
            return;
        }
        for name in names {
            push_unique(&mut turn.explicit_skill_names, name);
        }
        ops.push(SpanOp::Merge(SpanRow {
            span_id: turn.span_id.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: vec![turn_parent_span_id],
            metadata: explicit_skill_metadata(&turn.explicit_skill_names),
            ..Default::default()
        }));
    }

    fn set_turn_input_message(
        &mut self,
        scope: &mut Scope,
        text: &str,
        content: Vec<Value>,
        ops: &mut Vec<SpanOp>,
    ) {
        if is_injected_user_context(text) {
            return;
        }
        let turn_parent_span_id = scope.turn_parent_span_id.clone();
        if let Some(turn) = scope.open_turns.last_mut() {
            if turn.native_prompt_seen {
                return;
            }
            turn.native_prompt_seen = true;
            turn.input_source.get_or_insert(TurnInputSource::Native);
            turn.request = Some(TurnRequest::Multimodal(content.clone()));
            turn.continuation = None;
            for name in explicit_skill_names(text) {
                push_unique(&mut turn.explicit_skill_names, name);
            }
            ops.push(SpanOp::Merge(SpanRow {
                span_id: turn.span_id.clone(),
                root_span_id: self.effective_root_span_id.clone(),
                parent_span_ids: vec![turn_parent_span_id],
                input: Some(Value::Array(content)),
                metadata: explicit_skill_metadata(&turn.explicit_skill_names),
                ..Default::default()
            }));
        }
    }

    fn ensure_llm(
        &mut self,
        scope: &mut Scope,
        turn_id: Option<&str>,
        _ts: i64,
        ops: &mut Vec<SpanOp>,
    ) {
        if scope.open_llm.is_some() {
            return;
        }
        let index = turn_id
            .and_then(|id| scope.open_turns.iter().position(|turn| turn.turn_id == id))
            .or_else(|| scope.open_turns.len().checked_sub(1));
        let Some(index) = index else {
            return;
        };
        let input = scope.message_history.clone();
        let turn = &mut scope.open_turns[index];
        let seq = turn.llm_seq;
        turn.llm_seq += 1;
        // Start where the model's work began — end of the turn's last child, or
        // the turn's start for the first child — not the record time (which is
        // when output landed, yielding a near-instant span).
        let start = turn.last_child_end_ms.unwrap_or(turn.start_ms);
        let span_id = ids::span_id(&self.session_id, &format!("llm:{}:{}", turn.turn_id, seq));
        let name = scope.model.clone().unwrap_or_else(|| "llm".to_string());
        let turn_span = turn.span_id.clone();
        let turn_id = turn.turn_id.clone();
        ops.push(SpanOp::Insert(SpanRow {
            span_id: span_id.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            turn_span_id: self.turn_owners.get(&turn_span).cloned(),
            parent_span_ids: vec![turn_span],
            name,
            span_type: SpanType::Llm,
            start_ms: Some(start),
            message_history: Some(super::Exchange::new(input)),
            metadata: Some(json!({ "model": scope.model, "turn_id": turn_id })),
            ..Default::default()
        }));
        scope.open_llm = Some(OpenLlm {
            span_id,
            turn_id,
            start_ms: start,
            last_output_ms: start,
            output: Vec::new(),
            output_preset: false,
            retired_before_close: false,
        });
    }

    fn on_message(&mut self, scope: &mut Scope, payload: &Value, ts: i64, ops: &mut Vec<SpanOp>) {
        let role = str_field(payload, "role").unwrap_or_else(|| "user".to_string());
        let (text, multimodal_content) = message_content(payload);
        if text.is_empty() && multimodal_content.is_none() {
            return;
        }
        if role == "user" {
            scope.record_between_turns_user_message(&text);
            self.record_injected_skills(scope, &text, ops);
        }
        let content = multimodal_content
            .clone()
            .map(Value::Array)
            .unwrap_or_else(|| json!(text));
        let msg = json!({ "role": role, "content": content });
        if role == "assistant" {
            self.ensure_llm(scope, None, ts, ops);
            if let Some(llm) = &mut scope.open_llm {
                llm.output.push(msg.clone());
                llm.last_output_ms = llm.last_output_ms.max(ts);
            }
        } else if role == "user" {
            // Newer rollouts carry the initiating prompt solely as a native
            // response item, without the older `event_msg.user_message` row.
            // The task span must remain readable independently of its LLM input.
            if let Some(content) = multimodal_content {
                self.set_turn_input_message(scope, &text, content, ops);
            } else {
                self.set_turn_input_text(scope, text.clone(), TurnInputSource::Native, ops);
            }
        }
        scope.message_history.push(msg);
    }

    fn on_reasoning(&mut self, scope: &mut Scope, payload: &Value, ts: i64, ops: &mut Vec<SpanOp>) {
        self.ensure_llm(scope, None, ts, ops);
        if let Some(llm) = &mut scope.open_llm {
            llm.last_output_ms = llm.last_output_ms.max(ts);
        }
        let summary: Vec<Value> = payload
            .get("summary")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|s| {
                        str_field(s, "text")
                            .filter(|text| !text.is_empty())
                            .map(|text| json!({ "type": "summary_text", "text": text }))
                    })
                    .collect()
            })
            .unwrap_or_default();
        if summary.is_empty() {
            return; // encrypted reasoning: only opens/advances the span
        }
        let item = json!({ "type": "reasoning", "summary": summary });
        if let Some(llm) = &mut scope.open_llm {
            llm.output.push(item.clone());
        }
        scope.message_history.push(item);
    }

    fn on_tool_call(&mut self, scope: &mut Scope, payload: &Value, ts: i64, ops: &mut Vec<SpanOp>) {
        let call_id = str_field(payload, "call_id");
        let tool_name = str_field(payload, "name").unwrap_or_else(|| {
            payload
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .trim_end_matches("_call")
                .to_string()
        });
        let input = payload
            .get("arguments")
            .cloned()
            .or_else(|| payload.get("input").cloned());
        let args_string = match input.as_ref().and_then(Value::as_str) {
            Some(text) => text.to_string(),
            None => input.as_ref().unwrap_or(&Value::Null).to_string(),
        };
        let tool_call_message = json!({
            "role": "assistant",
            "content": Value::Null,
            "tool_calls": [{
                "id": call_id.clone().unwrap_or_default(),
                "type": "function",
                "function": { "name": tool_name, "arguments": args_string },
            }],
        });
        let Some(call_id) = call_id else { return };
        let turn_id = payload
            .get("metadata")
            .and_then(|metadata| str_field(metadata, "turn_id"))
            .or_else(|| scope.open_turns.last().map(|turn| turn.turn_id.clone()));
        let Some(turn_id) = turn_id else { return };
        let Some(turn_index) = scope
            .open_turns
            .iter()
            .position(|turn| turn.turn_id == turn_id)
        else {
            return;
        };
        if scope.open_tools.contains_key(&call_id) {
            return;
        }
        let turn_span = scope.open_turns[turn_index].span_id.clone();
        let explicit_skills = scope.open_turns[turn_index].explicit_skill_names.clone();

        self.ensure_llm(scope, Some(&turn_id), ts, ops);
        if let Some(llm) = &mut scope.open_llm {
            llm.output.push(tool_call_message.clone());
            llm.last_output_ms = llm.last_output_ms.max(ts);
        }
        scope.message_history.push(tool_call_message);

        let span_id = ids::span_id(&self.session_id, &format!("tool:{call_id}"));
        // spawn_agent: remember which turn ran it, so a later SubagentStart can
        // nest the subagent root under this turn in either the main or a nested
        // agent scope.
        if tool_name == SPAWN_AGENT_TOOL {
            self.spawn_turn_by_call_id
                .insert(call_id.clone(), turn_span.clone());
        }

        // Skill / permission classification.
        let skill = detect_skill(&tool_name, input.as_ref());
        let permission = permission_info(input.as_ref());
        let explicit_skill = skill
            .as_ref()
            .is_some_and(|skill| skill.was_requested(&explicit_skills));
        let mut tags: Vec<String> = Vec::new();
        let mut metadata = Map::new();
        metadata.insert("tool_name".into(), json!(tool_name));
        metadata.insert("call_id".into(), json!(call_id));
        metadata.insert("turn_id".into(), json!(turn_id));
        if let Some(permission) = permission {
            metadata.insert("permission".into(), permission);
            tags.push("permission-request".to_string());
        }

        let polling_session = command_poll_session(&tool_name, input.as_ref());
        ops.push(SpanOp::Insert(SpanRow {
            span_id: span_id.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            turn_span_id: self.turn_owners.get(&turn_span).cloned(),
            parent_span_ids: vec![turn_span],
            name: tool_name.clone(),
            span_type: SpanType::Tool,
            start_ms: Some(ts),
            input,
            metadata: Some(Value::Object(metadata)),
            tags: if tags.is_empty() { None } else { Some(tags) },
            ..Default::default()
        }));
        scope.open_tools.insert(
            call_id,
            OpenTool {
                span_id,
                turn_id,
                start_ms: ts,
                name: tool_name,
                skill,
                explicit_skill,
                polling_session,
            },
        );
    }

    fn on_tool_output(
        &mut self,
        scope: &mut Scope,
        payload: &Value,
        ts: i64,
        ops: &mut Vec<SpanOp>,
    ) {
        let Some(call_id) = str_field(payload, "call_id") else {
            push_tool_result(scope, None, payload);
            return;
        };
        push_tool_result(scope, Some(&call_id), payload);
        let Some(mut tool) = scope.open_tools.remove(&call_id) else {
            return;
        };
        if let Some(turn) = scope
            .open_turns
            .iter_mut()
            .find(|turn| turn.turn_id == tool.turn_id)
        {
            turn.last_child_end_ms = Some(turn.last_child_end_ms.map_or(ts, |p| p.max(ts)));
        }
        let output = payload
            .get("output")
            .or_else(|| payload.get("result"))
            .cloned();
        let output = output.map(structured_tool_output);
        let mut outcome = output
            .as_ref()
            .map(|output| tool_output::classify(&tool.name, output))
            .unwrap_or_default();
        add_tool_approval(&mut outcome.metadata, Some(ToolApproval::Approved));
        let mut name = String::new();
        if let Some(id) = &tool.polling_session {
            if outcome.command_succeeded
                || outcome.error.is_some()
                || (outcome.command_unsuccessful && outcome.running_session.is_none())
            {
                if let Some(mut original) = scope.running_skill_tools.remove(id) {
                    if outcome.command_succeeded
                        && !outcome.command_unsuccessful
                        && outcome.error.is_none()
                    {
                        let mut metadata = Map::new();
                        let name = take_skill_metadata(&mut original, &mut metadata);
                        ops.push(SpanOp::Merge(SpanRow {
                            span_id: original.span_id,
                            name,
                            root_span_id: self.effective_root_span_id.clone(),
                            parent_span_ids: self.turn_parent_span_ids(&original.turn_id),
                            late_merge_key: Some(format!("codex:skill-completed:{call_id}")),
                            metadata: Some(Value::Object(metadata)),
                            ..Default::default()
                        }));
                    }
                }
            }
        }
        let shell = matches!(
            tool.name.rsplit('.').next(),
            Some("exec_command" | "shell_command")
        );
        let running_session = outcome
            .running_session
            .filter(|_| shell && outcome.error.is_none() && tool.skill.is_some());
        if running_session.is_none()
            && output.is_some()
            && outcome.error.is_none()
            && !outcome.command_unsuccessful
            && (!shell || outcome.command_succeeded)
        {
            name = take_skill_metadata(&mut tool, &mut outcome.metadata);
        }
        ops.push(SpanOp::Merge(SpanRow {
            span_id: tool.span_id.clone(),
            name,
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: self.turn_parent_span_ids(&tool.turn_id),
            end_ms: Some(ts),
            output,
            metadata: Some(Value::Object(outcome.metadata)),
            error: outcome.error,
            ..Default::default()
        }));
        if let Some(id) = running_session {
            scope.running_skill_tools.insert(id, tool);
        }
    }

    fn close_llm_with_tokens(
        &mut self,
        scope: &mut Scope,
        payload: &Value,
        ts: i64,
        ops: &mut Vec<SpanOp>,
    ) {
        let Some(llm) = scope.open_llm.take() else {
            return;
        };
        #[derive(Deserialize)]
        struct TokenCount {
            info: Option<TokenCountInfo>,
        }
        #[derive(Deserialize)]
        struct TokenCountInfo {
            last_token_usage: Option<SnakeCaseUsage>,
        }
        let decoded = decode::<TokenCount>(payload);
        let usage = decoded
            .as_ref()
            .and_then(|event| event.info.as_ref())
            .and_then(|info| info.last_token_usage.as_ref());
        let metrics = usage
            .map(|usage| usage.metrics().with_total())
            .filter(|metrics| !metrics.is_empty());
        let usage_metadata = if metrics.is_none() {
            Some(json!({
                "usage_unavailable_reason": if usage.is_none_or(SnakeCaseUsage::is_empty)
                {
                    "codex_token_count_missing_usage"
                } else {
                    "codex_token_count_unrecognized_usage"
                }
            }))
        } else if llm.retired_before_close {
            // Span metadata merges key by key, so metrics alone would leave
            // the retirement finalize's note beside real usage.
            Some(json!({ "usage_unavailable_reason": null }))
        } else {
            None
        };
        let end = llm.last_output_ms.max(llm.start_ms);
        if let Some(turn) = scope
            .open_turns
            .iter_mut()
            .find(|turn| turn.turn_id == llm.turn_id)
        {
            turn.last_child_end_ms = Some(turn.last_child_end_ms.map_or(end, |p| p.max(end)));
        }
        let output = if llm.output_preset {
            None
        } else {
            Some(llm_output(&llm.output))
        };
        ops.push(SpanOp::Merge(SpanRow {
            span_id: llm.span_id,
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: self.turn_parent_span_ids(&llm.turn_id),
            end_ms: Some(end),
            output,
            metadata: usage_metadata,
            metrics: metrics.map(|metrics| json!(metrics)),
            ..Default::default()
        }));
        let _ = ts;
    }

    fn close_turn(&mut self, scope: &mut Scope, payload: &Value, ts: i64, ops: &mut Vec<SpanOp>) {
        self.finish_turn(scope, payload, ts, None, ops);
    }

    fn abort_turn(&mut self, scope: &mut Scope, payload: &Value, ts: i64, ops: &mut Vec<SpanOp>) {
        let reason = str_field(payload, "reason").unwrap_or_else(|| "turn_aborted".into());
        self.finish_turn(scope, payload, ts, Some(reason.as_str()), ops);
    }

    fn finish_turn(
        &mut self,
        scope: &mut Scope,
        payload: &Value,
        ts: i64,
        interruption_reason: Option<&str>,
        ops: &mut Vec<SpanOp>,
    ) {
        let requested_turn_id = str_field(payload, "turn_id");
        let turn_index = requested_turn_id
            .as_deref()
            .and_then(|id| scope.open_turns.iter().position(|turn| turn.turn_id == id))
            .or_else(|| {
                if requested_turn_id.is_none() {
                    scope.open_turns.len().checked_sub(1)
                } else {
                    None
                }
            });
        let Some(turn_index) = turn_index else {
            return;
        };
        let turn_id = scope.open_turns[turn_index].turn_id.clone();
        let turn_span_id = scope.open_turns[turn_index].span_id.clone();
        let has_open_tool = scope
            .open_tools
            .values()
            .any(|tool| tool.turn_id == turn_id);

        if scope
            .open_llm
            .as_ref()
            .is_some_and(|llm| llm.turn_id == turn_id)
        {
            let Some(llm) = scope.open_llm.take() else {
                return;
            };
            let output = if llm.output_preset {
                None
            } else {
                Some(llm_output(&llm.output))
            };
            let metadata = if let Some(reason) = interruption_reason {
                json!({
                    "usage_unavailable_reason": "codex_turn_aborted_before_token_count",
                    "outcome": "interrupted",
                    "termination_reason": reason,
                })
            } else {
                json!({
                    "usage_unavailable_reason": "codex_transcript_missing_token_count"
                })
            };
            ops.push(SpanOp::Merge(SpanRow {
                span_id: llm.span_id,
                root_span_id: self.effective_root_span_id.clone(),
                parent_span_ids: vec![turn_span_id],
                end_ms: Some(if interruption_reason.is_some() && !has_open_tool {
                    ts.max(llm.start_ms)
                } else {
                    llm.last_output_ms.max(llm.start_ms)
                }),
                output,
                metadata: Some(metadata),
                ..Default::default()
            }));
        }
        self.close_tools_for_turn(scope, &turn_id, Some(ts), interruption_reason, ops);
        let turn = scope.open_turns.remove(turn_index);
        let end_ms = (ts >= turn.start_ms).then_some(ts);
        scope.last_turn_end_ms = end_ms.or(scope.last_turn_end_ms);
        let output = str_field(payload, "last_agent_message")
            .or_else(|| str_field(payload, "last_assistant_message"))
            .map(|s| json!(s));
        if let Some(output) = &output {
            scope.last_turn_output = Some(output.clone());
        }
        let mut metadata = interruption_reason
            .map(|reason| json!({ "outcome": "interrupted", "termination_reason": reason }));
        let mut input = None;
        if scope.kind == ScopeKind::Main
            && interruption_reason == Some("interrupted")
            && scope.latest_turn_id.as_deref() == Some(turn_id.as_str())
        {
            scope.pending_continuation = if turn.input_source.is_some() {
                Some(TurnContinuation::Interrupted {
                    span_id: turn.span_id.clone(),
                    request: turn.request,
                })
            } else {
                turn.continuation
            };
        } else if turn.input_source.is_none() && interruption_reason.is_none() {
            match turn.continuation {
                Some(TurnContinuation::Interrupted { span_id, request }) => {
                    metadata = Some(json!({ "resumed_from_turn_span_id": span_id }));
                    input = request.map(Value::from);
                }
                Some(TurnContinuation::Handoff { prompt_text }) => {
                    input = prompt_text.map(Value::String);
                }
                None => {}
            }
        }
        ops.push(SpanOp::Merge(SpanRow {
            span_id: turn.span_id,
            input,
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: vec![scope.turn_parent_span_id.clone()],
            end_ms,
            output,
            metadata,
            ..Default::default()
        }));
    }

    fn close_tools_for_turn(
        &mut self,
        scope: &mut Scope,
        turn_id: &str,
        end_ms: Option<i64>,
        interruption_reason: Option<&str>,
        ops: &mut Vec<SpanOp>,
    ) {
        let parent_span_ids = self.turn_parent_span_ids(turn_id);
        let call_ids: Vec<String> = scope
            .open_tools
            .iter()
            .filter(|(_, tool)| tool.turn_id == turn_id)
            .map(|(call_id, _)| call_id.clone())
            .collect();
        for call_id in call_ids {
            if let Some(tool) = scope.open_tools.remove(&call_id) {
                let mut metadata = tool_approval_metadata(Some(ToolApproval::Approved));
                if let Some(reason) = interruption_reason {
                    if let Some(fields) = metadata.as_object_mut() {
                        fields.insert("outcome".into(), json!("interrupted"));
                        fields.insert("termination_reason".into(), json!(reason));
                    }
                }
                ops.push(SpanOp::Merge(SpanRow {
                    span_id: tool.span_id,
                    root_span_id: self.effective_root_span_id.clone(),
                    parent_span_ids: parent_span_ids.clone(),
                    end_ms: Some(end_ms.map_or_else(
                        || tool.start_ms.saturating_add(MAX_OPEN_TOOL_SPAN_MS),
                        |end| end.min(tool.start_ms.saturating_add(MAX_OPEN_TOOL_SPAN_MS)),
                    )),
                    metadata: Some(metadata),
                    error: interruption_reason
                        .is_none()
                        .then(|| MISSING_TOOL_OUTPUT_ERROR.to_string()),
                    ..Default::default()
                }));
            }
        }
    }

    fn close_main_turn(&mut self, payload: &Value, ts: i64, ops: &mut Vec<SpanOp>) {
        let Some(path) = self.main_path.clone() else {
            return;
        };
        let Some(mut scope) = self.scopes.remove(&path) else {
            return;
        };
        self.close_turn(&mut scope, payload, ts, ops);
        self.scopes.insert(path, scope);
    }

    fn on_compacted(&mut self, scope: &mut Scope, payload: &Value, ts: i64, ops: &mut Vec<SpanOp>) {
        let Some(turn) = scope.open_turns.last_mut() else {
            return;
        };
        if let Some(continuation) = turn.continuation.take() {
            scope.pending_continuation.get_or_insert(continuation);
        }
        let turn_id = turn.turn_id.clone();
        let turn_span = turn.span_id.clone();
        let turn_start = turn.start_ms;
        let turn_last_child = turn.last_child_end_ms;
        let replacement = payload
            .get("replacement_history")
            .and_then(Value::as_array)
            .cloned();
        let trigger = self.compaction_trigger_by_turn.remove(&turn_id);
        if trigger.is_none() {
            self.compaction_spans.insert(turn_id.clone());
        }

        // Relabel the turn as a compaction span.
        ops.push(SpanOp::Merge(SpanRow {
            span_id: turn_span.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: vec![scope.turn_parent_span_id.clone()],
            name: "compaction".to_string(),
            span_type: SpanType::Task,
            metadata: Some(json!({ "compaction": {
                "trigger": trigger,
                "replaced_message_count": replacement.as_ref().map(|r| r.len()),
                "window_id": payload.get("window_id"),
            }})),
            tags: Some(vec!["compaction".to_string()]),
            ..Default::default()
        }));

        // Synthetic llm span for the compaction call. The transcript exposes
        // the replacement context, but not the exact request that produced it,
        // so do not attach reconstructed pre-compaction history as LLM input.
        let start = turn_last_child.unwrap_or(turn_start);
        let span_id = ids::span_id(&self.session_id, &format!("llm:{turn_id}:compaction"));
        let name = scope
            .model
            .clone()
            .unwrap_or_else(|| "compaction".to_string());
        ops.push(SpanOp::Insert(SpanRow {
            span_id: span_id.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            turn_span_id: self.turn_owners.get(&turn_span).cloned(),
            parent_span_ids: vec![turn_span.clone()],
            name: name.clone(),
            span_type: SpanType::Llm,
            start_ms: Some(start),
            output: Some(compaction_output(replacement.as_ref())),
            metadata: Some(json!({ "model": scope.model, "turn_id": turn_id, "compaction": true })),
            ..Default::default()
        }));
        // The ordered Compacted record is the history cutoff. The journal is
        // still append-only, but translator state only needs the active window.
        scope.message_history = Default::default();
        scope.message_history.append(
            compaction_history(payload, replacement.as_ref())
                .into_iter()
                .map(crate::attachments::history_message),
        );
        let _ = (turn_span, name);
        scope.open_llm = Some(OpenLlm {
            span_id,
            turn_id,
            start_ms: start,
            last_output_ms: ts,
            output: Vec::new(),
            output_preset: true,
            retired_before_close: false,
        });
    }

    fn end_main_root(&mut self, fallback_ts: i64, ops: &mut Vec<SpanOp>) {
        if !self.root_opened {
            return;
        }
        let main_scope = self
            .main_path
            .as_ref()
            .and_then(|path| self.scopes.get(path));
        let observed_end_ms = main_scope
            .and_then(|scope| scope.last_turn_end_ms)
            .unwrap_or(fallback_ts);
        let end_ms = observed_end_ms.max(self.main_root_start_ms.unwrap_or(observed_end_ms));
        let output = main_scope.and_then(|scope| scope.last_turn_output.clone());
        ops.push(SpanOp::Merge(SpanRow {
            span_id: self.root_span_id.clone(),
            root_span_id: self.effective_root_span_id.clone(),
            parent_span_ids: self.external_parent_span_id.clone().into_iter().collect(),
            end_ms: Some(end_ms),
            output,
            late_merge_key: Some(format!("session:stop:{end_ms}")),
            ..Default::default()
        }));
    }

    fn close_compaction_turn(&mut self, payload: &Value, ts: i64, ops: &mut Vec<SpanOp>) {
        let Some(path) = self.main_path.clone() else {
            return;
        };
        let Some(mut scope) = self.scopes.remove(&path) else {
            return;
        };
        // The compaction turn may not get a task_complete of its own.
        self.close_turn(&mut scope, payload, ts, ops);
        self.scopes.insert(path, scope);
    }

    fn close_subagent(&mut self, path: &str, ts: i64, ops: &mut Vec<SpanOp>) {
        let Some(mut scope) = self.scopes.remove(path) else {
            return;
        };
        if !scope.subagent_ended && scope.root_created {
            scope.subagent_ended = true;
            let end = scope.last_turn_end_ms.unwrap_or(ts);
            self.close_dangling(&mut scope, Some(end), ops);
            // End the subagent root span.
            ops.push(SpanOp::Merge(SpanRow {
                span_id: scope.turn_parent_span_id.clone(),
                root_span_id: self.effective_root_span_id.clone(),
                parent_span_ids: self.scope_root_parent_span_ids(&scope),
                end_ms: Some(end),
                ..Default::default()
            }));
        }
        // SubagentStop is terminal for this transcript. Its durable rollout is
        // still on disk and journal replay can rebuild it, so retaining the
        // closed scope would only pin its entire conversation history.
    }

    /// Close any open llm/tool/turn in `scope` (used on subagent stop + flush).
    fn close_dangling(&mut self, scope: &mut Scope, end: Option<i64>, ops: &mut Vec<SpanOp>) {
        let end_ms = end.or(scope.last_turn_end_ms);
        if let Some(llm) = scope.open_llm.take() {
            let output = if llm.output_preset {
                None
            } else {
                Some(llm_output(&llm.output))
            };
            ops.push(SpanOp::Merge(SpanRow {
                span_id: llm.span_id,
                root_span_id: self.effective_root_span_id.clone(),
                parent_span_ids: self.turn_parent_span_ids(&llm.turn_id),
                end_ms: end_ms.or(Some(llm.last_output_ms)),
                output,
                metadata: Some(json!({
                    "usage_unavailable_reason": "codex_transcript_missing_token_count"
                })),
                ..Default::default()
            }));
        }
        let tools: Vec<OpenTool> = scope.open_tools.drain().map(|(_, tool)| tool).collect();
        for tool in tools {
            ops.push(SpanOp::Merge(SpanRow {
                span_id: tool.span_id,
                root_span_id: self.effective_root_span_id.clone(),
                parent_span_ids: self.turn_parent_span_ids(&tool.turn_id),
                end_ms: Some(end_ms.map_or_else(
                    || tool.start_ms.saturating_add(MAX_OPEN_TOOL_SPAN_MS),
                    |end| end.min(tool.start_ms.saturating_add(MAX_OPEN_TOOL_SPAN_MS)),
                )),
                metadata: Some(tool_approval_metadata(Some(ToolApproval::Approved))),
                error: Some(MISSING_TOOL_OUTPUT_ERROR.to_string()),
                ..Default::default()
            }));
        }
        for turn in scope.open_turns.drain(..) {
            ops.push(SpanOp::Merge(SpanRow {
                span_id: turn.span_id,
                root_span_id: self.effective_root_span_id.clone(),
                parent_span_ids: vec![scope.turn_parent_span_id.clone()],
                end_ms: end_ms.filter(|end| *end >= turn.start_ms),
                ..Default::default()
            }));
        }
    }
}

fn is_injected_user_context(text: &str) -> bool {
    let text = text.trim_start();
    [
        "# AGENTS.md instructions",
        "<apps_instructions>",
        "<collaboration_mode>",
        "<environment_context>",
        "<permissions instructions>",
        "<plugins_instructions>",
        "<recommended_plugins>",
        "<skill>",
        "<skills_instructions>",
        "<subagent_notification>",
        "<system_instruction>",
        "<turn_aborted>",
    ]
    .iter()
    .any(|prefix| text.starts_with(prefix))
}

fn effective_transcript_path(event: &Envelope) -> Option<String> {
    let fields = TranscriptPayload::decode(&event.payload).ok()?;
    fields
        .codex_read_path(event.event == "SubagentStop")
        .map(str::to_owned)
}

impl Scope {
    fn new(path: &str, kind: ScopeKind, turn_parent_span_id: String) -> Self {
        Scope {
            path: path.to_string(),
            kind,
            offset: 0,
            turn_parent_span_id,
            root_created: false,
            model: None,
            current_cwd: None,
            open_turns: Vec::new(),
            pending_continuation: None,
            latest_turn_id: None,
            message_history: Default::default(),
            open_llm: None,
            open_tools: HashMap::new(),
            running_skill_tools: RecentMap::default(),
            last_turn_end_ms: None,
            last_turn_output: None,
            turn_seq: 0,
            agent_id: None,
            agent_type: None,
            spawning_turn_span_id: None,
            owner_turn_span_id: None,
            subagent_ended: false,
        }
    }
}

// ---- helpers ---------------------------------------------------------------

fn str_field(v: &Value, key: &str) -> Option<String> {
    v.get(key).and_then(Value::as_str).map(|s| s.to_string())
}

fn basename(path: &str) -> String {
    let trimmed = path.trim_end_matches(['/', '\\']);
    trimmed
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(trimmed)
        .to_string()
}

fn message_content(payload: &Value) -> (String, Option<Vec<Value>>) {
    let Some(parts) = payload.get("content").and_then(Value::as_array) else {
        return (String::new(), None);
    };
    let has_attachments = parts.iter().any(crate::attachments::contains);
    if !has_attachments {
        return (
            parts
                .iter()
                .filter_map(|part| str_field(part, "text"))
                .collect::<Vec<_>>()
                .join(""),
            None,
        );
    }

    let mut text = String::new();
    let content = parts
        .iter()
        .filter_map(|part| {
            let kind = str_field(part, "type");
            match kind.as_deref() {
                Some("input_text") | Some("output_text") | Some("text") => {
                    let value = str_field(part, "text")?;
                    text.push_str(&value);
                    Some(json!({ "type": "text", "text": value }))
                }
                Some("input_image") | Some("image_url") => {
                    if part.get("file_id").is_some() {
                        // Codex file IDs are useful native references, but not
                        // local paths the importer should resolve or upload.
                        return Some(part.clone());
                    }
                    let Some(image_url) = part.get("image_url") else {
                        return Some(part.clone());
                    };
                    let url = image_url
                        .get("url")
                        .cloned()
                        .unwrap_or_else(|| image_url.clone());
                    let mut normalized = json!({
                        "type": "image_url",
                        "image_url": { "url": url },
                    });
                    if let Some(detail) = part.get("detail").or_else(|| image_url.get("detail")) {
                        normalized["image_url"]["detail"] = detail.clone();
                    }
                    Some(normalized)
                }
                _ => Some(part.clone()),
            }
        })
        .collect::<Vec<_>>();
    (text, Some(content))
}

fn llm_output(items: &[Value]) -> Value {
    if items.len() == 1 {
        items[0].clone()
    } else {
        Value::Array(items.to_vec())
    }
}

fn push_tool_result(scope: &mut Scope, call_id: Option<&str>, payload: &Value) {
    let output = structured_tool_output(
        payload
            .get("output")
            .or_else(|| payload.get("result"))
            .cloned()
            .unwrap_or(Value::Null),
    );
    let content = if output.is_string() || crate::attachments::contains(&output) {
        output
    } else {
        Value::String(serde_json::to_string(&output).unwrap_or_else(|_| "null".to_string()))
    };
    scope.message_history.push(json!({
        "role": "tool",
        "content": content,
        "tool_call_id": call_id.unwrap_or_default(),
    }));
}

fn structured_tool_output(output: Value) -> Value {
    match &output {
        Value::String(text) => serde_json::from_str::<Value>(text)
            .ok()
            .filter(crate::attachments::contains)
            .unwrap_or(output),
        _ => output,
    }
}

fn args_object(args: Option<&Value>) -> Option<Map<String, Value>> {
    match args? {
        Value::Object(map) => Some(map.clone()),
        Value::String(raw) => serde_json::from_str::<Value>(raw)
            .ok()
            .and_then(|value| value.as_object().cloned()),
        _ => None,
    }
}

fn detect_skill(tool_name: &str, args: Option<&Value>) -> Option<SkillLoad> {
    #[derive(Default, Deserialize)]
    struct SkillArgs {
        #[serde(alias = "package")]
        name: Option<String>,
        #[serde(alias = "file_path", alias = "filePath")]
        path: Option<String>,
        #[serde(alias = "command")]
        cmd: Option<String>,
    }
    let args = match args {
        Some(Value::String(text)) => serde_json::from_str::<SkillArgs>(text).ok(),
        Some(value) => SkillArgs::deserialize(value).ok(),
        None => None,
    };
    if tool_name == "skills.read" {
        let args = args.unwrap_or_default();
        return Some(SkillLoad {
            name: args.name,
            path: args.path,
        });
    }
    let args = args?;
    let name = tool_name.rsplit('.').next()?;
    match name {
        "read" | "read_file" => super::tool::skill_file_load(args.path.as_deref()?),
        "exec_command" | "shell_command" => command_skill(args.cmd.as_deref()?),
        _ => None,
    }
}

fn take_skill_metadata(tool: &mut OpenTool, fields: &mut Map<String, Value>) -> String {
    let Some(skill) = tool.skill.take() else {
        return String::new();
    };
    skill.insert_metadata(fields, &[]);
    if tool.explicit_skill {
        fields.insert("skill_load_trigger".into(), json!("explicit"));
    }
    skill.display_name()
}

fn command_poll_session(name: &str, args: Option<&Value>) -> Option<String> {
    if name.rsplit('.').next() != Some("write_stdin") {
        return None;
    }
    #[derive(Deserialize)]
    struct PollArgs {
        session_id: tool_output::CommandSessionId,
    }
    let args = match args? {
        Value::String(text) => serde_json::from_str::<PollArgs>(text).ok()?,
        value => PollArgs::deserialize(value).ok()?,
    };
    args.session_id.into_key()
}

fn command_skill(command: &str) -> Option<SkillLoad> {
    // Split only supported shell lists and only at unquoted, unescaped
    // operators. A successful AND-list confirms that each command ran.
    if command.contains(['`', '\n']) || command.contains("$(") {
        return None;
    }
    let mut quote = None;
    let mut chars = command.char_indices();
    let mut start = 0;
    let mut skill = None;
    while let Some((index, ch)) = chars.next() {
        match (quote, ch) {
            (Some(active), ch) if active == ch => quote = None,
            (state, '\\') if state != Some('\'') => {
                chars.next()?;
            }
            (None, '\'' | '"') => quote = Some(ch),
            (None, '&') => {
                let (next, '&') = chars.next()? else {
                    return None;
                };
                let part = command[start..index].trim();
                if part.is_empty() {
                    return None;
                }
                skill = skill.or_else(|| simple_command_skill(part));
                start = next + 1;
            }
            (None, '|' | ';' | '>' | '<' | '#' | '(' | ')') => return None,
            _ => {}
        }
    }
    let last = command[start..].trim();
    if quote.is_some() || last.is_empty() {
        return None;
    }
    skill.or_else(|| simple_command_skill(last))
}

fn simple_command_skill(command: &str) -> Option<SkillLoad> {
    static READ: OnceLock<Option<Regex>> = OnceLock::new();
    static SCRIPT: OnceLock<Option<Regex>> = OnceLock::new();
    // Recognize simple reads or script execution with a literal operand. A
    // write, grep, inventory command, or diagnostic mentioning a path is not
    // evidence that the contents entered the model's context.
    let read = READ.get_or_init(|| compile_skill_regex(
        r#"^(?:cat|head|tail|sed -n)\s+(?:(?:-[a-zA-Z]+|[0-9]+|['"][0-9,]+p['"])\s+)*["']?([^"'\s]+SKILL\.md|SKILL\.md)["']?(?:\s|$)"#,
    ));
    if let Some(path) = read
        .as_ref()
        .and_then(|re| re.captures(command))
        .and_then(|capture| capture.get(1))
    {
        return super::tool::skill_file_load(path.as_str());
    }
    let script = SCRIPT.get_or_init(|| compile_skill_regex(
        r#"^(?:(?:bash|sh|zsh|python[0-9.]*|node|bun)\s+)?["']?((?:[^"'\s]*[\\/])?skills[\\/](?:[^"'\s\\/]+[\\/])*?([^"'\s\\/]+)[\\/]scripts[\\/][^"'\s]+)["']?(?:\s|$)"#,
    ));
    let captures = script.as_ref()?.captures(command)?;
    let path = captures.get(1)?.as_str();
    let name = captures.get(2)?.as_str();
    is_skill_name(name).then(|| SkillLoad {
        name: Some(name.into()),
        path: Some(path.into()),
    })
}

fn permission_info(args: Option<&Value>) -> Option<Value> {
    let object = args_object(args)?;
    let sandbox_permissions = object.get("sandbox_permissions")?.as_str()?;
    if sandbox_permissions.is_empty() {
        return None;
    }
    let mut permission = Map::new();
    permission.insert("sandbox_permissions".into(), json!(sandbox_permissions));
    if let Some(justification) = object.get("justification").and_then(Value::as_str) {
        permission.insert("justification".into(), json!(justification));
    }
    if let Some(prefix_rule) = object.get("prefix_rule") {
        permission.insert("prefix_rule".into(), prefix_rule.clone());
    }
    Some(Value::Object(permission))
}

/// Skills the prompt text itself names: `/skills name`, `skill://name`,
/// `UserInput::Skill(..)`, or a `…/<name>/SKILL.md` path.
fn explicit_skill_names(text: &str) -> Vec<String> {
    static EXPLICIT_SKILLS: OnceLock<Vec<Option<Regex>>> = OnceLock::new();
    let patterns = EXPLICIT_SKILLS.get_or_init(|| {
        [
            r#"(?:^|\s)/skills\s+([A-Za-z0-9_.:-]+)"#,
            r#"skill://([A-Za-z0-9_.:-]+)"#,
            r#"UserInput::Skill\([^)]*(?:name|skill|id)\s*[:=]\s*["']?([A-Za-z0-9_.:-]+)"#,
        ]
        .into_iter()
        .map(compile_skill_regex)
        .collect()
    });
    let mut names = Vec::new();
    for pattern in patterns.iter().flatten() {
        for capture in pattern.captures_iter(text) {
            if let Some(value) = capture.get(1) {
                push_unique(&mut names, value.as_str().trim_end_matches('.').to_string());
            }
        }
    }
    for name in prompt_skill_names(text) {
        push_unique(&mut names, name);
    }
    names
}

/// Skill names in Codex's injected `<skill>` rows:
/// `<skill>\n<name>x</name>\n<path>…</path>\n---\nname: x\n…</skill>`.
/// The `<name>` element is preferred; a `name`/`id` attribute or the skill's
/// frontmatter `name:` covers other row shapes.
fn injected_skill_names(text: &str) -> Vec<String> {
    static ROW: OnceLock<Option<Regex>> = OnceLock::new();
    static NAME: OnceLock<Vec<Option<Regex>>> = OnceLock::new();
    let Some(row) = ROW
        .get_or_init(|| compile_skill_regex(r#"(?is)<skill\b([^>]*)>(.*?)(?:</skill>|$)"#))
        .as_ref()
    else {
        return Vec::new();
    };
    let [element, attribute, frontmatter] = NAME
        .get_or_init(|| {
            [
                r#"^\s*<name>\s*([^<\s]+)\s*</name>"#,
                r#"(?:name|id)=["']([^"']+)["']"#,
                r#"(?m)^name:\s*([A-Za-z0-9_.:-]+)"#,
            ]
            .into_iter()
            .map(compile_skill_regex)
            .collect()
        })
        .as_slice()
    else {
        return Vec::new();
    };
    let first = |pattern: &Option<Regex>, text: &str| {
        pattern
            .as_ref()?
            .captures(text)?
            .get(1)
            .map(|name| name.as_str().to_string())
    };
    let mut names = Vec::new();
    for capture in row.captures_iter(text) {
        let attrs = capture.get(1).map_or("", |attrs| attrs.as_str());
        let body = capture.get(2).map_or("", |body| body.as_str());
        let name = first(element, body)
            .or_else(|| first(attribute, attrs))
            .or_else(|| first(frontmatter, body));
        if let Some(name) = name.filter(|name| !name.is_empty()) {
            push_unique(&mut names, name);
        }
    }
    names
}

fn compaction_output(replacement: Option<&Vec<Value>>) -> Value {
    let Some(items) = replacement else {
        return json!({ "summary": "[unavailable]", "kept_messages": [] });
    };
    let mut kept = Vec::new();
    let mut summary_encrypted = false;
    for item in items {
        if item.get("type").and_then(Value::as_str) == Some("compaction") {
            if item
                .get("encrypted_content")
                .and_then(Value::as_str)
                .is_some()
            {
                summary_encrypted = true;
            }
            continue;
        }
        kept.push(item.clone());
    }
    json!({
        "summary": if summary_encrypted {
            "[summary unavailable — encrypted by Codex]"
        } else {
            "[no summary]"
        },
        "kept_messages": kept,
    })
}

fn compaction_history(payload: &Value, replacement: Option<&Vec<Value>>) -> Vec<Value> {
    let items = replacement.map(Vec::as_slice).unwrap_or_default();
    if let Some(summary_index) = items
        .iter()
        .rposition(|item| item.get("type").and_then(Value::as_str) == Some("compaction"))
    {
        let mut active = Vec::with_capacity(items.len());
        active.push(items[summary_index].clone());
        active.extend(
            items
                .iter()
                .enumerate()
                .filter(|(index, _)| *index != summary_index)
                .map(|(_, item)| item.clone()),
        );
        return active;
    }
    if let Some(message) = payload
        .get("message")
        .and_then(Value::as_str)
        .filter(|message| !message.is_empty())
    {
        let mut active = Vec::with_capacity(items.len() + 1);
        active.push(json!({
            "role": "user",
            "content": message,
            "message_type": "compaction_summary",
        }));
        active.extend(items.iter().cloned());
        return active;
    }
    if !items.is_empty() {
        // Without a typed compaction item or explicit summary message, there
        // is no evidence that any ordinary entry is the summary. Preserve the
        // native replacement history order exactly.
        return items.to_vec();
    }
    vec![json!({
        "role": "user",
        "content": "[compaction summary unavailable]",
        "message_type": "compaction_summary",
    })]
}

#[cfg(test)]
mod tests {
    use super::basename;

    #[test]
    fn basename_accepts_unix_and_windows_paths() {
        assert_eq!(basename("/tmp/project"), "project");
        assert_eq!(basename(r"C:\Users\agent\project"), "project");
        assert_eq!(basename(r"C:\Users\agent\project\\"), "project");
    }
}
