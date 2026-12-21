//! Translators turn agent-native hook events into a sink-neutral span
//! representation ([`SpanOp`]). Each session gets its own stateful translator
//! instance (created by a [`TranslatorFactory`]); the state machine that pairs
//! start/stop events and builds the span tree lives inside that instance.
//!
//! Keeping the output ([`SpanRow`]) independent of the Braintrust SDK lets the
//! whole pipeline be exercised with a debug sink and makes translators unit-
//! testable without any network.

pub(crate) mod messages;
mod shared;
pub use messages::{Exchange, Messages};
pub use shared::CowSpanOp;
pub(crate) use shared::WeakSpanOp;

mod antigravity;
mod claude;
mod codex;
pub(crate) mod cursor;
mod debug;
mod decode;
mod git;
mod github_agentic_workflows;
mod grok;
mod muse;
mod opencode;
mod opencode_v2;
mod pi;
pub(crate) use claude::{
    cli_fork_history, is_background_agent_launch, successful_subagent_handback_message,
    successful_workflow_output, task_notification_id as claude_task_notification_id,
    CliForkHistory, SubagentHook as ClaudeSubagentHook,
    TranscriptEnvelope as ClaudeTranscriptEnvelope, UserPromptHook as ClaudeUserPromptHook,
};
pub(crate) use pi::request_config as pi_request_config;
mod origins;
pub(crate) mod recent;
mod state;
pub(crate) use origins::WeakOrigins;
pub(crate) use state::SinkFields;
mod tool;
mod turn_lineage;
pub use turn_lineage::TURN_SPAN_ID_KEY;

use debug::DebugTranslatorFactory;

use crate::agents::{registrar, Agent};
use crate::wire::Envelope;

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;

/// The local account name supplied by the shell environment. Translators add
/// this to the agent session root, which is the only place that can identify
/// that root correctly when the session is attached to an existing trace.
pub(crate) fn local_username() -> String {
    std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_default()
}

/// Braintrust span kinds we emit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SpanType {
    #[default]
    Task,
    Llm,
    Tool,
    /// A human response or approval interval, separate from agent execution.
    Wait,
}

/// Immutable versions captured when a coding-agent span is first created.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OriginSnapshot {
    pub plugin_version: Option<String>,
    pub bt_version: String,
    pub source_version: Option<String>,
}

/// Causal watermark for an aggregate updated by independently replayed snapshots.
/// The same native operation may enrich a live preview despite capture clock lag.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LateMergeVersion {
    pub ts_ms: i64,
    pub native_id: Option<String>,
}

/// A resolved span row, ready for a sink to insert or merge. Field set is the
/// subset every current plugin uses; extend as translators need more.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SpanRow {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<crate::attachments::Attachment>,
    pub span_id: String,
    pub root_span_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parent_span_ids: Vec<String>,
    pub name: String,
    pub span_type: SpanType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end_ms: Option<i64>,
    /// The operation is terminal even though the source lacks an end timestamp.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub finished_without_end: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<serde_json::Value>,
    /// A model input shared with the rest of its conversation. It is
    /// expanded into `input` only to send. Set at most one of the two.
    #[doc(hidden)]
    #[serde(
        rename(serialize = "input"),
        skip_deserializing,
        skip_serializing_if = "Option::is_none"
    )]
    pub message_history: Option<Exchange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Clears an error an earlier op recorded on this span, such as the
    /// defensive error a translator writes when a retired session finalizes
    /// before the turn completes. The sink writes an explicit null error.
    /// Ignored when `error` is set.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub clear_error: bool,
    /// Sink-only identity for a deterministic enrichment that may arrive
    /// after this span's terminal row was durably delivered. Replays of the
    /// same key are suppressed; distinct keys for the same span are retained.
    #[serde(skip)]
    #[doc(hidden)]
    pub late_merge_key: Option<String>,
    #[serde(skip)]
    #[doc(hidden)]
    pub late_merge_version: Option<LateMergeVersion>,
    /// Span id of the user turn that owns this row, recorded by the translator
    /// from its native turn tracking. [`turn_lineage`] publishes it as
    /// `metadata.turn_span_id`.
    #[serde(skip)]
    #[doc(hidden)]
    pub turn_span_id: Option<String>,
    /// Labels for filtering in Braintrust (e.g. `compaction`, `permission-request`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
    /// Translator-owned marker for turn creation, not other task spans.
    #[serde(skip)]
    pub is_turn: bool,
    /// Creation snapshot shared by live operations; origin caches hold only
    /// weak references so completed spans do not keep their snapshots resident.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<std::sync::Arc<OriginSnapshot>>,
}

impl SpanRow {
    pub(crate) fn expand_input(&mut self) {
        if let Some(history) = self.message_history.take() {
            debug_assert!(self.input.is_none(), "row has two inputs");
            self.input = Some(history.input.materialize());
        }
    }

    pub(crate) fn is_finished(&self) -> bool {
        self.end_ms.is_some() || self.finished_without_end
    }
}

/// A span operation. `Insert` creates (or replaces) a row; `Merge` updates an
/// existing row by id (maps to `_is_merge` at the sink). Re-emitting an
/// `Insert` after journal replay merges server-side thanks to deterministic
/// ids, so replay is idempotent.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SpanOp {
    Insert(SpanRow),
    Merge(SpanRow),
}

impl SpanOp {
    /// The row this op inserts or merges.
    pub fn row(&self) -> &SpanRow {
        let (Self::Insert(row) | Self::Merge(row)) = self;
        row
    }

    pub fn row_mut(&mut self) -> &mut SpanRow {
        let (Self::Insert(row) | Self::Merge(row)) = self;
        row
    }
}

/// Cross-cutting per-session context handed to the translator on each call.
/// The translator's own state lives in the translator instance; this carries
/// only what the dispatcher owns. Route settings never reach translators:
/// route preparation applies them to the canonical output.
pub struct SessionCtx {
    pub session_id: String,
}

/// A translator's durable continuation: what it still needs from consumed
/// events to translate later ones, such as open spans and transcript offsets.
/// A serializable translator is its own state.
pub use serde_json::value::RawValue;

pub trait TranslatorState {
    fn save_state(&self) -> anyhow::Result<Box<RawValue>>;
    fn restore_state(&mut self, state: &RawValue) -> anyhow::Result<()>;
}

impl<T: serde::Serialize + serde::de::DeserializeOwned> TranslatorState for T {
    fn save_state(&self) -> anyhow::Result<Box<RawValue>> {
        Ok(serde_json::value::to_raw_value(self)?)
    }
    fn restore_state(&mut self, state: &RawValue) -> anyhow::Result<()> {
        *self = serde_json::from_str(state.get())?;
        Ok(())
    }
}

/// A per-session state machine. One instance per session; `&mut self` so it
/// can hold open-span maps, transcript offsets, etc.
pub trait AgentTranslator: Send + TranslatorState {
    /// Handle one event, returning span ops to emit.
    fn handle(&mut self, event: &Envelope, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>>;

    /// Continue bounded work started by [`Self::handle`], [`Self::checkpoint`],
    /// or [`Self::finalize`].
    /// `Some` means the caller must emit this batch and call again; `None`
    /// means the translator is fully caught up.
    fn drain_pending(&mut self, _ctx: &SessionCtx) -> anyhow::Result<Option<Vec<SpanOp>>> {
        Ok(None)
    }

    /// Catch up externally buffered observations without ending the logical
    /// agent session. Delivery barriers call this before flushing the sink.
    fn checkpoint(&mut self, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        let _ = ctx;
        Ok(Vec::new())
    }

    /// Finish a terminal agent invocation and defensively close work whose
    /// terminal native event never arrived. Resource retirement may use this
    /// for agents whose sessions do not resume after an idle period.
    fn finalize(&mut self, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        let _ = ctx;
        Ok(Vec::new())
    }

    /// Called before saving the continuation for a retirement, which then
    /// runs [`Self::finalize_at`] for its defensive terminal updates. Later
    /// captured work resumes from that saved state, with no record of the
    /// finalize. Record here which open work finalize will mark incomplete,
    /// so a native completion that arrives after resuming can clear those
    /// markers.
    fn prepare_retirement(&mut self) {}

    /// Ordered daemon controls bound external observations during replay.
    fn checkpoint_at(
        &mut self,
        ctx: &SessionCtx,
        _bounds: &HashMap<String, u64>,
    ) -> anyhow::Result<Vec<SpanOp>> {
        self.checkpoint(ctx)
    }
    fn finalize_at(
        &mut self,
        ctx: &SessionCtx,
        _bounds: &HashMap<String, u64>,
    ) -> anyhow::Result<Vec<SpanOp>> {
        self.finalize(ctx)
    }
}

/// Builds translator instances for an agent's hook source. Each agent type
/// implements this in its translator module and registers itself in
/// [`crate::agents`]; the source is the agent's [`Identity::source`].
///
/// [`Identity::source`]: crate::agents::Identity::source
pub(crate) trait TranslatorFactory: Agent {
    fn create(&self, session_id: &str) -> Box<dyn AgentTranslator>;
}

/// Maps canonical and supported alias source strings to translator factories.
pub struct Registry {
    factories: HashMap<String, Arc<dyn TranslatorFactory>>,
}

/// Map an agent name or alias to the source its hooks report. Unknown
/// sources pass through.
pub(crate) fn canonical_source_name(source: &str) -> &str {
    registrar()
        .translate
        .get(source)
        .map_or(source, |agent| agent.identity().source)
}

impl Registry {
    /// The production registry with every real agent translator registered.
    pub fn default_agents() -> Self {
        let mut r = Registry {
            factories: HashMap::new(),
        };
        r.insert(Arc::new(DebugTranslatorFactory));
        for agent in registrar().translate.shared() {
            r.insert(agent.clone());
        }
        r
    }

    fn insert(&mut self, factory: Arc<dyn TranslatorFactory>) {
        self.factories
            .insert(factory.identity().source.to_string(), factory);
    }

    /// Known sources, for the `initialize` capabilities list.
    pub fn sources(&self) -> Vec<String> {
        let mut v: Vec<String> = self.factories.keys().cloned().collect();
        v.sort();
        v
    }

    /// Resolve daemon source aliases to one stable identity.
    pub fn canonical_source<'a>(&'a self, source: &'a str) -> Option<&'a str> {
        // Only agent sources and the debug translator are accepted.
        let canonical = match registrar().translate.get(source) {
            Some(agent) => agent.identity().source,
            None if source == "debug" => "debug",
            None => return None,
        };
        self.factories.contains_key(canonical).then_some(canonical)
    }

    pub(crate) fn create_checked_with_session_namespace(
        &self,
        source: &str,
        session_namespace: &str,
    ) -> anyhow::Result<Box<dyn AgentTranslator>> {
        let canonical = self
            .canonical_source(source)
            .ok_or_else(|| anyhow::anyhow!("unsupported coding-agent source {source:?}"))?;
        let factory = self.factories.get(canonical);
        let factory = factory.ok_or_else(|| {
            anyhow::anyhow!("no translator factory for coding-agent source {canonical:?}")
        })?;
        Ok(Box::new(turn_lineage::TurnLineage::new(
            factory.create(session_namespace),
        )))
    }

    /// Create the canonical translator for a known source and native session,
    /// as the daemon does. Route settings are applied later by route
    /// preparation, never by the translator. Panics for an unknown source.
    pub fn create(&self, source: &str, session_id: &str) -> Box<dyn AgentTranslator> {
        let canonical = self
            .canonical_source(source)
            .unwrap_or_else(|| panic!("unsupported coding-agent source {source:?}"));
        let namespace = crate::ids::session_namespace(canonical, session_id);
        let inner = self
            .create_checked_with_session_namespace(canonical, &namespace)
            .unwrap_or_else(|error| panic!("{error}"));
        Box::new(Materialized(inner))
    }
}

/// The public translator API returns rows with their model inputs expanded.
/// The daemon keeps shared message histories until delivery instead.
struct Materialized(Box<dyn AgentTranslator>);

impl Materialized {
    fn expand(mut ops: Vec<SpanOp>) -> Vec<SpanOp> {
        for op in &mut ops {
            op.row_mut().expand_input();
        }
        ops
    }
}

impl TranslatorState for Materialized {
    fn save_state(&self) -> anyhow::Result<Box<RawValue>> {
        self.0.save_state()
    }
    fn restore_state(&mut self, state: &RawValue) -> anyhow::Result<()> {
        self.0.restore_state(state)
    }
}

impl AgentTranslator for Materialized {
    fn handle(&mut self, event: &Envelope, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        self.0.handle(event, ctx).map(Self::expand)
    }
    fn drain_pending(&mut self, ctx: &SessionCtx) -> anyhow::Result<Option<Vec<SpanOp>>> {
        Ok(self.0.drain_pending(ctx)?.map(Self::expand))
    }
    fn checkpoint(&mut self, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        self.0.checkpoint(ctx).map(Self::expand)
    }
    fn finalize(&mut self, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        self.0.finalize(ctx).map(Self::expand)
    }
    fn prepare_retirement(&mut self) {
        self.0.prepare_retirement();
    }
    fn checkpoint_at(
        &mut self,
        ctx: &SessionCtx,
        bounds: &HashMap<String, u64>,
    ) -> anyhow::Result<Vec<SpanOp>> {
        self.0.checkpoint_at(ctx, bounds).map(Self::expand)
    }
    fn finalize_at(
        &mut self,
        ctx: &SessionCtx,
        bounds: &HashMap<String, u64>,
    ) -> anyhow::Result<Vec<SpanOp>> {
        self.0.finalize_at(ctx, bounds).map(Self::expand)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_agent_source_has_a_translator() {
        assert_eq!(
            Registry::default_agents().sources(),
            [
                "antigravity",
                "claude-code",
                "codex",
                "cursor",
                "debug",
                "github-agentic-workflows",
                "grok",
                "muse",
                "opencode",
                "pi"
            ]
        );
    }

    #[test]
    fn source_aliases_resolve_to_hook_sources() {
        let registry = Registry::default_agents();
        for (alias, source) in [
            ("claude", "claude-code"),
            ("claude-code", "claude-code"),
            ("open-code", "opencode"),
            ("opencode", "opencode"),
            ("codex", "codex"),
            ("muse-code", "muse"),
            ("debug", "debug"),
            ("gh-aw", "github-agentic-workflows"),
            ("github-agentic-workflows", "github-agentic-workflows"),
        ] {
            assert_eq!(registry.canonical_source(alias), Some(source));
        }
        assert_eq!(registry.canonical_source("agy"), None);
        assert_eq!(canonical_source_name("claude"), "claude-code");
        assert_eq!(canonical_source_name("unknown"), "unknown");
    }
}
