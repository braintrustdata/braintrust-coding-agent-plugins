//! Translators turn agent-native hook events into a sink-neutral span
//! representation ([`SpanOp`]). Each session gets its own stateful translator
//! instance (created by a [`TranslatorFactory`]); the state machine that pairs
//! start/stop events and builds the span tree lives inside that instance.
//!
//! Keeping the output ([`SpanRow`]) independent of the Braintrust SDK lets the
//! whole pipeline be exercised with a debug sink and makes translators unit-
//! testable without any network.

pub use bt_daemon_core::translate::*;
mod shared;
pub use shared::CowSpanOp;
pub(crate) use shared::WeakSpanOp;

mod debug;
pub(crate) use crate::agents::claude::translate::{
    cli_fork_history, is_background_agent_launch, successful_subagent_handback_message,
    successful_workflow_output, task_notification_id as claude_task_notification_id,
    CliForkHistory, SubagentHook as ClaudeSubagentHook,
    TranscriptEnvelope as ClaudeTranscriptEnvelope, UserPromptHook as ClaudeUserPromptHook,
};
pub(crate) use crate::agents::pi::translate::request_config as pi_request_config;
mod origins;
pub(crate) use origins::WeakOrigins;
#[cfg(any(test, feature = "test-support"))]
mod op_record;
mod turn_lineage;
pub use turn_lineage::TURN_SPAN_ID_KEY;

use debug::DebugTranslatorFactory;

use crate::agents::{registrar, Agent};
use crate::wire::Envelope;

use std::collections::HashMap;
use std::sync::Arc;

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
        let translator: Box<dyn AgentTranslator> = Box::new(turn_lineage::TurnLineage::new(
            factory.create(session_namespace),
        ));
        #[cfg(any(test, feature = "test-support"))]
        let translator = op_record::wrap(translator, session_namespace);
        Ok(translator)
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
