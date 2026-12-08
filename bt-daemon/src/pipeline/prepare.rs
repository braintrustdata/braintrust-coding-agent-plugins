//! Route overlay is independent of native translation and never mutates shared ops.
use crate::{
    translate::{SpanOp, SpanType},
    wire::SessionConfig,
};
use std::collections::HashSet;

/// Deliver each span's tags once, however many sources contributed them.
/// Only a row that changes is copied; others keep sharing their payload.
pub(crate) fn unique_tags(ops: &mut [super::live::SharedOp]) {
    fn duplicated(tags: &[String]) -> bool {
        let mut seen = HashSet::with_capacity(tags.len());
        !tags.iter().all(|tag| seen.insert(tag))
    }
    for op in ops {
        let (SpanOp::Insert(row) | SpanOp::Merge(row)) = op.as_ref();
        if row.tags.as_deref().is_some_and(duplicated) {
            let (SpanOp::Insert(row) | SpanOp::Merge(row)) = op.make_mut();
            if let Some(tags) = &mut row.tags {
                let mut seen = HashSet::with_capacity(tags.len());
                tags.retain(|tag| seen.insert(tag.clone()));
            }
        }
    }
}

pub(crate) struct Prepare {
    source: String,
    roots: HashSet<String>,
}

impl Prepare {
    pub fn new(source: &str) -> Self {
        Self {
            source: source.into(),
            roots: HashSet::new(),
        }
    }

    pub fn apply_shared(&mut self, ops: &mut [super::live::SharedOp], config: &SessionConfig) {
        let (parent, root) = config.attached_span_ids();
        for op in ops {
            let insert = matches!(op.as_ref(), SpanOp::Insert(_));
            let (SpanOp::Insert(row) | SpanOp::Merge(row)) = op.as_ref();
            let is_root = self.roots.contains(&row.span_id)
                || (row.span_type == SpanType::Task
                    && row.parent_span_ids.is_empty()
                    && row.span_id == row.root_span_id);
            let subagent = row.metadata.as_ref().is_some_and(|metadata| {
                metadata.get("is_subagent").and_then(|v| v.as_bool()) == Some(true)
                    || (self.source == "codex" && metadata.get("agent_id").is_some())
            });
            if is_root {
                self.roots.insert(row.span_id.clone());
            }
            let needs_overlay = parent.is_some()
                || root.is_some()
                || (is_root && config.root_span_name.is_some() && (insert || !row.name.is_empty()))
                || (insert
                    && (is_root || subagent)
                    && (!config.tags.is_empty()
                        || config.additional_metadata.is_some()
                        || (self.source == "codex" && config.project_name().is_some())));
            if needs_overlay {
                self.apply(std::slice::from_mut(op.make_mut()), config);
            }
        }
    }

    pub fn apply(&mut self, ops: &mut [SpanOp], config: &SessionConfig) {
        let (parent, root) = config.attached_span_ids();
        let root = root.or_else(|| parent.clone());
        for op in ops {
            let insert = matches!(op, SpanOp::Insert(_));
            let (SpanOp::Insert(row) | SpanOp::Merge(row)) = op;
            let is_root = self.roots.contains(&row.span_id)
                || (row.span_type == SpanType::Task
                    && row.parent_span_ids.is_empty()
                    && row.span_id == row.root_span_id);
            if is_root {
                self.roots.insert(row.span_id.clone());
            }
            // Native subagent identity is independent of route attachment.
            let is_subagent = row.span_type == SpanType::Task
                && !row.is_turn
                && row.metadata.as_ref().is_some_and(|metadata| {
                    metadata
                        .get("is_subagent")
                        .and_then(|value| value.as_bool())
                        == Some(true)
                        || (self.source == "codex" && metadata.get("agent_id").is_some())
                });
            if let Some(root) = &root {
                row.root_span_id = root.clone();
            }
            if is_root {
                if let Some(parent) = &parent {
                    row.parent_span_ids = vec![parent.clone()];
                }
                if let Some(name) = &config.root_span_name {
                    if insert || !row.name.is_empty() {
                        row.name = name.clone();
                    }
                }
            }
            if insert && (is_root || (self.source == "opencode" && is_subagent)) {
                let metadata = row.metadata.get_or_insert_with(|| serde_json::json!({}));
                if let Some(metadata) = metadata.as_object_mut() {
                    if let Some(extra) = config
                        .additional_metadata
                        .as_ref()
                        .and_then(|v| v.as_object())
                    {
                        for (key, value) in extra {
                            if !key.starts_with("_bt_") {
                                metadata.entry(key.clone()).or_insert_with(|| value.clone());
                            }
                        }
                    }
                    if self.source == "codex" {
                        if let Some(project) = config.project_name() {
                            metadata.insert("project".into(), project.into());
                        }
                    }
                }
            }
            if insert && (is_root || is_subagent) && !config.tags.is_empty() {
                row.tags = Some(config.tags.iter().cloned().collect());
            }
        }
    }
}

/// Retain the public translator/import API: route settings are applied here,
/// outside the native translators, while the daemon uses canonical output directly.
pub(crate) struct ConfiguredTranslator {
    inner: Box<dyn crate::translate::AgentTranslator>,
    prepare: Prepare,
}

impl ConfiguredTranslator {
    pub fn new(inner: Box<dyn crate::translate::AgentTranslator>, source: &str) -> Self {
        Self {
            inner,
            prepare: Prepare::new(source),
        }
    }
    fn apply(&mut self, mut ops: Vec<SpanOp>, ctx: &crate::translate::SessionCtx) -> Vec<SpanOp> {
        if let Some(config) = &ctx.config {
            self.prepare.apply(&mut ops, config);
        }
        ops
    }
}

impl crate::translate::TranslatorState for ConfiguredTranslator {
    fn save_state(&self) -> anyhow::Result<Box<crate::translate::RawValue>> {
        self.inner.save_state()
    }
    fn restore_state(&mut self, state: &crate::translate::RawValue) -> anyhow::Result<()> {
        self.inner.restore_state(state)
    }
}

impl crate::translate::AgentTranslator for ConfiguredTranslator {
    fn handle(
        &mut self,
        env: &crate::wire::Envelope,
        ctx: &crate::translate::SessionCtx,
    ) -> anyhow::Result<Vec<SpanOp>> {
        let ops = self.inner.handle(env, ctx)?;
        Ok(self.apply(ops, ctx))
    }
    fn drain_pending(
        &mut self,
        ctx: &crate::translate::SessionCtx,
    ) -> anyhow::Result<Option<Vec<SpanOp>>> {
        let ops = self.inner.drain_pending(ctx)?;
        Ok(ops.map(|ops| self.apply(ops, ctx)))
    }
    fn checkpoint(&mut self, ctx: &crate::translate::SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        let ops = self.inner.checkpoint(ctx)?;
        Ok(self.apply(ops, ctx))
    }
    fn finalize(&mut self, ctx: &crate::translate::SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        let ops = self.inner.finalize(ctx)?;
        Ok(self.apply(ops, ctx))
    }
    fn prepare_retirement(&mut self) {
        self.inner.prepare_retirement();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unique_tags_copies_only_rows_with_duplicates() {
        let original =
            super::super::live::SharedOp::new(SpanOp::Insert(crate::translate::SpanRow {
                span_id: "span".into(),
                tags: Some(vec!["a".into(), "b".into(), "a".into()]),
                ..Default::default()
            }));
        let mut ops = vec![original.clone()];
        unique_tags(&mut ops);
        let (SpanOp::Insert(row) | SpanOp::Merge(row)) = ops[0].as_ref();
        assert_eq!(
            row.tags.as_deref(),
            Some(["a".into(), "b".into()].as_slice())
        );
        let (SpanOp::Insert(row) | SpanOp::Merge(row)) = original.as_ref();
        assert_eq!(row.tags.as_ref().unwrap().len(), 3);
    }
    use crate::{
        translate::{Registry, SessionCtx},
        wire::{BackendAuth, Envelope, SessionRoute},
    };

    #[test]
    fn canonical_translation_does_not_depend_on_route_customization() {
        let registry = Registry::default_agents();
        let env = Envelope {
            source: "claude-code".into(),
            source_version: Some("test".into()),
            plugin_version: Some("test".into()),
            session_id: "neutral".into(),
            event: "UserPromptSubmit".into(),
            ts_ms: 1,
            managed_run_id: None,
            capture: None,
            route: None,
            config: None,
            payload: serde_json::json!({"cwd": "/workspace", "session_id": "neutral", "prompt": "hello"}),
        };
        let plain = SessionCtx {
            session_id: "neutral".into(),
            config: None,
        };
        let config = SessionRoute {
            tags: ["route-tag".into()].into_iter().collect(),
            additional_metadata: Some(
                serde_json::json!({"custom": true, "source": "wrong", "_bt_private": true}),
            ),
            root_span_name: Some("ci: review".into()),
            ..SessionRoute::default()
        }
        .with_auth(BackendAuth {
            token: "not-persisted".into(),
            api_url: None,
            app_url: None,
            org_name: None,
            org_id: None,
        });
        let customized = SessionCtx {
            session_id: "neutral".into(),
            config: Some(config.clone()),
        };
        let mut a = registry
            .create_checked_with_session_namespace("claude-code", "neutral")
            .unwrap();
        let mut b = registry
            .create_checked_with_session_namespace("claude-code", "neutral")
            .unwrap();
        let canonical = a.handle(&env, &plain).unwrap();
        assert!(!canonical.is_empty());
        let other = b.handle(&env, &customized).unwrap();
        assert_eq!(
            serde_json::to_value(&canonical).unwrap(),
            serde_json::to_value(other).unwrap()
        );
        let mut routed = canonical.clone();
        Prepare::new("claude-code").apply(&mut routed, &config);
        let (SpanOp::Insert(root) | SpanOp::Merge(root)) = &routed[0];
        assert_eq!(root.tags.as_ref().unwrap(), &["route-tag"]);
        assert_eq!(root.name, "ci: review");
        let metadata = root.metadata.as_ref().unwrap();
        assert_eq!(metadata["custom"], true);
        assert_eq!(metadata["source"], "claude-code");
        assert!(metadata.get("_bt_private").is_none());
        let (SpanOp::Insert(root) | SpanOp::Merge(root)) = &canonical[0];
        assert_eq!(root.name, "Claude Code: workspace");
        assert!(root.tags.is_none());
        assert!(root.metadata.as_ref().unwrap().get("custom").is_none());
    }

    #[test]
    fn root_span_name_replaces_root_inserts_and_renames() {
        let config = SessionRoute {
            root_span_name: Some("ci: review".into()),
            ..SessionRoute::default()
        }
        .with_auth(BackendAuth {
            token: String::new(),
            api_url: None,
            app_url: None,
            org_name: None,
            org_id: None,
        });
        let row = |span_id: &str, parent: Option<&str>, name: &str| crate::translate::SpanRow {
            span_id: span_id.into(),
            root_span_id: "root".into(),
            parent_span_ids: parent.into_iter().map(Into::into).collect(),
            name: name.into(),
            ..Default::default()
        };
        let mut ops = [
            SpanOp::Insert(row("root", None, "Codex: repo")),
            SpanOp::Insert(row("turn", Some("root"), "turn: 1")),
            SpanOp::Merge(row("root", None, "thread title")),
            SpanOp::Merge(row("root", None, "")),
        ]
        .map(super::super::live::SharedOp::new);
        Prepare::new("codex").apply_shared(&mut ops, &config);
        let names = ops.iter().map(|op| {
            let (SpanOp::Insert(row) | SpanOp::Merge(row)) = op.as_ref();
            row.name.as_str()
        });
        assert!(names.eq(["ci: review", "turn: 1", "ci: review", ""]));
    }
}
