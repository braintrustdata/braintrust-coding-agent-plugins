//! Route overlay is independent of native translation and never mutates shared ops.
use crate::{
    translate::{SpanOp, SpanRow, SpanType},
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

    /// Whether `row` is a session root, remembering roots so later merges
    /// that carry no hierarchy are still recognized.
    fn is_root(&mut self, row: &SpanRow) -> bool {
        let is_root = self.roots.contains(&row.span_id)
            || (row.span_type == SpanType::Task
                && row.parent_span_ids.is_empty()
                && row.span_id == row.root_span_id);
        if is_root {
            self.roots.insert(row.span_id.clone());
        }
        is_root
    }

    /// Native subagent identity, which is independent of route attachment.
    fn has_subagent_metadata(&self, row: &SpanRow) -> bool {
        row.metadata.as_ref().is_some_and(|metadata| {
            metadata.get("is_subagent").and_then(|v| v.as_bool()) == Some(true)
                || (self.source == "codex" && metadata.get("agent_id").is_some())
        })
    }

    /// Apply route settings to shared ops, copying only rows they change.
    pub fn apply_shared(&mut self, ops: &mut [super::live::SharedOp], config: &SessionConfig) {
        let (parent, root) = config.attached_span_ids();
        let attached = parent.is_some() || root.is_some();
        let customized = !config.tags.is_empty()
            || config.additional_metadata.is_some()
            || (self.source == "codex" && config.project_name().is_some());
        for op in ops {
            let insert = matches!(op.as_ref(), SpanOp::Insert(_));
            let row = op.as_ref().row();
            let is_root = self.is_root(row);
            let needs_overlay =
                attached || (insert && customized && (is_root || self.has_subagent_metadata(row)));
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
            let row = op.row_mut();
            let is_root = self.is_root(row);
            let is_subagent =
                row.span_type == SpanType::Task && !row.is_turn && self.has_subagent_metadata(row);
            if let Some(root) = &root {
                row.root_span_id = root.clone();
            }
            if is_root {
                if let Some(parent) = &parent {
                    row.parent_span_ids = vec![parent.clone()];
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

/// Route preparation for integration tests, which observe a translator's
/// canonical output and the routed result separately.
#[cfg(feature = "test-support")]
pub fn apply_route(source: &str, config: &SessionConfig, ops: &mut [SpanOp]) {
    Prepare::new(source).apply(ops, config);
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
    fn route_settings_apply_to_a_copy_of_canonical_output() {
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
        let ctx = SessionCtx {
            session_id: "neutral".into(),
        };
        let config = SessionRoute {
            tags: ["route-tag".into()].into_iter().collect(),
            additional_metadata: Some(
                serde_json::json!({"custom": true, "source": "wrong", "_bt_private": true}),
            ),
            ..SessionRoute::default()
        }
        .with_auth(BackendAuth {
            token: "not-persisted".into(),
            api_url: None,
            app_url: None,
            org_name: None,
            org_id: None,
        });
        let mut translator = registry
            .create_checked_with_session_namespace("claude-code", "neutral")
            .unwrap();
        let canonical = translator.handle(&env, &ctx).unwrap();
        assert!(!canonical.is_empty());
        let mut routed = canonical.clone();
        Prepare::new("claude-code").apply(&mut routed, &config);
        let (SpanOp::Insert(root) | SpanOp::Merge(root)) = &routed[0];
        assert_eq!(root.tags.as_ref().unwrap(), &["route-tag"]);
        let metadata = root.metadata.as_ref().unwrap();
        assert_eq!(metadata["custom"], true);
        assert_eq!(metadata["source"], "claude-code");
        assert!(metadata.get("_bt_private").is_none());
        let (SpanOp::Insert(root) | SpanOp::Merge(root)) = &canonical[0];
        assert!(root.tags.is_none());
        assert!(root.metadata.as_ref().unwrap().get("custom").is_none());
    }
}
