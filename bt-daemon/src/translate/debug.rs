//! A pass-through translator used by the prototype and tests. It builds a
//! minimal but real span tree — one session root plus one `tool`-typed span
//! per event — so the end-to-end pipeline (transport → dispatch → journal →
//! translate → sink) can be exercised before any agent-specific translator
//! exists.

use super::{AgentTranslator, SessionCtx, SpanOp, SpanRow, SpanType, TranslatorFactory};
use crate::agents::{Agent, Identity};
use crate::ids;
use crate::wire::Envelope;
use serde::{Deserialize, Serialize};

/// Not a coding agent, so it is never registered in [`crate::agents`]; the
/// translator registry adds it directly.
pub(crate) struct DebugTranslatorFactory;

const IDENTITY: Identity = Identity {
    id: "debug",
    source: "debug",
    aliases: &[],
    display_name: "Debug",
};

impl Agent for DebugTranslatorFactory {
    fn identity(&self) -> &'static Identity {
        &IDENTITY
    }
}

impl TranslatorFactory for DebugTranslatorFactory {
    fn create(&self, session_id: &str) -> Box<dyn AgentTranslator> {
        Box::new(DebugTranslator {
            root_span_id: ids::span_id(session_id, "root"),
            root_emitted: false,
            event_seq: 0,
        })
    }
}
#[derive(Serialize, Deserialize)]
struct DebugTranslator {
    root_span_id: String,
    root_emitted: bool,
    event_seq: u64,
}

impl AgentTranslator for DebugTranslator {
    fn handle(&mut self, event: &Envelope, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        let mut ops = Vec::new();

        if !self.root_emitted {
            self.root_emitted = true;
            ops.push(SpanOp::Insert(SpanRow {
                message_history: None,
                attachments: Vec::new(),
                span_id: self.root_span_id.clone(),
                root_span_id: self.root_span_id.clone(),
                parent_span_ids: Vec::new(),
                name: format!("{}: {}", event.source, ctx.session_id),
                span_type: SpanType::Task,
                start_ms: Some(event.ts_ms),
                end_ms: None,
                finished_without_end: false,
                input: None,
                output: None,
                metadata: Some(serde_json::json!({ "session_id": ctx.session_id })),
                metrics: None,
                error: None,
                clear_error: false,
                late_merge_key: None,
                late_merge_version: None,
                turn_span_id: None,
                tags: None,
                is_turn: false,
                origin: None,
            }));
        }

        let seq = self.event_seq;
        self.event_seq += 1;
        let span_id = ids::span_id(&ctx.session_id, &format!("event:{seq}"));
        ops.push(SpanOp::Insert(SpanRow {
            message_history: None,
            attachments: Vec::new(),
            span_id,
            root_span_id: self.root_span_id.clone(),
            parent_span_ids: vec![self.root_span_id.clone()],
            name: event.event.clone(),
            span_type: SpanType::Tool,
            start_ms: Some(event.ts_ms),
            end_ms: Some(event.ts_ms),
            finished_without_end: false,
            input: Some(event.payload.clone()),
            output: None,
            metadata: Some(serde_json::json!({ "seq": seq, "source": event.source })),
            metrics: None,
            error: None,
            clear_error: false,
            late_merge_key: None,
            late_merge_version: None,
            turn_span_id: None,
            tags: None,
            is_turn: false,
            origin: None,
        }));

        Ok(ops)
    }

    fn finalize(&mut self, _ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        Ok(Vec::new())
    }
}
