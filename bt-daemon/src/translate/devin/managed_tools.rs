use super::{add_metadata, DevinTranslator, SpanOp, SpanRow};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;

// Braintrust fixes ancestry when it creates a span. Keep managed tool hooks
// in the journaled translator state until Devin's telemetry identifies their
// agent. The hooks still supply the full result and attachments.
#[derive(Default, Deserialize, Serialize)]
pub(super) struct ManagedTools {
    #[serde(with = "super::super::state::rows")]
    starts: BTreeMap<String, SpanRow>,
    #[serde(with = "super::super::state::rows")]
    finishes: BTreeMap<String, SpanRow>,
}

impl ManagedTools {
    pub(super) fn hold(&mut self, op: SpanOp) {
        let (SpanOp::Insert(row) | SpanOp::Merge(row)) = op;
        let rows = if row.span_type == super::SpanType::Tool && row.end_ms.is_some() {
            &mut self.finishes
        } else {
            &mut self.starts
        };
        rows.insert(row.span_id.clone(), row);
    }

    pub(super) fn release(
        self,
        translator: &mut DevinTranslator,
        telemetry: &[SpanOp],
        ops: &mut Vec<SpanOp>,
    ) {
        let native: BTreeMap<_, _> = telemetry
            .iter()
            .map(|op| (op.row().span_id.as_str(), op.row()))
            .collect();
        let mut finishes = self.finishes;
        for (id, mut start) in self.starts {
            if let Some(finish) = finishes.remove(&id) {
                let mut row = finish;
                row.start_ms = start.start_ms;
                row.input = row.input.or(start.input);
                emit(row, native.get(id.as_str()).copied(), ops);
            } else {
                let observed = native.get(id.as_str()).copied();
                if start.end_ms.is_none() && observed.is_none_or(|row| row.end_ms.is_none()) {
                    start.end_ms = translator.last_ts_ms;
                    translator.incomplete.insert(id);
                    add_metadata(&mut start, "incomplete", json!(true));
                }
                emit(start, observed, ops);
            }
        }
        for (id, finish) in finishes {
            emit(finish, native.get(id.as_str()).copied(), ops);
        }
    }
}

fn emit(mut row: SpanRow, observed: Option<&SpanRow>, ops: &mut Vec<SpanOp>) {
    if let Some(observed) = observed {
        row.parent_span_ids.clone_from(&observed.parent_span_ids);
    }
    ops.push(SpanOp::Insert(row));
}
