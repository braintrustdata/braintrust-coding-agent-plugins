//! Compact pending model inputs as snapshots and append-only deltas. A delta
//! refers to the preceding retained model input, never a delivery route. The
//! first survivor is rebased before pruning its predecessor in the same transaction.
use super::span_ops::StoredOp;
use crate::translate::{SpanOp, SpanType};
use anyhow::{ensure, Context};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Serialize, Deserialize)]
struct Delta {
    history: Box<serde_json::value::RawValue>,
    op: Box<serde_json::value::RawValue>,
}

#[derive(Deserialize)]
struct HistoryDelta {
    // Agent message content is open-ended and must round-trip unchanged.
    input_delta: Vec<Value>,
    output: Option<Value>,
}

fn model_input(op: &SpanOp) -> Option<&Vec<Value>> {
    match op {
        SpanOp::Insert(row) if row.span_type == SpanType::Llm => row.input.as_ref()?.as_array(),
        _ => None,
    }
}

/// Preserve original op fields, including separately supplied output. Only the
/// input is replaced; live delivery continues to use the original operation.
pub(super) fn insert(db: &Connection, bytes: &[u8]) -> anyhow::Result<()> {
    let mut op = StoredOp::decode(bytes)?;
    let Some(input) = model_input(&op) else {
        db.execute("INSERT INTO ops(value) VALUES (?)", [bytes])?;
        return Ok(());
    };
    let previous: Option<(u64, Vec<u8>, Option<u64>)> = db.query_row(
        "SELECT position,value,history_base FROM ops WHERE history_input=1 ORDER BY position DESC LIMIT 1",
        [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).optional()?;
    let delta = if let Some((id, value, base)) = previous {
        let previous = decode(db, id, base, &value)?;
        let prefix = model_input(&previous).context("history base has no model input")?;
        if !prefix.is_empty()
            && input.len() >= prefix.len()
            && serde_json::to_vec(prefix)? == serde_json::to_vec(&input[..prefix.len()])?
        {
            let history = crate::history::write(
                op.row().input.as_ref().context("missing model input")?,
                op.row().output.as_ref(),
                Some(prefix.len()),
            )?;
            op.row_mut().input = None;
            op.row_mut().output = None;
            let encoded = serde_json::to_vec(&Delta {
                history,
                op: serde_json::value::to_raw_value(&StoredOp::from(&op))?,
            })?;
            (encoded.len() < bytes.len()).then_some((id, encoded))
        } else {
            None
        }
    } else {
        None
    };
    if let Some((base, value)) = delta {
        db.execute(
            "INSERT INTO ops(value,history_base,history_input) VALUES (?,?,1)",
            params![value, base],
        )?;
    } else {
        db.execute("INSERT INTO ops(value,history_input) VALUES (?,1)", [bytes])?;
    }
    Ok(())
}

/// Iteratively reconstruct a stored input. Historical snapshots and other
/// operations use the original codec, so old databases remain readable.
pub(super) fn decode(
    db: &Connection,
    mut id: u64,
    base: Option<u64>,
    bytes: &[u8],
) -> anyhow::Result<SpanOp> {
    let Some(mut base) = base else {
        return StoredOp::decode(bytes);
    };
    let delta: Delta = serde_json::from_slice(bytes)?;
    let mut op = StoredOp::decode(delta.op.get().as_bytes())?;
    ensure!(
        op.row().input.is_none() && op.row().output.is_none(),
        "delta operation has a history"
    );
    let history: HistoryDelta = serde_json::from_str(delta.history.get())?;
    op.row_mut().output = history.output;
    let mut parts = vec![history.input_delta];
    let mut input = loop {
        ensure!(base < id, "invalid span history dependency");
        let (value, parent): (Vec<u8>, Option<u64>) = db
            .query_row(
                "SELECT value,history_base FROM ops WHERE position=? AND history_input=1",
                [base],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?
            .context("missing span history base")?;
        if let Some(parent) = parent {
            let delta: Delta = serde_json::from_slice(&value)?;
            let history: HistoryDelta = serde_json::from_str(delta.history.get())?;
            parts.push(history.input_delta);
            id = base;
            base = parent;
        } else {
            let snapshot = StoredOp::decode(&value)?;
            break model_input(&snapshot)
                .context("invalid span history snapshot")?
                .clone();
        }
    };
    input.extend(parts.into_iter().rev().flatten());
    op.row_mut().input = Some(Value::Array(input));
    Ok(op)
}

/// Rebase a surviving delta before deleting its predecessor. Since each delta
/// uses the preceding input, at most one link crosses a single prune boundary.
pub(super) fn prune(db: &Connection) -> anyhow::Result<()> {
    let cutoff: Option<u64> =
        db.query_row("SELECT min(position) FROM heads", [], |row| row.get(0))?;
    let Some(cutoff) = cutoff.filter(|cutoff| *cutoff > 0) else {
        return Ok(());
    };
    let survivor: Option<(u64, Vec<u8>, u64)> = db.query_row(
        "SELECT position,value,history_base FROM ops WHERE position>? AND history_base<=? ORDER BY position LIMIT 1",
        params![cutoff, cutoff], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).optional()?;
    if let Some((id, value, base)) = survivor {
        let op = decode(db, id, Some(base), &value)?;
        db.execute(
            "UPDATE ops SET value=?,history_base=NULL WHERE position=?",
            params![StoredOp::encode(&op)?, id],
        )?;
    }
    db.execute("DELETE FROM ops WHERE position<=?", [cutoff])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::translate::SpanRow;
    use serde_json::json;

    fn op(id: &str, input: Value, output: Option<Value>) -> SpanOp {
        SpanOp::Insert(SpanRow {
            span_id: id.into(),
            span_type: SpanType::Llm,
            input: Some(input),
            output,
            turn_span_id: Some("turn".into()),
            ..Default::default()
        })
    }

    fn stored(db: &Connection, id: u64) -> SpanOp {
        let (bytes, base): (Vec<u8>, Option<u64>) = db
            .query_row(
                "SELECT value,history_base FROM ops WHERE position=?",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        decode(db, id, base, &bytes).unwrap()
    }

    #[test]
    fn deltas_survive_pruning_restart_and_non_append_changes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("spans.sqlite");
        let db = super::super::store::open_connection(&path).unwrap();
        let first = json!([{"role":"user","content":"A".repeat(8192)}]);
        let mut second = first.as_array().unwrap().clone();
        second.push(json!({"role":"assistant","content":"response"}));
        let mut third = second.clone();
        third.push(json!({"role":"user","content":"next"}));
        let ops = [
            op("a", first, Some(json!(["first output"]))),
            op("b", json!(second), Some(json!(["second output"]))),
            op("c", json!(third), None),
            op("d", json!([{"role":"user","content":"reset"}]), None),
        ];
        for item in &ops {
            insert(&db, &StoredOp::encode(item).unwrap()).unwrap();
        }
        let bases: Vec<Option<u64>> = db
            .prepare("SELECT history_base FROM ops ORDER BY position")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(bases, [None, Some(1), Some(2), None]);
        for (i, expected) in ops.iter().enumerate() {
            let actual = stored(&db, i as u64 + 1);
            assert_eq!(
                serde_json::to_value(&actual).unwrap(),
                serde_json::to_value(expected).unwrap()
            );
            assert_eq!(actual.row().turn_span_id, expected.row().turn_span_id);
        }
        db.execute(
            "INSERT INTO heads(route,position,progress_ms) VALUES ('slow',0,0),('fast',2,0)",
            [],
        )
        .unwrap();
        prune(&db).unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM ops", [], |r| r.get::<_, u64>(0))
                .unwrap(),
            4
        );
        db.execute("UPDATE heads SET position=2 WHERE route='slow'", [])
            .unwrap();
        prune(&db).unwrap();
        assert_eq!(
            db.query_row("SELECT history_base FROM ops WHERE position=3", [], |r| {
                r.get::<_, Option<u64>>(0)
            })
            .unwrap(),
            None
        );
        drop(db);
        let db = super::super::store::open_connection(&path).unwrap();
        for (i, expected) in ops.iter().enumerate().skip(2) {
            let actual = stored(&db, i as u64 + 1);
            assert_eq!(
                serde_json::to_value(&actual).unwrap(),
                serde_json::to_value(expected).unwrap()
            );
            assert_eq!(actual.row().turn_span_id, expected.row().turn_span_id);
        }
    }
    #[tokio::test]
    async fn failed_prune_rolls_back_rebase_and_delivery_head() {
        use crate::collections::{SessionStorage, Translated};
        use crate::wire::SessionRoute;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("atomic.sqlite");
        let storage = SessionStorage::at(&path).await.unwrap();
        let route = SessionRoute::default();
        storage.register(&route).await.unwrap();
        let key = serde_json::to_string(&route).unwrap();
        let first = json!([{"role":"user","content":"A".repeat(8192)}]);
        let mut second = first.as_array().unwrap().clone();
        second.push(json!({"role":"assistant","content":"result"}));
        let expected = op("b", json!(second), Some(json!("separate output")));
        storage
            .commit_translation(Translated {
                input: 1,
                ops: vec![op("a", first, None), expected],
                ..Default::default()
            })
            .await
            .unwrap();
        let db = Connection::open(&path).unwrap();
        db.execute_batch("CREATE TRIGGER reject_prune BEFORE DELETE ON ops BEGIN SELECT RAISE(FAIL,'prune failed'); END;").unwrap();
        assert!(storage.remove_through(&key, 0, 1).await.is_err());
        assert_eq!(
            db.query_row("SELECT position FROM heads WHERE route=?", [&key], |r| r
                .get::<_, u64>(0))
                .unwrap(),
            0
        );
        assert_eq!(
            db.query_row("SELECT history_base FROM ops WHERE position=2", [], |r| {
                r.get::<_, Option<u64>>(0)
            })
            .unwrap(),
            Some(1)
        );
        db.execute_batch("DROP TRIGGER reject_prune").unwrap();
        storage.remove_through(&key, 0, 1).await.unwrap();
        drop(storage);
        drop(db);
        let reopened = SessionStorage::at(&path).await.unwrap();
        let rows = reopened
            .read_after(1, usize::MAX, std::time::Duration::MAX)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0]
                .op
                .row()
                .input
                .as_ref()
                .unwrap()
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(rows[0].op.row().output, Some(json!("separate output")));
        assert_eq!(rows[0].op.row().turn_span_id.as_deref(), Some("turn"));
    }
    #[test]
    fn long_delta_chain_reconstructs_iteratively() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chain.sqlite");
        let mut db = super::super::store::open_connection(&path).unwrap();
        let first = op("first", json!(["initial"]), None);
        insert(&db, &StoredOp::encode(&first).unwrap()).unwrap();
        let mut next = op("next", json!([]), None);
        next.row_mut().input = None;
        let delta = serde_json::to_vec(&Delta {
            history: crate::history::write(&json!([]), None, Some(0)).unwrap(),
            op: serde_json::value::to_raw_value(&StoredOp::from(&next)).unwrap(),
        })
        .unwrap();
        let tx = db.transaction().unwrap();
        for id in 2..=10_001 {
            tx.execute(
                "INSERT INTO ops(position,value,history_base,history_input) VALUES (?,?,?,1)",
                params![id, delta, id - 1],
            )
            .unwrap();
        }
        tx.commit().unwrap();
        assert_eq!(stored(&db, 10_001).row().input, Some(json!(["initial"])));
    }
}
