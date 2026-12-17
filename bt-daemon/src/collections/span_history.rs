//! Compact pending model inputs as snapshots and append-only deltas. A delta
//! references the preceding retained model request and its output. The
//! first survivor is rebased before pruning its predecessor in the same transaction.
use super::span_ops::StoredOp;
use crate::translate::{CowSpanOp, SpanOp, SpanType};
use anyhow::{ensure, Context};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

/// A reset has no predecessor. A link consumes the parent's output exactly
/// once, before its own input delta (OTel GenAI proposal #365). Earlier draft
/// databases included that output in the delta itself.
struct Segment {
    parent: Option<Arc<Segment>>,
    include_output: bool,
    // Message bodies and provider extensions must round-trip verbatim.
    input: Vec<Value>,
    output: Option<Value>,
}

// Value equality can ignore object order and the sign of zero. Preserve
// both when the embedding CLI enables serde_json's preserve_order feature.
fn same_message(left: &Value, right: &Value) -> bool {
    match (left, right) {
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((k, v), (key, value))| k == key && same_message(v, value))
        }
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same_message(a, b))
        }
        (Value::Number(a), Value::Number(b)) if a.is_f64() => {
            a == b && a.as_f64().map(f64::to_bits) == b.as_f64().map(f64::to_bits)
        }
        _ => left == right,
    }
}

impl Segment {
    fn output_messages(&self) -> &[Value] {
        match &self.output {
            Some(Value::Array(messages)) => messages,
            Some(message @ Value::Object(_)) => std::slice::from_ref(message),
            _ => &[],
        }
    }

    fn messages(&self) -> impl Iterator<Item = &Value> {
        let mut parts = Vec::new();
        let mut current = self;
        loop {
            parts.push(current.input.as_slice());
            let Some(parent) = current.parent.as_deref() else {
                break;
            };
            if current.include_output {
                parts.push(parent.output_messages());
            }
            current = parent;
        }
        parts.into_iter().rev().flatten()
    }

    fn prefix(&self, input: &[Value]) -> Option<usize> {
        let mut count = 0;
        for message in self.messages().chain(self.output_messages()) {
            if !same_message(input.get(count)?, message) {
                return None;
            }
            count += 1;
        }
        (count > 0).then_some(count)
    }

    fn restore(&self, mut op: SpanOp) -> SpanOp {
        op.row_mut().input = Some(Value::Array(self.messages().cloned().collect()));
        op.row_mut().output = self.output.clone();
        op
    }
}

// A backlog can contain arbitrarily many turns. Release the unique suffix
// iteratively, stopping at the first segment still held by another operation.
impl Drop for Segment {
    fn drop(&mut self) {
        let mut parent = self.parent.take();
        while let Some(mut unique) = parent.and_then(Arc::into_inner) {
            parent = unique.parent.take();
        }
    }
}

#[derive(Clone)]
pub(super) struct History {
    position: u64,
    segment: Arc<Segment>,
}

/// Share across live handoffs only while a queued operation still owns it.
/// SQLite remains authoritative for the identity of the previous row.
#[derive(Default)]
pub(super) struct LiveHistory(parking_lot::Mutex<(u64, std::sync::Weak<Segment>)>);
impl LiveHistory {
    pub(super) fn previous(&self) -> Option<History> {
        let (position, segment) = &*self.0.lock();
        Some(History {
            position: *position,
            segment: segment.upgrade()?,
        })
    }
    pub(super) fn remember(&self, history: &History) {
        *self.0.lock() = (history.position, Arc::downgrade(&history.segment));
    }
}

impl History {
    pub(super) fn share(&self, mut op: SpanOp) -> CowSpanOp {
        op.row_mut().input = None;
        op.row_mut().output = None;
        let segment = self.segment.clone();
        CowSpanOp::deferred(move || segment.restore(op))
    }
}

#[derive(Serialize, Deserialize)]
struct Delta<Op = SpanOp, Input = Vec<Value>, Output = Value> {
    history: HistoryDelta<Input, Output>,
    op: StoredOp<Op>,
    // Charge full size against delivery limits without expanding the input.
    #[serde(default)]
    expanded_bytes: Option<usize>,
}

#[derive(Serialize, Deserialize)]
struct HistoryDelta<Input, Output> {
    // Arbitrary provider messages, including tool arguments and extensions.
    #[serde(flatten)]
    suffix: Suffix<Input>,
    output: Option<Output>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Suffix<T> {
    MessagesDelta(T),
    // The first draft based each append on the previous input alone.
    InputDelta(T),
}

fn split(mut op: SpanOp) -> (SpanOp, Option<Segment>) {
    let SpanOp::Insert(row) = &mut op else {
        return (op, None);
    };
    if row.span_type != SpanType::Llm {
        return (op, None);
    }
    let Some(Value::Array(input)) = &mut row.input else {
        return (op, None);
    };
    let input = std::mem::take(input);
    row.input = None;
    let output = row.output.take();
    (
        op,
        Some(Segment {
            parent: None,
            include_output: false,
            input,
            output,
        }),
    )
}

fn fetch(db: &Connection, id: u64) -> anyhow::Result<(Vec<u8>, Option<u64>)> {
    db.query_row(
        "SELECT value,history_base FROM ops WHERE position=? AND history_input=1",
        [id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()?
    .context("missing span history base")
}

fn unpack(bytes: &[u8], delta: bool) -> anyhow::Result<(SpanOp, Option<Segment>, Option<usize>)> {
    if !delta {
        let (op, segment) = split(StoredOp::decode(bytes)?);
        return Ok((op, segment, Some(bytes.len())));
    }
    let Delta {
        history,
        op,
        expanded_bytes,
    }: Delta = serde_json::from_slice(bytes)?;
    let (include_output, input) = match history.suffix {
        Suffix::MessagesDelta(messages) => (true, messages),
        Suffix::InputDelta(messages) => (false, messages),
    };
    let op = SpanOp::try_from(op)?;
    ensure!(
        op.row().input.is_none() && op.row().output.is_none(),
        "delta operation has a history"
    );
    Ok((
        op,
        Some(Segment {
            parent: None,
            include_output,
            input,
            output: history.output,
        }),
        expanded_bytes,
    ))
}

/// Seek back to a reset or a prefix already decoded in this window.
fn load(db: &Connection, mut id: u64, previous: Option<&History>) -> anyhow::Result<Arc<Segment>> {
    let mut pending = Vec::new();
    let mut head = loop {
        if let Some(history) = previous.filter(|h| h.position == id) {
            break history.segment.clone();
        }
        let (bytes, base) = fetch(db, id)?;
        let (_, segment, _) = unpack(&bytes, base.is_some())?;
        let segment = segment.context("invalid span history snapshot")?;
        let Some(base) = base else {
            break Arc::new(segment);
        };
        ensure!(base < id, "invalid span history dependency");
        pending.push(segment);
        id = base;
    };
    for mut segment in pending.into_iter().rev() {
        segment.parent = Some(head);
        head = Arc::new(segment);
    }
    Ok(head)
}

pub(super) fn read(
    db: &Connection,
    id: u64,
    base: Option<u64>,
    bytes: &[u8],
    previous: &mut Option<History>,
) -> anyhow::Result<(SpanOp, Option<History>, usize)> {
    let (op, segment, size) = unpack(bytes, base.is_some())?;
    let Some(mut segment) = segment else {
        return Ok((op, None, bytes.len()));
    };
    if let Some(base) = base {
        ensure!(base < id, "invalid span history dependency");
        segment.parent = Some(load(db, base, previous.as_ref())?);
    }
    let history = History {
        position: id,
        segment: Arc::new(segment),
    };
    let size = match size {
        Some(size) => size,
        None => StoredOp::encode(&history.segment.restore(op.clone()))?.len(),
    };
    *previous = Some(history.clone());
    Ok((op, Some(history), size))
}

fn decode(db: &Connection, id: u64, base: Option<u64>, bytes: &[u8]) -> anyhow::Result<SpanOp> {
    let (op, history, _) = read(db, id, base, bytes, &mut None)?;
    Ok(match history {
        Some(history) => history.segment.restore(op),
        None => op,
    })
}

pub(super) fn insert(
    db: &Connection,
    bytes: &[u8],
    previous: &mut Option<History>,
) -> anyhow::Result<Option<History>> {
    let (op, segment) = split(StoredOp::decode(bytes)?);
    let Some(mut segment) = segment else {
        db.execute("INSERT INTO ops(value) VALUES (?)", [bytes])?;
        return Ok(None);
    };
    let base: Option<u64> = db.query_row(
        "SELECT max(position) FROM ops WHERE history_input=1",
        [],
        |r| r.get(0),
    )?;
    let mut encoded = None;
    if let Some(id) = base {
        let parent = load(db, id, previous.as_ref())?;
        if let Some(start) = parent.prefix(&segment.input) {
            let delta = Delta {
                history: HistoryDelta {
                    suffix: Suffix::MessagesDelta(&segment.input[start..]),
                    output: segment.output.as_ref(),
                },
                op: StoredOp::from(&op),
                expanded_bytes: Some(bytes.len()),
            };
            let value = serde_json::to_vec(&delta)?;
            if value.len() < bytes.len() {
                segment.input = segment.input.split_off(start);
                segment.parent = Some(parent);
                segment.include_output = true;
                encoded = Some(value);
            }
        }
    }
    db.execute(
        "INSERT INTO ops(value,history_base,history_input) VALUES (?,?,1)",
        params![
            encoded.as_deref().unwrap_or(bytes),
            base.filter(|_| encoded.is_some())
        ],
    )?;
    *previous = Some(History {
        position: db.last_insert_rowid() as u64,
        segment: Arc::new(segment),
    });
    Ok(previous.clone())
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
    fn signed_zero_is_a_history_change() {
        assert!(!same_message(
            &json!({"tool":[-0.0]}),
            &json!({"tool":[0.0]})
        ));
    }

    #[test]
    fn delta_excludes_previous_output_and_resets_when_it_changes() {
        let dir = tempfile::tempdir().unwrap();
        let db = super::super::store::open_connection(&dir.path().join("history.sqlite")).unwrap();
        let user = json!({"role":"user","content":"a".repeat(4096)});
        let answer = json!({"role":"assistant","content":"answer"});
        let next = json!({"role":"user","content":"next"});
        let first = op("a", json!([user]), Some(json!([answer])));
        let second = op("b", json!([user, answer, next]), Some(answer.clone()));
        let edited = op(
            "c",
            json!([user,answer,next,{"role":"assistant","content":"edited"}]),
            None,
        );
        let mut previous = None;
        let mut insert_op = |item: &SpanOp| {
            insert(&db, &StoredOp::encode(item).unwrap(), &mut previous)
                .unwrap()
                .unwrap()
        };
        let a = insert_op(&first);
        let b = insert_op(&second);
        assert!(Arc::ptr_eq(&a.segment, b.segment.parent.as_ref().unwrap()));
        let (bytes, base) = fetch(&db, b.position).unwrap();
        assert_eq!(base, Some(a.position));
        let delta: Delta = serde_json::from_slice(&bytes).unwrap();
        assert!(
            matches!(delta.history.suffix,Suffix::MessagesDelta(messages) if messages == [next.clone()])
        );
        assert_eq!(delta.history.output, Some(answer.clone()));
        assert_eq!(
            delta.expanded_bytes,
            Some(StoredOp::encode(&second).unwrap().len())
        );
        let c = insert_op(&edited);
        assert!(c.segment.parent.is_none());
        assert_eq!(stored(&db, c.position).row().input, edited.row().input);
        let mut window = None;
        let (snapshot, _) = fetch(&db, a.position).unwrap();
        let (_, root, _) = read(&db, a.position, None, &snapshot, &mut window).unwrap();
        let (shell, child, _) = read(&db, b.position, base, &bytes, &mut window).unwrap();
        let child = child.unwrap();
        assert!(Arc::ptr_eq(
            &root.unwrap().segment,
            child.segment.parent.as_ref().unwrap()
        ));
        assert!(shell.row().input.is_none());
        let shared = child.share(shell);
        let mut route = shared.clone();
        route.make_mut().row_mut().input = None;
        assert_eq!(shared.row().input, second.row().input);
        assert_eq!(shared.row().output, second.row().output);

        // The previous draft stored the assistant response in the suffix.
        let mut legacy = second.clone();
        legacy.row_mut().input = None;
        legacy.row_mut().output = None;
        let legacy = serde_json::to_vec(&json!({"op":StoredOp::from(&legacy),
            "history":{"input_delta":[answer,next],"output":answer}}))
        .unwrap();
        assert_eq!(
            decode(&db, b.position, base, &legacy).unwrap().row().input,
            second.row().input
        );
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
            op(
                "a",
                first,
                Some(json!({"role":"assistant","content":"response"})),
            ),
            op("b", json!(second), None),
            op("c", json!(third), None),
            op("d", json!([{"role":"user","content":"reset"}]), None),
        ];
        for item in &ops {
            insert(&db, &StoredOp::encode(item).unwrap(), &mut None).unwrap();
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
        insert(&db, &StoredOp::encode(&first).unwrap(), &mut None).unwrap();
        let mut next = op("next", json!([]), None);
        next.row_mut().input = None;
        let delta =
            serde_json::to_vec(&json!({"history":{"input_delta":[]},"op":StoredOp::from(&next)}))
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
