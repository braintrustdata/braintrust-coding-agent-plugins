//! Compact pending model inputs as snapshots and append-only deltas. A delta
//! references the preceding retained model request and its output. The
//! first survivor is rebased before pruning its predecessor in the same transaction.
use super::span_ops::StoredOp;
use crate::translate::{messages::WeakMessages, CowSpanOp, Messages, SpanOp, SpanType};
use anyhow::{ensure, Context};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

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

/// Only a weak reference crosses handoffs. A translator or queued operation
/// can keep the prefix alive, but a finished session never pins it here.
#[derive(Clone)]
pub(super) struct History {
    position: u64,
    input: Messages,
    // Within a transaction/window, reuse the previous response. A weak
    // cross-transaction hint retains no output and reads it from SQLite.
    response: Option<Arc<[Value]>>,
}

#[derive(Default)]
pub(super) struct LiveHistory(parking_lot::Mutex<(u64, WeakMessages)>);
impl LiveHistory {
    pub(super) fn previous(&self) -> Option<History> {
        let (position, tip) = &*self.0.lock();
        Some(History {
            position: *position,
            response: None,
            input: tip.upgrade()?,
        })
    }
    pub(super) fn remember(&self, history: &History) {
        *self.0.lock() = (history.position, history.input.downgrade());
    }
}
impl History {
    fn new(position: u64, input: Messages, op: &SpanOp) -> Self {
        Self {
            position,
            input,
            response: Some(output_messages(op.row().output.as_ref()).into()),
        }
    }
    pub(super) fn share(&self, mut op: SpanOp) -> CowSpanOp {
        op.row_mut().input = None;
        op.row_mut().message_history = Some(self.input.clone());
        CowSpanOp::deferred(move || {
            op.row_mut().expand_input();
            op
        })
    }
}

fn output_messages(output: Option<&Value>) -> &[Value] {
    match output {
        Some(Value::Array(messages)) => messages,
        Some(message @ Value::Object(_)) => std::slice::from_ref(message),
        _ => &[],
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

fn fetch(db: &Connection, id: u64) -> anyhow::Result<(Vec<u8>, Option<u64>)> {
    db.query_row(
        "SELECT value,history_base FROM ops WHERE position=? AND history_input=1",
        [id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .optional()?
    .context("missing span history base")
}

/// A stored request contributes its input suffix and (for the next request)
/// its own output. Legacy input-only deltas already contain the prior output.
struct Part {
    input: Vec<Value>,
    include_output: bool,
}

/// Attachments belong to this operation, even if its input is a delta.
/// No predecessor needs to be loaded to retrieve its descriptors.
pub(super) fn attachment_list(
    bytes: &[u8],
    delta: bool,
) -> anyhow::Result<Vec<crate::attachments::Attachment>> {
    let (mut op, _, _) = unpack(bytes, delta)?;
    Ok(std::mem::take(&mut op.row_mut().attachments))
}

fn unpack(bytes: &[u8], delta: bool) -> anyhow::Result<(SpanOp, Option<Part>, Option<usize>)> {
    if !delta {
        let mut op = StoredOp::decode(bytes)?;
        let part = match &mut op {
            SpanOp::Insert(row)
                if row.span_type == SpanType::Llm
                    && row.input.as_ref().is_some_and(Value::is_array) =>
            {
                let Some(Value::Array(input)) = row.input.take() else {
                    anyhow::bail!("expected model messages")
                };
                Some(Part {
                    input,
                    include_output: false,
                })
            }
            _ => None,
        };
        return Ok((op, part, Some(bytes.len())));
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
    let mut op = SpanOp::try_from(op)?;
    ensure!(
        op.row().input.is_none() && op.row().output.is_none(),
        "delta operation has a history"
    );
    op.row_mut().output = history.output;
    Ok((
        op,
        Some(Part {
            input,
            include_output,
        }),
        expanded_bytes,
    ))
}

/// Follow dependencies only on a cold seek. A warm seek needs just the
/// previous response to validate the OTel append boundary.
fn load(
    db: &Connection,
    mut id: u64,
    previous: Option<&History>,
) -> anyhow::Result<(Messages, Arc<[Value]>)> {
    if let Some(h) = previous.filter(|h| h.position == id) {
        if let Some(output) = &h.response {
            return Ok((h.input.clone(), output.clone()));
        }
    }
    let mut pending = Vec::new();
    let (mut input, mut output) = loop {
        let (bytes, base) = fetch(db, id)?;
        let (mut op, part, _) = unpack(&bytes, base.is_some())?;
        let output = op.row_mut().output.take();
        if let Some(h) = previous.filter(|h| h.position == id) {
            break (h.input.clone(), output);
        }
        let part = part.context("invalid span history snapshot")?;
        pending.push((part, output));
        let Some(base) = base else {
            break (Messages::default(), None);
        };
        ensure!(base < id, "invalid span history dependency");
        id = base;
    };
    for (part, next) in pending.into_iter().rev() {
        part.append_to(&mut input, output_messages(output.as_ref()));
        output = next;
    }
    Ok((input, output_messages(output.as_ref()).into()))
}

impl Part {
    fn append_to(self, input: &mut Messages, output: &[Value]) {
        let prior = if self.include_output { output } else { &[] };
        input.append(prior.iter().cloned().chain(self.input).map(Arc::new));
    }
}

pub(super) fn read(
    db: &Connection,
    id: u64,
    base: Option<u64>,
    bytes: &[u8],
    previous: &mut Option<History>,
) -> anyhow::Result<(SpanOp, Option<History>, usize)> {
    let (op, part, size) = unpack(bytes, base.is_some())?;
    let Some(part) = part else {
        return Ok((op, None, bytes.len()));
    };
    let (mut input, output) = if let Some(base) = base {
        ensure!(base < id, "invalid span history dependency");
        load(db, base, previous.as_ref())?
    } else {
        (Messages::default(), Arc::from([]))
    };
    part.append_to(&mut input, output.as_ref());
    let size = match size {
        Some(size) => size,
        None => StoredOp::encode(&op)?.len() + input.field_bytes(),
    };
    *previous = Some(History::new(id, input, &op));
    Ok((op, previous.clone(), size))
}

fn decode(db: &Connection, id: u64, base: Option<u64>, bytes: &[u8]) -> anyhow::Result<SpanOp> {
    let (mut op, history, _) = read(db, id, base, bytes, &mut None)?;
    if let Some(h) = history {
        op.row_mut().input = Some(h.input.materialize());
    }
    Ok(op)
}

/// Native snapshots normally share their exact predecessor. A restarted
/// translator, a different scope, or an agent supplying complete arrays
/// needs a content check before using the same on-disk delta format.
enum Incoming<'a> {
    Snapshot(&'a Messages),
    Array(Vec<Value>),
}
impl Incoming<'_> {
    fn suffix(&self, parent: &Messages, prior: &[Value]) -> Option<Vec<&Value>> {
        fn strip<'a, 'b>(
            mut input: impl Iterator<Item = &'a Value>,
            prefix: impl Iterator<Item = &'b Value>,
        ) -> Option<Vec<&'a Value>> {
            for message in prefix {
                if !same_message(input.next()?, message) {
                    return None;
                }
            }
            Some(input.collect())
        }
        match self {
            Self::Snapshot(input) => match input.after(parent) {
                Some(tail) => strip(tail.iter().map(Arc::as_ref), prior.iter()),
                None => strip(input.iter(), parent.iter().chain(prior)),
            },
            Self::Array(input) => strip(input.iter(), parent.iter().chain(prior)),
        }
    }

    fn into_messages(self, mut prefix: Messages) -> Messages {
        match self {
            Self::Snapshot(input) => input.clone(),
            Self::Array(input) => {
                prefix.append(input.into_iter().skip(prefix.len()).map(Arc::new));
                prefix
            }
        }
    }
}

pub(super) fn insert(
    db: &Connection,
    bytes: &[u8],
    native: Option<&Messages>,
    previous: &mut Option<History>,
) -> anyhow::Result<Option<History>> {
    let (mut op, part, _) = unpack(bytes, false)?;
    let incoming = match (native, part) {
        (Some(input), _) => Incoming::Snapshot(input),
        (None, Some(part)) => Incoming::Array(part.input),
        (None, None) => {
            db.execute("INSERT INTO ops(value) VALUES (?)", [bytes])?;
            return Ok(None);
        }
    };
    let base: Option<u64> = db.query_row(
        "SELECT max(position) FROM ops WHERE history_input=1",
        [],
        |r| r.get(0),
    )?;
    let mut prefix = Messages::default();
    let mut encoded = None;
    let expanded = bytes.len() + native.map_or(0, Messages::field_bytes);
    if let Some(id) = base {
        let (parent, prior) = load(db, id, previous.as_ref())?;
        if let Some(tail) = incoming.suffix(&parent, &prior) {
            prefix = parent;
            let output = op.row_mut().output.take();
            let delta = Delta {
                history: HistoryDelta {
                    suffix: Suffix::MessagesDelta(tail),
                    output: output.as_ref(),
                },
                op: StoredOp::from(&op),
                expanded_bytes: Some(expanded),
            };
            let value = serde_json::to_vec(&delta)?;
            op.row_mut().output = output;
            if value.len() < expanded {
                encoded = Some(value);
            }
        }
    }
    let input = incoming.into_messages(prefix);
    let snapshot;
    let value = if let Some(value) = encoded.as_deref() {
        value
    } else if native.is_some() {
        op.row_mut().message_history = Some(input.clone());
        snapshot = StoredOp::encode(&op)?;
        &snapshot
    } else {
        bytes
    };
    db.execute(
        "INSERT INTO ops(value,history_base,history_input) VALUES (?,?,1)",
        params![value, base.filter(|_| encoded.is_some())],
    )?;
    *previous = Some(History::new(db.last_insert_rowid() as u64, input, &op));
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
            insert(&db, &StoredOp::encode(item).unwrap(), None, &mut previous)
                .unwrap()
                .unwrap()
        };
        let a = insert_op(&first);
        let b = insert_op(&second);
        assert!(b.input.after(&a.input).is_some());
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
        assert!(c.input.after(&b.input).is_none());
        assert_eq!(fetch(&db, c.position).unwrap().1, None);
        assert_eq!(stored(&db, c.position).row().input, edited.row().input);
        let mut window = None;
        let (snapshot, _) = fetch(&db, a.position).unwrap();
        let (_, root, _) = read(&db, a.position, None, &snapshot, &mut window).unwrap();
        let (shell, child, _) = read(&db, b.position, base, &bytes, &mut window).unwrap();
        let child = child.unwrap();
        assert!(child.input.after(&root.unwrap().input).is_some());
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
            insert(&db, &StoredOp::encode(item).unwrap(), None, &mut None).unwrap();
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
        insert(&db, &StoredOp::encode(&first).unwrap(), None, &mut None).unwrap();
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

    #[test]
    fn staged_snapshots_share_prefixes_and_budget_the_expanded_input() {
        use super::super::span_ops::StagedOp;
        let dir = tempfile::tempdir().unwrap();
        let db = super::super::store::open_connection(&dir.path().join("native.sqlite")).unwrap();
        let mut messages = Messages::default();
        let mut previous = None;
        let mut held = Vec::new();
        for i in 1..=12 {
            messages.push(json!({"role":"user","content":"あ\n".repeat(2048)}));
            let reply = json!({"role":"assistant","content":i});
            let mut item = op(&i.to_string(), messages.materialize(), Some(reply.clone()));
            let full = StoredOp::encode(&item).unwrap();
            item.row_mut().input = None;
            item.row_mut().message_history = Some(messages.clone());
            assert_eq!(StoredOp::encode(&item).unwrap(), full);
            let staged = StagedOp::new(item).unwrap();
            let record = staged.record();
            assert_eq!(record.bytes, full.len());
            assert!(record.value.len() < 1024);
            let h = insert(&db, &record.value, record.messages.as_ref(), &mut previous)
                .unwrap()
                .unwrap();
            let (bytes, base) = fetch(&db, h.position).unwrap();
            if i > 1 {
                assert_eq!(base, Some(i - 1));
                let delta: Delta = serde_json::from_slice(&bytes).unwrap();
                assert!(
                    matches!(delta.history.suffix,Suffix::MessagesDelta(tail) if tail.len()==1)
                );
            }
            held.push((h.share(staged.into_op()), full));
            messages.push(reply);
        }
        for (i, (live, expected)) in held.iter().enumerate() {
            assert_eq!(StoredOp::encode(live).unwrap(), *expected);
            assert_eq!(
                StoredOp::encode(&stored(&db, i as u64 + 1)).unwrap(),
                *expected
            );
        }
    }

    #[test]
    fn media_is_extracted_without_mutating_a_shared_input() {
        let mut messages = Messages::default();
        messages.push(json!({"role":"user","content":"data:text/plain;base64,SGk="}));
        let mut item = op("media", json!([]), None);
        item.row_mut().input = None;
        item.row_mut().message_history = Some(messages.clone());
        let staged = super::super::span_ops::StagedOp::new(item).unwrap();
        let record = staged.record();
        assert!(record.messages.is_none());
        assert_eq!(record.blobs[0].data, b"Hi");
        assert_eq!(
            messages.materialize(),
            json!([{"role":"user","content":"data:text/plain;base64,SGk="}])
        );
    }

    #[tokio::test]
    async fn checkpoint_keeps_media_until_reset_and_send_reads_it_lazily() {
        use super::super::span_ops::{Handoff, StagedOp};
        use crate::collections::{SessionStorage, Translated};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("media.sqlite");
        let route = crate::wire::SessionRoute::default();
        let key = serde_json::to_string(&route).unwrap();
        let storage = SessionStorage::at(&path).await.unwrap();
        storage.register(&route).await.unwrap();
        let (messages, blobs) = crate::attachments::capture_history(|| {
            let mut messages = Messages::default();
            messages.push(json!({"role":"user","content":"data:text/plain;base64,SGk="}));
            messages
        });
        let stage = |messages: &Messages| {
            let mut item = op("media", json!([]), None);
            item.row_mut().input = None;
            item.row_mut().message_history = Some(messages.clone());
            StagedOp::new(item).unwrap()
        };
        let state = serde_json::to_vec(&messages).unwrap();
        assert!(!String::from_utf8_lossy(&state).contains("SGk="));
        storage
            .hand_over(&mut Handoff {
                input: 1,
                ops: vec![stage(&messages)],
                history_blobs: vec![blobs.into()],
                state: Some(state.into()),
                ..Default::default()
            })
            .await
            .unwrap();
        storage.remove_through(&key, 0, 1).await.unwrap();
        drop(storage);
        let storage = SessionStorage::at(&path).await.unwrap();
        let mut restored: Messages =
            serde_json::from_slice(&storage.continuation().await.unwrap().unwrap()).unwrap();
        let base = stage(&restored);
        restored.push(json!({"role":"user","content":"again"}));
        storage
            .hand_over(&mut Handoff {
                input: 2,
                ops: vec![base, stage(&restored)],
                ..Default::default()
            })
            .await
            .unwrap();
        let queued = storage
            .read_after(1, usize::MAX, std::time::Duration::MAX)
            .await
            .unwrap()
            .pop()
            .unwrap()
            .op;
        assert!(queued.row().attachments.is_empty());
        let db = Connection::open(&path).unwrap();
        assert_eq!(
            db.query_row("SELECT history_base FROM ops WHERE position=3", [], |r| r
                .get::<_, u64>(
                0
            ))
            .unwrap(),
            2
        );
        db.execute("UPDATE attachment_blobs SET data=x'00'", [])
            .unwrap();
        assert!(queued.for_send().await.is_err());
        db.execute("UPDATE attachment_blobs SET data=x'4869'", [])
            .unwrap();
        assert_eq!(
            queued.for_send().await.unwrap().row().attachments[0].data,
            b"Hi"
        );
        assert!(queued.row().attachments.is_empty());
        storage
            .commit_translation(Translated {
                input: 3,
                state: Some(b"{}".to_vec()),
                ..Default::default()
            })
            .await
            .unwrap();
        storage.remove_through(&key, 1, 3).await.unwrap();
        assert_eq!(
            db.query_row("SELECT count(*) FROM attachment_blobs", [], |r| r
                .get::<_, usize>(0))
                .unwrap(),
            0
        );
    }
}
