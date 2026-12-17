//! Pending model requests stored as conversation segments, mirroring the
//! in-memory chain. A reset row holds a request's complete input; a delta row
//! holds only the messages added after its base request's output. Each row
//! then holds its own output messages, so the next request continues after
//! them.
//!
//! A row lives while something can still reach it: an unacknowledged row
//! built on it, or the latest request while the translator's history still
//! extends it. A reset leaves the chain before it unreachable, and pruning
//! deletes it.
use super::span_ops::{StagedRecord, StoredOp};
use crate::translate::{
    messages::{same_message, WeakMessages},
    Exchange, Messages, SpanOp,
};
use anyhow::{ensure, Context};
use rusqlite::{Connection, OptionalExtension};
use serde::{de::IgnoredAny, Deserialize, Serialize};
use serde_json::{value::RawValue, Value};
use std::sync::Arc;

/// A stored request and its conversation.
#[derive(Clone)]
pub(super) struct History {
    position: u64,
    exchange: Exchange,
}

impl History {
    pub(super) fn position(&self) -> u64 {
        self.position
    }

    /// The conversation through this request's output, where the next continues.
    fn end(&self) -> Messages {
        let mut end = self.exchange.input.clone();
        end.append(self.exchange.output.iter().cloned());
        end
    }
}

/// The latest stored request. Its input is held weakly: it stays reachable
/// only while the translator's history, or a queued op, still holds it.
#[derive(Default)]
pub(super) struct LiveHistory(parking_lot::Mutex<Option<Latest>>);

struct Latest {
    position: u64,
    input: WeakMessages,
    output: Arc<[Arc<Value>]>,
}

impl LiveHistory {
    pub(super) fn previous(&self) -> Option<History> {
        let guard = self.0.lock();
        let latest = guard.as_ref()?;
        Some(History {
            position: latest.position,
            exchange: Exchange {
                input: latest.input.upgrade()?,
                output: latest.output.clone(),
            },
        })
    }

    pub(super) fn remember(&self, history: &History) {
        *self.0.lock() = Some(Latest {
            position: history.position,
            input: history.exchange.input.downgrade(),
            output: history.exchange.output.clone(),
        });
    }

    /// The latest request's row, while a later request could still extend it.
    pub(super) fn reachable(&self) -> Option<u64> {
        self.previous().map(|history| history.position)
    }
}

/// An output that repeats the request's own messages is stored once.
#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum OutputForm {
    Message,
    Messages,
}

impl OutputForm {
    pub(super) fn of(output: &Value, exchange: &Exchange) -> Option<Self> {
        match (output, &*exchange.output) {
            (_, [message]) if same_message(output, message) => Some(Self::Message),
            (Value::Array(values), messages)
                if !messages.is_empty()
                    && values.len() == messages.len()
                    && values.iter().zip(messages).all(|(v, m)| same_message(v, m)) =>
            {
                Some(Self::Messages)
            }
            _ => None,
        }
    }

    fn restore(self, messages: &[Arc<Value>]) -> anyhow::Result<Value> {
        Ok(match self {
            Self::Message => messages
                .first()
                .context("missing output message")?
                .as_ref()
                .clone(),
            Self::Messages => messages.iter().map(|m| m.as_ref().clone()).collect(),
        })
    }
}

#[derive(Serialize, Deserialize)]
struct Row<Op, M> {
    /// The op without its input, and without an output given by `output_is`.
    op: Op,
    /// The complete input of a reset, or the messages a delta adds.
    input: Vec<M>,
    output: Vec<M>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    output_is: Option<OutputForm>,
    /// The expanded op's encoded size, which delivery budgets charge.
    bytes: usize,
}

/// The messages `exchange` adds after `base`'s output, if it continues it.
fn added<'a>(exchange: &'a Exchange, base: &History) -> Option<Vec<&'a Arc<Value>>> {
    let mut added = exchange.input.since(&base.exchange.input)?;
    let output = &base.exchange.output;
    let repeated = added.len() >= output.len()
        && added
            .iter()
            .zip(output.iter())
            .all(|(a, b)| Arc::ptr_eq(a, b));
    repeated.then(|| added.split_off(output.len()))
}

/// Store a staged op. Returns a model request's conversation, and the
/// attachments its stored messages reference: earlier messages' attachments
/// stay pinned by the rows that store them.
pub(super) fn insert(
    db: &Connection,
    record: &StagedRecord,
    previous: &mut Option<History>,
) -> anyhow::Result<(Option<History>, Vec<String>)> {
    let Some(exchange) = &record.history else {
        db.execute("INSERT INTO ops(value) VALUES (?)", [&record.value])?;
        return Ok((None, Vec::new()));
    };
    let mut delta = None;
    if let Some(base) = previous.as_ref() {
        if let Some(messages) = added(exchange, base) {
            let stored = db
                .query_row(
                    "SELECT 1 FROM ops WHERE position=? AND history_input=1",
                    [base.position],
                    |_| Ok(()),
                )
                .optional()?;
            delta = stored.map(|()| (base.position, messages));
        }
    }
    let (base, input) = match delta {
        Some((base, messages)) => (Some(base), messages.into_iter().map(|m| &**m).collect()),
        None => (None, exchange.input.iter().collect()),
    };
    let row = Row {
        op: serde_json::from_slice::<&RawValue>(&record.value)?,
        input,
        output: exchange.output.iter().map(|m| &**m).collect(),
        output_is: record.output_is,
        bytes: record.expanded,
    };
    db.execute(
        "INSERT INTO ops(value,history_base,history_input) VALUES (?,?,1)",
        rusqlite::params![serde_json::to_vec(&row)?, base],
    )?;
    let mut references = Vec::new();
    for message in row.input.iter().chain(&row.output) {
        crate::attachments::references(message, &mut references);
    }
    let history = History {
        position: db.last_insert_rowid() as u64,
        exchange: exchange.clone(),
    };
    *previous = Some(history.clone());
    Ok((
        Some(history),
        references.into_iter().map(|a| a.digest).collect(),
    ))
}

/// Decode a stored op and its delivery size. A model request gets back its
/// conversation as shared segments; `previous` carries the last one, so a
/// batch never rebuilds a conversation it has already read.
pub(super) fn read(
    db: &Connection,
    position: u64,
    base: Option<u64>,
    history: bool,
    bytes: &[u8],
    previous: &mut Option<History>,
) -> anyhow::Result<(SpanOp, usize)> {
    if !history {
        return Ok((StoredOp::decode(bytes)?, bytes.len()));
    }
    let row: Row<Box<RawValue>, Arc<Value>> = serde_json::from_slice(bytes)?;
    let mut op = StoredOp::decode(row.op.get().as_bytes())?;
    let mut input = match base {
        Some(base) => {
            ensure!(base < position, "invalid conversation base");
            load(db, base, previous)?.end()
        }
        None => Messages::default(),
    };
    input.append(row.input);
    if let Some(form) = row.output_is {
        op.row_mut().output = Some(form.restore(&row.output)?);
    }
    let exchange = Exchange {
        input,
        output: row.output.into(),
    };
    op.row_mut().message_history = Some(exchange.clone());
    *previous = Some(History { position, exchange });
    Ok((op, row.bytes))
}

/// Rebuild a stored request's conversation, walking back only as far as
/// `previous` or the last reset.
fn load(db: &Connection, mut id: u64, previous: &Option<History>) -> anyhow::Result<History> {
    let mut segments = Vec::new();
    let mut history = loop {
        if let Some(known) = previous.as_ref().filter(|h| h.position == id) {
            break Some(known.clone());
        }
        let (bytes, base): (Vec<u8>, Option<u64>) = db
            .query_row(
                "SELECT value,history_base FROM ops WHERE position=? AND history_input=1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?
            .context("missing conversation base")?;
        let row: Row<IgnoredAny, Arc<Value>> = serde_json::from_slice(&bytes)?;
        segments.push((id, row.input, row.output));
        match base {
            Some(base) => {
                ensure!(base < id, "invalid conversation base");
                id = base;
            }
            None => break None,
        }
    };
    for (position, added, output) in segments.into_iter().rev() {
        let mut input = history.as_ref().map(History::end).unwrap_or_default();
        input.append(added);
        history = Some(History {
            position,
            exchange: Exchange {
                input,
                output: output.into(),
            },
        });
    }
    history.context("empty conversation")
}

/// Delete rows every head has passed, except those still reachable: the base
/// chains of unacknowledged rows, and `latest` with its own chain.
pub(super) fn prune(db: &Connection, latest: Option<u64>) -> anyhow::Result<()> {
    let cutoff: Option<u64> =
        db.query_row("SELECT min(position) FROM heads", [], |row| row.get(0))?;
    let Some(cutoff) = cutoff else {
        return Ok(());
    };
    db.execute(
        "WITH RECURSIVE reachable(position) AS (
             SELECT history_base FROM ops WHERE position>?1 AND history_base<=?1
             UNION SELECT ?2 WHERE ?2<=?1
             UNION SELECT history_base FROM ops JOIN reachable USING(position)
                 WHERE history_base IS NOT NULL)
         DELETE FROM ops WHERE position<=?1
             AND position NOT IN (SELECT position FROM reachable WHERE position IS NOT NULL)",
        rusqlite::params![cutoff, latest],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::span_ops::StagedOp;
    use super::*;
    use crate::collections::{SessionStorage, Translated};
    use crate::translate::{SpanRow, SpanType};
    use serde_json::json;

    fn llm(id: &str, exchange: Exchange, output: Option<Value>) -> SpanOp {
        SpanOp::Insert(SpanRow {
            span_id: id.into(),
            span_type: SpanType::Llm,
            message_history: Some(exchange),
            output,
            turn_span_id: Some("turn".into()),
            ..Default::default()
        })
    }

    fn expanded(op: &SpanOp) -> String {
        let mut op = op.clone();
        op.row_mut().expand_input();
        String::from_utf8(StoredOp::encode(&op).unwrap()).unwrap()
    }

    fn stored(db: &Connection, id: u64) -> (SpanOp, Option<u64>) {
        let (bytes, base, history): (Vec<u8>, Option<u64>, bool) = db
            .query_row(
                "SELECT value,history_base,history_input FROM ops WHERE position=?",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        (
            read(db, id, base, history, &bytes, &mut None).unwrap().0,
            base,
        )
    }

    fn put(db: &Connection, op: &SpanOp, previous: &mut Option<History>) -> u64 {
        let staged = StagedOp::new(op.clone()).unwrap();
        insert(db, &staged.record(), previous).unwrap();
        db.last_insert_rowid() as u64
    }

    fn open(dir: &tempfile::TempDir) -> Connection {
        super::super::store::open_connection(&dir.path().join("history.sqlite")).unwrap()
    }

    #[test]
    fn requests_continue_after_the_previous_output_and_reset_on_edits() {
        let dir = tempfile::tempdir().unwrap();
        let db = open(&dir);
        let answer = json!({"role":"assistant","content":"answer"});
        let mut history = Messages::default();
        history.push(json!({"role":"user","content":"a".repeat(4096)}));
        let first_input = history.clone();
        let output = history.push(answer.clone());
        let first = llm(
            "a",
            Exchange::new(first_input).with_output([output]),
            Some(answer.clone()),
        );
        history.push(json!({"role":"user","content":"next"}));
        let second = llm("b", Exchange::new(history.clone()), Some(json!("separate")));
        let mut edited = Messages::default();
        edited.push(json!({"role":"user","content":"edited"}));
        let third = llm("c", Exchange::new(edited), None);

        let mut previous = None;
        let ids: Vec<_> = [&first, &second, &third]
            .map(|op| put(&db, op, &mut previous))
            .into();
        let rows: Vec<Row<Box<RawValue>, Value>> = ids
            .iter()
            .map(|id| {
                let bytes: Vec<u8> = db
                    .query_row("SELECT value FROM ops WHERE position=?", [id], |r| r.get(0))
                    .unwrap();
                serde_json::from_slice(&bytes).unwrap()
            })
            .collect();
        // The first output is stored once, as the conversation's next segment.
        assert!(!rows[0].op.get().contains("answer"));
        assert_eq!(rows[0].output, [answer]);
        assert_eq!(rows[1].input, [json!({"role":"user","content":"next"})]);
        assert!(rows[1].output.is_empty());
        for (id, (op, base)) in ids
            .iter()
            .zip([(&first, None), (&second, Some(1)), (&third, None)])
        {
            let (actual, stored_base) = stored(&db, *id);
            assert_eq!(stored_base, base);
            assert_eq!(expanded(&actual), expanded(op));
            assert_eq!(rows[*id as usize - 1].bytes, expanded(op).len());
        }
    }

    #[test]
    fn acknowledged_rows_stay_until_a_reset_makes_them_unreachable() {
        let dir = tempfile::tempdir().unwrap();
        let db = open(&dir);
        let mut history = Messages::default();
        let mut previous = None;
        let mut ops = Vec::new();
        for turn in 0..3 {
            history.push(json!({"role":"user","content":turn.to_string().repeat(1024)}));
            ops.push(llm(&turn.to_string(), Exchange::new(history.clone()), None));
        }
        let mut reset = Messages::default();
        reset.push(json!({"role":"user","content":"reset"}));
        ops.push(llm("reset", Exchange::new(reset), None));
        for op in &ops {
            put(&db, op, &mut previous);
        }
        let count = |db: &Connection| -> u64 {
            db.query_row("SELECT count(*) FROM ops", [], |r| r.get(0))
                .unwrap()
        };
        db.execute(
            "INSERT INTO heads(route,position,progress_ms) VALUES ('r',2,0)",
            [],
        )
        .unwrap();
        prune(&db, Some(4)).unwrap();
        assert_eq!(count(&db), 4, "row 3 still builds on rows 1 and 2");
        db.execute("UPDATE heads SET position=4", []).unwrap();
        prune(&db, Some(4)).unwrap();
        assert_eq!(count(&db), 1, "the latest request stays reachable");
        let (op, _) = stored(&db, 4);
        assert_eq!(expanded(&op), expanded(&ops[3]));
        prune(&db, None).unwrap();
        assert_eq!(count(&db), 0);
    }

    #[test]
    fn long_delta_chain_reconstructs_iteratively() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = open(&dir);
        let mut initial = Messages::default();
        initial.push(json!("initial"));
        put(&db, &llm("first", Exchange::new(initial), None), &mut None);
        let mut next = llm("next", Exchange::default(), None);
        next.row_mut().message_history = None;
        let encoded = StoredOp::encode(&next).unwrap();
        let delta = serde_json::to_vec(&Row::<&RawValue, Value> {
            op: serde_json::from_slice(&encoded).unwrap(),
            input: Vec::new(),
            output: Vec::new(),
            output_is: None,
            bytes: 0,
        })
        .unwrap();
        let tx = db.transaction().unwrap();
        for id in 2..=10_001 {
            tx.execute(
                "INSERT INTO ops(position,value,history_base,history_input) VALUES (?,?,?,1)",
                rusqlite::params![id, delta, id - 1],
            )
            .unwrap();
        }
        tx.commit().unwrap();
        let (op, _) = stored(&db, 10_001);
        assert_eq!(
            op.row()
                .message_history
                .as_ref()
                .unwrap()
                .input
                .materialize(),
            json!(["initial"])
        );
    }

    #[test]
    fn staged_requests_share_prefixes_and_budget_the_expanded_op() {
        let dir = tempfile::tempdir().unwrap();
        let db = open(&dir);
        let mut messages = Messages::default();
        let mut previous = None;
        let mut held = Vec::new();
        for i in 1..=12 {
            messages.push(json!({"role":"user","content":"あ\n".repeat(2048)}));
            let input = messages.clone();
            let reply = json!({"role":"assistant","content":i});
            let output = messages.push(reply.clone());
            let item = llm(
                &i.to_string(),
                Exchange::new(input).with_output([output]),
                Some(reply),
            );
            let full = expanded(&item);
            let staged = StagedOp::new(item).unwrap();
            let record = staged.record();
            assert_eq!(record.bytes, full.len());
            assert!(record.value.len() < 1024);
            insert(&db, &record, &mut previous).unwrap();
            let (bytes, base): (Vec<u8>, Option<u64>) = db
                .query_row(
                    "SELECT value,history_base FROM ops WHERE position=?",
                    [i],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            if i > 1 {
                assert_eq!(base, Some(i - 1));
                let row: Row<Box<RawValue>, Value> = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(row.input.len(), 1);
            }
            held.push((staged.into_op(), full));
        }
        for (i, (live, expected)) in held.iter().enumerate() {
            assert_eq!(expanded(live), *expected);
            assert_eq!(expanded(&stored(&db, i as u64 + 1).0), *expected);
        }
    }

    #[test]
    fn media_is_extracted_without_mutating_a_shared_input() {
        let mut messages = Messages::default();
        messages.push(json!({"role":"user","content":"data:text/plain;base64,SGk="}));
        let staged = StagedOp::new(llm("media", Exchange::new(messages.clone()), None)).unwrap();
        let record = staged.record();
        assert!(record.history.is_none());
        assert_eq!(record.blobs[0].data, b"Hi");
        assert_eq!(
            messages.materialize(),
            json!([{"role":"user","content":"data:text/plain;base64,SGk="}])
        );
    }

    #[tokio::test]
    async fn failed_prune_rolls_back_the_delivery_head() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("atomic.sqlite");
        let storage = SessionStorage::at(&path).await.unwrap();
        let route = crate::wire::SessionRoute::default();
        storage.register(&route).await.unwrap();
        let key = serde_json::to_string(&route).unwrap();
        let mut history = Messages::default();
        history.push(json!({"role":"user","content":"A".repeat(8192)}));
        let first = history.clone();
        history.push(json!({"role":"user","content":"more"}));
        let mut reset = Messages::default();
        reset.push(json!({"role":"user","content":"reset"}));
        let expected = llm("c", Exchange::new(reset), Some(json!("separate output")));
        storage
            .commit_translation(Translated {
                input: 1,
                ops: vec![
                    llm("a", Exchange::new(first), None),
                    llm("b", Exchange::new(history), None),
                    expected.clone(),
                ],
                ..Default::default()
            })
            .await
            .unwrap();
        let db = Connection::open(&path).unwrap();
        db.execute_batch("CREATE TRIGGER reject_prune BEFORE DELETE ON ops BEGIN SELECT RAISE(FAIL,'prune failed'); END;").unwrap();
        assert!(storage.remove_through(&key, 0, 2).await.is_err());
        let head = |db: &Connection| -> u64 {
            db.query_row("SELECT position FROM heads WHERE route=?", [&key], |r| {
                r.get(0)
            })
            .unwrap()
        };
        assert_eq!(head(&db), 0);
        db.execute_batch("DROP TRIGGER reject_prune").unwrap();
        storage.remove_through(&key, 0, 2).await.unwrap();
        assert_eq!(head(&db), 2);
        drop(storage);
        let reopened = SessionStorage::at(&path).await.unwrap();
        let rows = reopened
            .read_after(2, usize::MAX, std::time::Duration::MAX)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        let sent = rows[0].op.for_send().await.unwrap();
        assert_eq!(expanded(&sent), expanded(&expected));
    }

    #[tokio::test]
    async fn checkpoint_keeps_media_until_reset_and_send_reads_it_lazily() {
        use super::super::span_ops::Handoff;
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
            StagedOp::new(llm("media", Exchange::new(messages.clone()), None)).unwrap()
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
        drop(messages);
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
        // The translator resets: nothing references the conversation anymore.
        drop((queued, restored));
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
