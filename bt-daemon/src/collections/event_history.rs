//! Append deltas between pending events. SQLite owns both the dependency and
//! its lifetime: a consumed event stays while an unconsumed event builds on it.
use crate::wire::RedactedEnvelope;
use anyhow::{ensure, Context};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Value};

// Native hooks already fuse prior responses into the captured history.
// Limit this optimization to the usual history fields and leave other
// payloads as self-contained snapshots.
const HISTORIES: [&str; 4] = ["/messages", "/event/messages", "/history", "/event/history"];

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Input<T> {
    input_delta: T,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredDelta<'a> {
    path: &'a str,
    #[serde(borrow)]
    envelope: &'a RawValue,
    history: Input<Vec<Value>>,
}

pub(super) fn encode(
    db: &Connection,
    base: u64,
    event: &mut RedactedEnvelope,
    snapshot_bytes: usize,
) -> anyhow::Result<Option<Vec<u8>>> {
    let Some((path, input)) = HISTORIES
        .iter()
        .find_map(|path| Some((*path, event.payload.pointer(path)?.as_array()?)))
    else {
        return Ok(None);
    };
    if input.is_empty() || snapshot_bytes < 1024 {
        return Ok(None);
    }
    let Some(previous) = load(db, base)? else {
        return Ok(None);
    };
    if previous.source != event.source
        || previous.session_id != event.session_id
        || previous.event != event.event
    {
        return Ok(None);
    }
    let Some(prefix) = previous.payload.pointer(path).and_then(Value::as_array) else {
        return Ok(None);
    };
    let Some(current_prefix) = input.get(..prefix.len()) else {
        return Ok(None);
    };
    // Compare serialized values to preserve numeric spelling and object order
    // with the embedding CLI's serde_json features.
    if prefix.is_empty() || serde_json::to_vec(prefix)? != serde_json::to_vec(current_prefix)? {
        return Ok(None);
    }
    #[derive(Serialize)]
    struct Delta<'a> {
        path: &'a str,
        envelope: &'a RedactedEnvelope,
        history: Input<&'a [Value]>,
    }
    let input = std::mem::replace(
        event.payload.pointer_mut(path).context("missing history")?,
        Value::Array(Vec::new()),
    );
    let messages = input.as_array().context("missing event messages")?;
    let bytes = serde_json::to_vec(&Delta {
        path,
        envelope: event,
        history: Input {
            input_delta: &messages[prefix.len()..],
        },
    })?;
    Ok((bytes.len() < snapshot_bytes).then_some(bytes))
}

type Row = (bool, Vec<u8>, Option<u64>);

fn row(db: &Connection, id: u64) -> anyhow::Result<Option<Row>> {
    Ok(db
        .query_row(
            "SELECT control,value,base FROM events WHERE id=?",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?)
}

fn load(db: &Connection, id: u64) -> anyhow::Result<Option<RedactedEnvelope>> {
    match row(db, id)? {
        Some((false, value, Some(base))) => expand(db, id, base, &value).map(Some),
        Some((false, value, None)) => Ok(Some(serde_json::from_slice(&value)?)),
        _ => Ok(None),
    }
}

fn delta(bytes: &[u8]) -> anyhow::Result<(RedactedEnvelope, String, Vec<Value>)> {
    let stored: StoredDelta<'_> = serde_json::from_slice(bytes)?;
    ensure!(
        HISTORIES.contains(&stored.path),
        "invalid event history path"
    );
    let event: RedactedEnvelope = serde_json::from_str(stored.envelope.get())?;
    ensure!(
        event
            .payload
            .pointer(stored.path)
            .and_then(Value::as_array)
            .is_some_and(Vec::is_empty),
        "nonempty or missing event history placeholder"
    );
    Ok((event, stored.path.to_owned(), stored.history.input_delta))
}

fn expand(
    db: &Connection,
    mut id: u64,
    mut base: u64,
    bytes: &[u8],
) -> anyhow::Result<RedactedEnvelope> {
    let (mut event, path, suffix) = delta(bytes)?;
    let mut parts = vec![suffix];
    let mut messages = loop {
        ensure!(base < id, "invalid event history dependency");
        let (control, value, parent) = row(db, base)?.context("missing event history base")?;
        ensure!(!control, "event history references a control");
        let mut previous = if let Some(parent) = parent {
            let (previous, previous_path, suffix) = delta(&value)?;
            ensure!(previous_path == path, "event history path changed");
            parts.push(suffix);
            id = base;
            base = parent;
            previous
        } else {
            serde_json::from_slice::<RedactedEnvelope>(&value)?
        };
        ensure!(
            event.source == previous.source
                && event.session_id == previous.session_id
                && event.event == previous.event,
            "event history crossed streams"
        );
        if parent.is_none() {
            break std::mem::take(
                previous
                    .payload
                    .pointer_mut(&path)
                    .and_then(Value::as_array_mut)
                    .context("missing base history")?,
            );
        }
    };
    messages.extend(parts.into_iter().rev().flatten());
    *event
        .payload
        .pointer_mut(&path)
        .and_then(Value::as_array_mut)
        .context("missing history array")? = messages;
    Ok(event)
}

pub(super) fn decode(
    db: &Connection,
    id: u64,
    base: u64,
    bytes: &[u8],
) -> anyhow::Result<(RedactedEnvelope, usize)> {
    let event = expand(db, id, base, bytes)?;
    // IDs grow by the original serialized size, even for delta rows.
    let size = usize::try_from(id - base - 1)?;
    Ok((event, size))
}

/// Delete consumed events unless an unconsumed event still builds on them.
/// Once translation catches up, or a snapshot starts a new history, the
/// consumed chain is unreachable and goes with them.
pub(super) fn remove_through(db: &Connection, through: u64) -> anyhow::Result<()> {
    db.execute(
        "WITH RECURSIVE reachable(id) AS (
             SELECT base FROM events WHERE id>?1 AND base<=?1
             UNION SELECT base FROM events JOIN reachable USING(id) WHERE base IS NOT NULL)
         DELETE FROM events WHERE id<=?1
             AND id NOT IN (SELECT id FROM reachable WHERE id IS NOT NULL)",
        [through],
    )?;
    Ok(())
}
