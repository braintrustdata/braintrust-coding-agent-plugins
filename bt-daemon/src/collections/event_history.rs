//! Append deltas between pending events. SQLite owns both the dependency and
//! its lifetime: a consumed event stays while an unconsumed event builds on it.
use crate::translate::{messages::same_message, Messages};
use crate::wire::RedactedEnvelope;
use anyhow::{ensure, Context};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Value};
use std::sync::Arc;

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

/// The history of the latest appended event, shared as a message chain, so
/// an append that extends it need not read it back from SQLite. It is only
/// useful while that event is pending: once translation consumes it, nothing
/// builds on it, so the cache is dropped with it.
#[derive(Clone)]
pub(super) struct LatestEvent {
    pub id: u64,
    pub history: EventHistory,
}

#[derive(Clone)]
pub(super) struct EventHistory {
    path: &'static str,
    stream: (String, String, String),
    messages: Messages,
}

impl EventHistory {
    fn of(event: &RedactedEnvelope) -> Option<(Self, &[Value])> {
        let (path, input) = HISTORIES
            .iter()
            .find_map(|path| Some((*path, event.payload.pointer(path)?.as_array()?)))?;
        let stream = (
            event.source.clone(),
            event.session_id.clone(),
            event.event.clone(),
        );
        Some((
            Self {
                path,
                stream,
                messages: Messages::default(),
            },
            input,
        ))
    }

    /// This event's history as a chain sharing the prefix it has in common
    /// with `previous`. Returns the shared length.
    fn extend(mut self, input: &[Value], previous: Option<Self>) -> (Self, usize) {
        let shared = previous.filter(|p| {
            p.path == self.path
                && p.stream == self.stream
                && p.messages.len() <= input.len()
                && p.messages
                    .iter()
                    .zip(input)
                    .all(|(a, b)| same_message(a, b))
        });
        self.messages = shared.map(|p| p.messages).unwrap_or_default();
        let start = self.messages.len();
        self.messages
            .append(input[start..].iter().cloned().map(Arc::new));
        (self, start)
    }
}

/// Encode `event` as a delta of the event before it, if that is smaller.
/// Returns the history to cache for the next append once this one commits.
pub(super) fn encode(
    db: &Connection,
    base: u64,
    event: &mut RedactedEnvelope,
    snapshot_bytes: usize,
    cached: Option<LatestEvent>,
) -> anyhow::Result<(Option<Vec<u8>>, Option<EventHistory>)> {
    let Some((history, input)) = EventHistory::of(event) else {
        return Ok((None, None));
    };
    let previous = match cached.filter(|latest| latest.id == base) {
        // Consuming the base deletes it unless a pending event builds on it.
        Some(latest) => db
            .query_row("SELECT 1 FROM events WHERE id=?", [base], |_| Ok(()))
            .optional()?
            .map(|()| latest.history),
        None => load(db, base)?
            .as_ref()
            .and_then(EventHistory::of)
            .map(|(previous, input)| previous.extend(input, None).0),
    };
    let (history, shared) = history.extend(input, previous);
    if shared == 0 || snapshot_bytes < 1024 {
        return Ok((None, Some(history)));
    }
    #[derive(Serialize)]
    struct Delta<'a> {
        path: &'a str,
        envelope: &'a RedactedEnvelope,
        history: Input<&'a [Value]>,
    }
    let input = std::mem::replace(
        event
            .payload
            .pointer_mut(history.path)
            .context("missing history")?,
        Value::Array(Vec::new()),
    );
    let messages = input.as_array().context("missing event messages")?;
    let bytes = serde_json::to_vec(&Delta {
        path: history.path,
        envelope: event,
        history: Input {
            input_delta: &messages[shared..],
        },
    })?;
    Ok((
        (bytes.len() < snapshot_bytes).then_some(bytes),
        Some(history),
    ))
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
