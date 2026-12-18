//! The op differential's recorder. Test builds only.
//!
//! With `BRAINTRUST_TEST_OP_RECORD` set to a directory, every translator the registry
//! creates appends each call's input, output and resulting saved state to a
//! JSON-lines file there. `scripts/op-differential.sh` runs the test suite
//! at two revisions with the recorder on and compares the files, so a
//! refactor that must not change translator output is checked against
//! everything the suite feeds every translator, not just the fields tests
//! assert on.
//!
//! One file per test thread and session namespace keeps each file's record
//! order deterministic across runs. Lines are written already normalized so
//! that revisions compare as plain text: numbers by value (`10` and `10.0`
//! are equal), checkout and temporary paths as placeholders, and saved state
//! as a digest, since writing it in full after every call is quadratic. The
//! digest ignores array order, because saved hash sets have none.

use super::{AgentTranslator, RawValue, SessionCtx, SpanOp, TranslatorState};
use crate::wire::Envelope;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::Write;
use std::path::PathBuf;

pub(super) fn wrap(
    inner: Box<dyn AgentTranslator>,
    session_namespace: &str,
) -> Box<dyn AgentTranslator> {
    match record_path(session_namespace) {
        Some(path) => Box::new(Recorded { inner, path }),
        None => inner,
    }
}

fn record_path(session_namespace: &str) -> Option<PathBuf> {
    let dir = PathBuf::from(crate::env::var_os("BRAINTRUST_TEST_OP_RECORD")?);
    let binary = std::env::current_exe().ok()?;
    let binary = binary.file_stem()?.to_string_lossy();
    // Cargo suffixes test binaries with a build hash; drop it.
    let binary = binary.rsplit_once('-').map_or(&*binary, |(name, _)| name);
    let thread = std::thread::current();
    let name = format!(
        "{binary}.{}.{session_namespace}",
        thread.name().unwrap_or("unnamed")
    );
    let name: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || "._-".contains(c) {
                c
            } else {
                '_'
            }
        })
        .collect();
    std::fs::create_dir_all(&dir).ok()?;
    Some(dir.join(format!("{name}.jsonl")))
}

struct Recorded {
    inner: Box<dyn AgentTranslator>,
    path: PathBuf,
}

impl Recorded {
    fn record(&self, call: &str, input: Value, output: Value) {
        let state = self
            .inner
            .save_state()
            .ok()
            .and_then(|state| serde_json::from_str::<Value>(state.get()).ok())
            .map(|state| {
                let digest = Sha256::digest(unordered(normalize(state)).to_string());
                digest[..12]
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>()
            });
        let line = json!({ "call": call, "input": input, "output": output, "state": state });
        let mut line = normalize(line).to_string();
        line.push('\n');
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
        {
            // One write per line keeps concurrent appends from splitting it.
            let _ = file.write_all(line.as_bytes());
        }
    }
}

/// Rewrites what differs between runs or checkouts without saying anything
/// about the translator.
fn normalize(value: Value) -> Value {
    match value {
        Value::Number(number) => number.as_f64().map_or(Value::Number(number), Value::from),
        Value::String(text) => Value::String(scrub(&text)),
        Value::Array(items) => items.into_iter().map(normalize).collect(),
        // Keys can be paths too, such as transcript offsets keyed by file.
        Value::Object(fields) => fields
            .into_iter()
            .map(|(key, value)| (scrub(&key), normalize(value)))
            .collect(),
        other => other,
    }
}

/// Saved state holds hash sets, which serialize as arrays in random order.
/// The state digest ignores array order; ops are compared in order.
fn unordered(value: Value) -> Value {
    match value {
        Value::Array(items) => {
            let mut items: Vec<Value> = items.into_iter().map(unordered).collect();
            items.sort_by_cached_key(Value::to_string);
            Value::Array(items)
        }
        Value::Object(fields) => fields
            .into_iter()
            .map(|(key, value)| (key, unordered(value)))
            .collect(),
        other => other,
    }
}

fn scrub(text: &str) -> String {
    let checkout = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut text = text.to_owned();
    // macOS reports temporary directories both as /var/… and /private/var/….
    for dir in [checkout.canonicalize().ok(), Some(checkout.to_path_buf())]
        .into_iter()
        .flatten()
    {
        if let Some(repo) = dir.parent() {
            let (dir, repo) = (dir.to_string_lossy(), repo.to_string_lossy());
            text = text.replace(&*dir, "<checkout>").replace(&*repo, "<repo>");
        }
    }
    scrub_temp_dirs(&text)
}

/// Replaces each `…/.tmpXXXXXX` path prefix, as `tempfile` names them.
fn scrub_temp_dirs(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find("/.tmp") {
        let name_end = at + "/.tmp".len() + 6;
        let is_temp = rest
            .get(at + "/.tmp".len()..name_end)
            .is_some_and(|name| name.bytes().all(|b| b.is_ascii_alphanumeric()));
        if !is_temp {
            out.push_str(&rest[..at + 1]);
            rest = &rest[at + 1..];
            continue;
        }
        let start = rest[..at]
            .rfind(|c: char| c.is_whitespace() || c == '"' || c == '\'')
            .map_or(0, |i| i + 1);
        out.push_str(&rest[..start]);
        out.push_str("<tmp>");
        rest = &rest[name_end..];
    }
    out.push_str(rest);
    out
}

/// Serializes a call's result, including the sink-only row fields that the
/// row's own serialization skips.
fn result<T>(result: &anyhow::Result<T>, ops: impl Fn(&T) -> Value) -> Value {
    match result {
        Ok(value) => json!({ "ok": ops(value) }),
        Err(error) => json!({ "error": format!("{error:#}") }),
    }
}

fn ops(ops: &[SpanOp]) -> Value {
    ops.iter()
        .map(|op| {
            let row = op.row();
            json!({
                "op": match op { SpanOp::Insert(_) => "insert", SpanOp::Merge(_) => "merge" },
                "row": row,
                "late_merge_key": row.late_merge_key,
                "late_merge_version": row.late_merge_version,
                "turn_span_id": row.turn_span_id,
                "is_turn": row.is_turn,
            })
        })
        .collect()
}

impl TranslatorState for Recorded {
    fn save_state(&self) -> anyhow::Result<Box<RawValue>> {
        self.inner.save_state()
    }
    fn restore_state(&mut self, state: &RawValue) -> anyhow::Result<()> {
        let outcome = self.inner.restore_state(state);
        let input = serde_json::from_str::<Value>(state.get()).unwrap_or(Value::Null);
        self.record("restore_state", input, result(&outcome, |()| Value::Null));
        outcome
    }
}

impl AgentTranslator for Recorded {
    fn handle(&mut self, event: &Envelope, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        let outcome = self.inner.handle(event, ctx);
        self.record("handle", json!(event), result(&outcome, |batch| ops(batch)));
        outcome
    }
    fn drain_pending(&mut self, ctx: &SessionCtx) -> anyhow::Result<Option<Vec<SpanOp>>> {
        let outcome = self.inner.drain_pending(ctx);
        self.record(
            "drain_pending",
            Value::Null,
            result(&outcome, |batch| batch.as_deref().map_or(Value::Null, ops)),
        );
        outcome
    }
    fn checkpoint(&mut self, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        let outcome = self.inner.checkpoint(ctx);
        self.record(
            "checkpoint",
            Value::Null,
            result(&outcome, |batch| ops(batch)),
        );
        outcome
    }
    fn finalize(&mut self, ctx: &SessionCtx) -> anyhow::Result<Vec<SpanOp>> {
        let outcome = self.inner.finalize(ctx);
        self.record(
            "finalize",
            Value::Null,
            result(&outcome, |batch| ops(batch)),
        );
        outcome
    }
    fn prepare_retirement(&mut self) {
        self.inner.prepare_retirement();
        self.record("prepare_retirement", Value::Null, Value::Null);
    }
    fn checkpoint_at(
        &mut self,
        ctx: &SessionCtx,
        bounds: &HashMap<String, u64>,
    ) -> anyhow::Result<Vec<SpanOp>> {
        let outcome = self.inner.checkpoint_at(ctx, bounds);
        self.record(
            "checkpoint_at",
            json!(bounds),
            result(&outcome, |batch| ops(batch)),
        );
        outcome
    }
    fn finalize_at(
        &mut self,
        ctx: &SessionCtx,
        bounds: &HashMap<String, u64>,
    ) -> anyhow::Result<Vec<SpanOp>> {
        let outcome = self.inner.finalize_at(ctx, bounds);
        self.record(
            "finalize_at",
            json!(bounds),
            result(&outcome, |batch| ops(batch)),
        );
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recordings_normalize_numbers_and_run_specific_paths() {
        let checkout = env!("CARGO_MANIFEST_DIR");
        let value = json!({
            "n": 10,
            "path": format!("{checkout}/tests/fixture.jsonl"),
            "temp": "/var/folders/x/T/.tmpAb12Cd/events.jsonl and /.tmpshort",
            "/private/var/folders/x/T/.tmpAb12Cd/a.jsonl": 1,
        });
        assert_eq!(
            normalize(value),
            json!({
                "n": 10.0,
                "path": "<checkout>/tests/fixture.jsonl",
                "temp": "<tmp>/events.jsonl and /.tmpshort",
                "<tmp>/a.jsonl": 1.0,
            })
        );
    }
}
