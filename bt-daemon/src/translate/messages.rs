//! Model conversations as immutable chains of message segments. Each segment
//! links to the one before it, back to the last reset, so every request in a
//! conversation shares one history instead of holding its own copy. A reset
//! starts a new chain; the old one is freed when nothing references it.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::{Arc, Weak};

#[derive(Clone, Default)]
pub struct Messages(Option<Arc<Chunk>>);

#[derive(Default)]
pub(crate) struct WeakMessages(Weak<Chunk>);
impl WeakMessages {
    pub(crate) fn upgrade(&self) -> Option<Messages> {
        Some(Messages(Some(self.0.upgrade()?)))
    }
}

struct Chunk {
    parent: Messages,
    // Native message content can include arbitrary tool arguments and results.
    values: Vec<Arc<Value>>,
    len: usize,
    bytes: usize,
    media: bool,
    references: bool,
}

impl Drop for Chunk {
    fn drop(&mut self) {
        // Free a long chain iteratively rather than recursively.
        let mut parent = self.parent.0.take();
        while let Some(mut chunk) = parent.and_then(Arc::into_inner) {
            parent = chunk.parent.0.take();
        }
    }
}

impl Messages {
    pub(crate) fn downgrade(&self) -> WeakMessages {
        WeakMessages(self.0.as_ref().map(Arc::downgrade).unwrap_or_default())
    }

    pub(crate) fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |tail| tail.len)
    }

    /// Add a segment. Earlier segments, and every holder of them, are unchanged.
    pub(crate) fn append(&mut self, values: impl IntoIterator<Item = Arc<Value>>) {
        let values: Vec<_> = values.into_iter().collect();
        if values.is_empty() {
            return;
        }
        let len = self.len() + values.len();
        let media = self.has_media() || values.iter().any(|v| crate::attachments::contains(v));
        // Each appended item adds its JSON and a comma except the first.
        let mut references = self.has_references();
        let mut bytes = self.array_bytes() - usize::from(self.len() == 0);
        for value in &values {
            let encoded = value.to_string();
            references |= encoded.contains(r#""_bt_attachment""#);
            bytes += encoded.len() + 1;
        }
        self.0 = Some(Arc::new(Chunk {
            parent: self.clone(),
            values,
            len,
            bytes,
            media,
            references,
        }));
    }

    /// Add one message, extending the newest segment while nothing shares it.
    pub(crate) fn push(&mut self, value: Value) -> Arc<Value> {
        let value = crate::attachments::history_message(value);
        // `get_mut` fails while any strong or weak reference shares the segment.
        if let Some(tail) = self.0.as_mut().and_then(Arc::get_mut) {
            let encoded = value.to_string();
            tail.references |= encoded.contains(r#""_bt_attachment""#);
            tail.bytes += 1 + encoded.len();
            tail.media |= crate::attachments::contains(&value);
            tail.len += 1;
            tail.values.push(value.clone());
        } else {
            self.append([value.clone()]);
        }
        value
    }

    /// Continue from a native request that resends its complete history. An
    /// unchanged prefix is shared; any other change starts a new chain.
    pub(crate) fn extend_from(&mut self, snapshot: Vec<Value>) {
        let shared = self.len() <= snapshot.len()
            && self
                .iter()
                .zip(&snapshot)
                .all(|(retained, native)| same_message(retained, native));
        if !shared {
            *self = Self::default();
        }
        let start = self.len();
        self.append(
            snapshot
                .into_iter()
                .skip(start)
                .map(crate::attachments::history_message),
        );
    }

    pub(crate) fn field_bytes(&self) -> usize {
        self.array_bytes() + r#","input":"#.len()
    }

    pub(crate) fn has_references(&self) -> bool {
        self.0.as_ref().is_some_and(|c| c.references)
    }

    pub(crate) fn has_media(&self) -> bool {
        self.0.as_ref().is_some_and(|c| c.media)
    }

    fn array_bytes(&self) -> usize {
        self.0.as_ref().map_or(2, |c| c.bytes)
    }

    /// Every message from the last reset, in order.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &Value> {
        let mut chunks = Vec::new();
        let mut current = self;
        while let Some(chunk) = &current.0 {
            chunks.push(chunk.values.as_slice());
            current = &chunk.parent;
        }
        chunks.into_iter().rev().flatten().map(Arc::as_ref)
    }

    /// The messages added after `base`, if this chain continues it.
    pub(crate) fn since(&self, base: &Self) -> Option<Vec<&Arc<Value>>> {
        let base = base.0.as_ref()?;
        let mut current = self.0.as_ref()?;
        let mut chunks = Vec::new();
        while !Arc::ptr_eq(current, base) {
            if current.len <= base.len {
                return None;
            }
            chunks.push(current.values.as_slice());
            current = current.parent.0.as_ref()?;
        }
        Some(chunks.into_iter().rev().flatten().collect())
    }

    pub(crate) fn materialize(&self) -> Value {
        Value::Array(self.iter().cloned().collect())
    }
}

/// Value equality ignores object order and the sign of zero. Both are
/// preserved when the embedding CLI enables serde_json's preserve_order.
pub(crate) fn same_message(left: &Value, right: &Value) -> bool {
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

impl std::fmt::Debug for Messages {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Messages")
            .field("len", &self.len())
            .finish()
    }
}
impl Serialize for Messages {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_seq(self.iter())
    }
}
impl<'de> Deserialize<'de> for Messages {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let mut input = Self::default();
        input.append(Vec::<Arc<Value>>::deserialize(d)?);
        Ok(input)
    }
}

/// One model request's place in its conversation: the messages it was sent,
/// then the messages it added. The next request continues after both.
#[derive(Clone, Default)]
pub struct Exchange {
    pub(crate) input: Messages,
    pub(crate) output: Arc<[Arc<Value>]>,
}

impl Exchange {
    pub fn new(input: Messages) -> Self {
        Self {
            input,
            output: Arc::from([]),
        }
    }

    /// Messages this request added to its conversation, as later inputs
    /// repeat them. They must be the same instances the history holds.
    pub(crate) fn with_output(mut self, output: impl IntoIterator<Item = Arc<Value>>) -> Self {
        self.output = output.into_iter().collect();
        self
    }
}

impl std::fmt::Debug for Exchange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Exchange")
            .field("input", &self.input.len())
            .field("output", &self.output.len())
            .finish()
    }
}

/// An unexpanded row still serializes its complete input.
impl Serialize for Exchange {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.input.serialize(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn requests_share_segments_and_find_their_suffix() {
        let mut history = Messages::default();
        history.push(json!("a"));
        let first = history.clone();
        history.push(json!("b"));
        history.push(json!("c"));
        let second = history.clone();
        let added: Vec<_> = second.since(&first).unwrap().into_iter().cloned().collect();
        assert_eq!(added, [Arc::new(json!("b")), Arc::new(json!("c"))]);
        assert!(first.since(&second).is_none());
        assert_eq!(first.materialize(), json!(["a"]));
        assert_eq!(second.materialize(), json!(["a", "b", "c"]));
    }

    #[test]
    fn native_snapshots_share_an_unchanged_prefix() {
        let mut history = Messages::default();
        history.extend_from(vec![json!("a")]);
        let first = history.clone();
        history.extend_from(vec![json!("a"), json!("b")]);
        assert_eq!(history.since(&first).unwrap().len(), 1);
        let second = history.clone();
        history.extend_from(vec![json!("x"), json!("b")]);
        assert!(history.since(&second).is_none());
        assert_eq!(history.materialize(), json!(["x", "b"]));
    }

    #[test]
    fn signed_zero_is_a_history_change() {
        assert!(!same_message(
            &json!({"tool":[-0.0]}),
            &json!({"tool":[0.0]})
        ));
    }
}
