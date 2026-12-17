//! An immutable model input. Only the new tail is owned by each snapshot.
//! Checkpoints keep the original flat array, independent of chunk boundaries.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

#[derive(Clone, Default)]
pub struct Messages(Option<Arc<Chunk>>);

#[derive(Default)]
pub(crate) struct WeakMessages(std::sync::Weak<Chunk>);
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

    pub(crate) fn push(&mut self, value: Value) {
        let value = crate::attachments::history_message(value);
        if let Some(tail) = self.0.as_mut().and_then(Arc::get_mut) {
            let encoded = value.to_string();
            tail.references |= encoded.contains(r#""_bt_attachment""#);
            tail.bytes += 1 + encoded.len();
            tail.media |= crate::attachments::contains(&value);
            tail.len += 1;
            tail.values.push(value);
        } else {
            self.append([value]);
        }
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

    pub(crate) fn iter(&self) -> impl Iterator<Item = &Value> {
        let mut chunks = Vec::new();
        let mut current = self;
        while let Some(chunk) = &current.0 {
            chunks.push(chunk.values.as_slice());
            current = &chunk.parent;
        }
        chunks.into_iter().rev().flatten().map(Arc::as_ref)
    }

    /// An unchanged or directly extended snapshot needs no prefix scan.
    pub(crate) fn after(&self, base: &Self) -> Option<&[Arc<Value>]> {
        let tail = self.0.as_ref()?;
        let base = base.0.as_ref()?;
        if Arc::ptr_eq(tail, base) {
            return Some(&[]);
        }
        Arc::ptr_eq(tail.parent.0.as_ref()?, base).then_some(&tail.values)
    }

    pub(crate) fn materialize(&self) -> Value {
        Value::Array(self.iter().cloned().collect())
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
