//! Owned copy-on-write span operations for asynchronous route fan-out.
use super::SpanOp;
use std::sync::{Arc, Weak};

#[derive(Clone)]
struct Payload {
    op: SpanOp,
    /// Where referenced attachments are stored. Bytes are read only to send.
    storage: Option<crate::collections::SessionStorage>,
}

pub(crate) struct WeakSpanOp(Weak<Payload>);

impl WeakSpanOp {
    pub(crate) fn upgrade(&self) -> Option<CowSpanOp> {
        self.0.upgrade().map(CowSpanOp)
    }
}

/// A route's independently mutable reference to a canonical span operation.
/// Clones share immutable data; mutation copies only when another owner exists.
#[derive(Clone)]
pub struct CowSpanOp(Arc<Payload>);
impl std::fmt::Debug for CowSpanOp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("CowSpanOp").field(self.as_ref()).finish()
    }
}
impl CowSpanOp {
    pub fn new(op: SpanOp) -> Self {
        Self(Arc::new(Payload { op, storage: None }))
    }

    pub(crate) fn with_storage(mut self, storage: crate::collections::SessionStorage) -> Self {
        Arc::make_mut(&mut self.0).storage = Some(storage);
        self
    }

    /// A complete operation for one submission attempt: the shared history is
    /// copied into an input array, and every attachment the op references is
    /// read from disk. The canonical operation keeps neither, so the copy
    /// ends with the send.
    pub(crate) async fn for_send(&self) -> anyhow::Result<Self> {
        let row = self.0.op.row();
        let mut references = Vec::new();
        if self.0.storage.is_some() {
            // Ops stored by earlier versions list their attachments.
            references.clone_from(&row.attachments);
            for value in [&row.input, &row.output].into_iter().flatten() {
                crate::attachments::references(value, &mut references);
            }
            if let Some(history) = row.message_history.as_ref() {
                if history.input.has_references() {
                    for message in history.input.iter() {
                        crate::attachments::references(message, &mut references);
                    }
                }
            }
        }
        if references.is_empty() && row.message_history.is_none() {
            return Ok(self.clone());
        }
        let mut op = self.0.op.clone();
        op.row_mut().expand_input();
        if let (Some(storage), false) = (&self.0.storage, references.is_empty()) {
            op.row_mut().attachments = storage.attachments(references).await?;
        }
        Ok(Self::new(op))
    }

    pub fn make_mut(&mut self) -> &mut SpanOp {
        &mut Arc::make_mut(&mut self.0).op
    }

    pub(crate) fn downgrade(&self) -> WeakSpanOp {
        WeakSpanOp(Arc::downgrade(&self.0))
    }
}
impl From<SpanOp> for CowSpanOp {
    fn from(op: SpanOp) -> Self {
        Self::new(op)
    }
}
impl AsRef<SpanOp> for CowSpanOp {
    fn as_ref(&self) -> &SpanOp {
        &self.0.op
    }
}
impl std::ops::Deref for CowSpanOp {
    type Target = SpanOp;
    fn deref(&self) -> &SpanOp {
        &self.0.op
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::translate::SpanRow;
    #[tokio::test]
    async fn concurrent_routes_share_until_one_mutates() {
        let canonical = CowSpanOp::new(SpanOp::Insert(SpanRow {
            input: Some(serde_json::json!({"history":"original"})),
            ..Default::default()
        }));
        let mut first = canonical.clone();
        let second = canonical.clone();
        assert!(Arc::ptr_eq(&first.0, &second.0));
        let (first, second) = tokio::join!(
            async move {
                let (SpanOp::Insert(row) | SpanOp::Merge(row)) = first.make_mut();
                row.input = Some(serde_json::json!({"history":"changed"}));
                first
            },
            async move { second }
        );
        assert!(!Arc::ptr_eq(&first.0, &second.0));
        let (SpanOp::Insert(row) | SpanOp::Merge(row)) = second.as_ref();
        assert_eq!(row.input.as_ref().unwrap()["history"], "original");
        assert!(Arc::ptr_eq(&canonical.0, &second.0));
        let weak = first.downgrade();
        drop(first);
        assert!(
            weak.upgrade().is_none(),
            "no route cache pins a finished payload"
        );
    }
}
