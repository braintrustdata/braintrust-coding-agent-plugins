//! Owned copy-on-write span operations for asynchronous route fan-out.
use super::SpanOp;
use std::sync::{Arc, LazyLock, Weak};

#[derive(Clone)]
struct Payload {
    op: Operation,
    attachments: Option<(crate::collections::SessionStorage, u64)>,
}

enum Operation {
    Ready(SpanOp),
    Deferred(LazyLock<SpanOp, Box<dyn FnOnce() -> SpanOp + Send + Sync>>),
}

impl Operation {
    fn get(&self) -> &SpanOp {
        match self {
            Self::Ready(op) => op,
            Self::Deferred(op) => op,
        }
    }
}

impl Clone for Operation {
    fn clone(&self) -> Self {
        Self::Ready(self.get().clone())
    }
}

pub(crate) struct WeakSpanOp(Weak<Payload>);

impl WeakSpanOp {
    pub(crate) fn upgrade(&self) -> Option<CowSpanOp> {
        self.0.upgrade().map(CowSpanOp)
    }
}

/// Routes share the first materialization. Mutation copies only if shared.
#[derive(Clone)]
pub struct CowSpanOp(Arc<Payload>);
impl std::fmt::Debug for CowSpanOp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("CowSpanOp").field(self.as_ref()).finish()
    }
}
impl CowSpanOp {
    pub fn new(op: SpanOp) -> Self {
        Self(Arc::new(Payload {
            op: Operation::Ready(op),
            attachments: None,
        }))
    }
    pub(crate) fn deferred(build: impl FnOnce() -> SpanOp + Send + Sync + 'static) -> Self {
        Self(Arc::new(Payload {
            op: Operation::Deferred(LazyLock::new(Box::new(build))),
            attachments: None,
        }))
    }
    pub(crate) fn with_attachments(
        mut self,
        storage: crate::collections::SessionStorage,
        position: u64,
    ) -> Self {
        Arc::make_mut(&mut self.0).attachments = Some((storage, position));
        self
    }

    pub(crate) async fn load_attachments(
        &self,
    ) -> anyhow::Result<Option<Vec<crate::attachments::Attachment>>> {
        match &self.0.attachments {
            Some((storage, position)) => storage.attachments_at(*position).await.map(Some),
            None => Ok(None),
        }
    }

    /// Never populate the canonical payload. Routes, retries and the weak
    /// replay window share only the position of the durable attachment list.
    pub(crate) async fn for_send(&self) -> anyhow::Result<Self> {
        let Some(attachments) = self.load_attachments().await? else {
            return Ok(self.clone());
        };
        let mut op = self.as_ref().clone();
        op.row_mut().attachments = attachments;
        Ok(Self::new(op))
    }

    pub fn make_mut(&mut self) -> &mut SpanOp {
        match &mut Arc::make_mut(&mut self.0).op {
            Operation::Ready(op) => op,
            Operation::Deferred(op) => LazyLock::force_mut(op),
        }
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
        self.0.op.get()
    }
}
impl std::ops::Deref for CowSpanOp {
    type Target = SpanOp;
    fn deref(&self) -> &SpanOp {
        self.as_ref()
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
