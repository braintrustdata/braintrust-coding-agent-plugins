//! Sinks consume [`SpanOp`]s. Phase 1 shipped the debug sink (dumps ops to
//! NDJSON); Phase 2 adds the Braintrust sink over `braintrust-sdk-rust`.
//!
//! The Braintrust sink queues writes during `emit` and observes their delivery
//! during `flush`. It can also wait during `emit` to bound the amount queued.

mod attachment_uploads;
mod braintrust;
mod debug;

pub(crate) use attachment_uploads::{legacy_attachment_conflict, AttachmentFailure};
#[cfg(test)]
pub(crate) use braintrust::configure_test_sdk_runtime;
pub use braintrust::{BraintrustSinkConfig, BraintrustSinkFactory};
pub use debug::DebugSinkFactory;

use crate::translate::SpanOp;
use crate::wire::SessionConfig;

/// A per-session sink. Created once per session; `configure` supplies the
/// resolved credentials/project/trace-attach settings (and may be re-called if
/// they change).
// `async_trait` marks its boxed futures as `must_use`; Clippy 1.99 flags that
// generated annotation as redundant on async trait methods.
#[allow(clippy::double_must_use)]
#[async_trait::async_trait]
pub trait Sink: Send {
    /// A new sink resubmitting an unacknowledged batch resumes its retry count.
    fn set_delivery_attempt(&mut self, _attempt: u32) {}

    /// Called when the session's config is (re)resolved.
    fn configure(&mut self, config: &SessionConfig) {
        let _ = config;
    }

    /// Versions of the event currently being translated, including replay.
    fn set_capture_versions(
        &mut self,
        _plugin_version: Option<&str>,
        _source_version: Option<&str>,
    ) {
    }

    /// Emit span ops. Returns the number of rows written, for status counters.
    async fn emit(&mut self, ops: &[SpanOp]) -> anyhow::Result<u64>;

    /// Shared canonical operations remain shared until a route changes them.
    /// The default adapter expands one op's history and attachments at a time.
    async fn emit_shared(&mut self, ops: &[crate::translate::CowSpanOp]) -> anyhow::Result<u64> {
        let mut emitted = 0;
        for op in ops {
            let ready = op.for_send().await?;
            emitted += self.emit(std::slice::from_ref(ready.as_ref())).await?;
        }
        Ok(emitted)
    }

    /// Deliver everything buffered (bounded by the caller's flush timeout).
    async fn flush(&mut self) -> anyhow::Result<()>;

    /// Whether the sink is holding translated rows that have intentionally
    /// not been delivered yet. Callers must not checkpoint past them because
    /// a cold worker needs to rebuild and eventually deliver that state.
    fn has_pending_delivery(&self) -> bool {
        false
    }

    /// Identifies deferred span IDs when the sink can distinguish them from
    /// writes already accepted by its destination. `None` means unknown.
    fn pending_delivery_span_ids(&self) -> Option<Vec<String>> {
        None
    }

    /// A user-facing trace permalink, once known.
    fn permalink(&self) -> Option<String> {
        None
    }
}

/// Builds a sink per session. Capture provenance belongs to span creation,
/// not to the event that happens to create the session actor.
pub trait SinkFactory: Send + Sync {
    fn create(&self, session_id: &str, source: &str) -> anyhow::Result<Box<dyn Sink>>;
}
