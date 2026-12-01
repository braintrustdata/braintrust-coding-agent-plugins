//! Routing owns its sink behind a bounded typed port. Session dispatch is its facade.
use super::delivery::{Delivery, InputPort, OutputPort};
use super::plugins::{PluginOutcome, Plugins};
use super::prepare::Prepare;
use super::recovery::{RetryCondition, RouteFailure};
use super::submission::{
    Input as SubmissionInput, Operation, Outcome as SubmissionOutcome, Submission,
};
use super::{Completion, Stage};
use crate::{sink::Sink, translate::SpanOp, wire::SessionConfig};
use parking_lot::Mutex;
use std::{path::PathBuf, sync::Arc};
use tokio::sync::{mpsc, oneshot};

struct Request {
    config: SessionConfig,
    operation: Operation,
    policy_guard: Option<PolicyGuard>,
    reply: oneshot::Sender<Response>,
}

#[derive(Clone)]
struct PolicyGuard {
    receiver: tokio::sync::watch::Receiver<crate::system_trace_config::Policy>,
    policy: crate::system_trace_config::Policy,
    digests: Vec<Option<[u8; 32]>>,
}

impl PolicyGuard {
    fn changed(&self) -> bool {
        *self.receiver.borrow() != self.policy
            || super::consumer::global_plugin_digests(&self.policy) != self.digests
    }
}
struct Response {
    result: anyhow::Result<u64>,
    pending: bool,
    pending_span_ids: Option<Vec<String>>,
    permalink: Option<String>,
}

struct Forward;
#[async_trait::async_trait]
impl Completion for Forward {
    async fn complete(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
}

pub(crate) struct RoutingSink {
    tx: mpsc::Sender<Delivery<Request>>,
    task: tokio::task::JoinHandle<()>,
    config: Option<SessionConfig>,
    policy_guard: Option<PolicyGuard>,
    pending: bool,
    pending_span_ids: Option<Vec<String>>,
    deferred: Vec<super::live::SharedOp>,
    permalink: Option<String>,
}

impl RoutingSink {
    pub fn spawn(
        sink: Box<dyn Sink>,
        source: String,
        session_id: String,
        data_dir: PathBuf,
        last_error: Arc<Mutex<Option<String>>>,
    ) -> Self {
        let (tx, mut rx) = mpsc::channel::<Delivery<Request>>(16);
        let task = tokio::spawn(async move {
            let mut plugins = Plugins::new(&source, &session_id);
            let mut prepare = Prepare::new(&source);
            let mut submission = Submission::new(sink);
            let mut stopped = false;
            while let Ok(Some(delivery)) = InputPort::receive(&mut rx).await {
                let request = delivery.value();
                let (result, state) = match &request.operation {
                    Operation::Emit(ops) => {
                        let mut ops = ops.clone();
                        prepare.apply_shared(&mut ops, &request.config);
                        plugins.configure(&request.config.span_plugins);
                        let mut prepared = Vec::with_capacity(ops.len());
                        let mut failure = None;
                        let mut report = false;
                        for op in &ops {
                            if stopped {
                                break;
                            }
                            if request.config.span_plugins.is_empty() {
                                prepared.push(op.clone());
                                continue;
                            }
                            match plugins.process(op.as_ref()).await {
                                PluginOutcome::Prepared(op) => {
                                    prepared.push(super::live::SharedOp::new(*op))
                                }
                                PluginOutcome::Filtered => {}
                                PluginOutcome::Failed(error) => {
                                    report |= error.failure.newly_seen;
                                    if error.failure.newly_seen {
                                        if let Err(diagnostic) = crate::plugin_diagnostics::record(
                                            &data_dir,
                                            &source,
                                            &error.failure.path,
                                            &error.failure.message,
                                        ) {
                                            tracing::warn!(%diagnostic, "plugin diagnostic could not be saved");
                                        }
                                    }
                                    failure = Some((
                                        anyhow::Error::new(error.clone()),
                                        RetryCondition::Plugin {
                                            timed_out: error.failure.timed_out,
                                            path: error.failure.path.clone(),
                                            digest: error.digest,
                                            processors: error.processors.clone(),
                                        },
                                    ));
                                }
                                PluginOutcome::Unavailable(error)
                                    if error.is::<crate::span_processor::StopTracing>() =>
                                {
                                    stopped = true;
                                    prepared.clear();
                                    failure = None;
                                    break;
                                }
                                PluginOutcome::Unavailable(error) => {
                                    report = true;
                                    failure = Some((error, RetryCondition::Transient));
                                }
                            }
                        }
                        super::prepare::unique_tags(&mut prepared);
                        if !stopped
                            && request
                                .policy_guard
                                .as_ref()
                                .is_some_and(PolicyGuard::changed)
                        {
                            let request = match delivery.into_completed().await {
                                Ok(request) => request,
                                Err(failed) => {
                                    *last_error.lock() = Some(format!(
                                        "routing completion failed: {}",
                                        failed.error
                                    ));
                                    continue;
                                }
                            };
                            let state = submission.state();
                            let _ = request.reply.send(Response {
                                result: Err(anyhow::Error::new(RouteFailure {
                                    cause: anyhow::anyhow!(
                                        "global tracing policy changed during processing"
                                    ),
                                    retry: RetryCondition::Transient,
                                    emitted: 0,
                                    report: false,
                                })),
                                pending: state.pending,
                                pending_span_ids: state.pending_span_ids,
                                permalink: state.permalink,
                            });
                            continue;
                        }
                        let submit_input = SubmissionInput {
                            config: request.config.clone(),
                            operation: Operation::Emit(prepared),
                        };
                        let SubmissionOutcome::Emitted {
                            result: emitted,
                            state,
                        } = submission.process(&submit_input).await
                        else {
                            unreachable!("emit request returned a flush outcome")
                        };
                        match (emitted, failure) {
                            (Err(error), _) => (
                                Err(anyhow::Error::new(RouteFailure {
                                    cause: error.cause,
                                    retry: error.retry,
                                    emitted: 0,
                                    report: false,
                                })),
                                state,
                            ),
                            (Ok(emitted), Some((cause, retry))) => (
                                Err(anyhow::Error::new(RouteFailure {
                                    cause,
                                    retry,
                                    emitted,
                                    report,
                                })),
                                state,
                            ),
                            (Ok(_), None) if stopped => {
                                (Err(crate::span_processor::StopTracing.into()), state)
                            }
                            (Ok(emitted), None) => (Ok(emitted), state),
                        }
                    }
                    Operation::Flush => {
                        let submit_input = SubmissionInput {
                            config: request.config.clone(),
                            operation: Operation::Flush,
                        };
                        let SubmissionOutcome::Flushed { result, state } =
                            submission.process(&submit_input).await
                        else {
                            unreachable!("flush request returned an emit outcome")
                        };
                        (
                            result.map(|()| 0).map_err(|error| {
                                anyhow::Error::new(RouteFailure {
                                    cause: error.cause,
                                    retry: error.retry,
                                    emitted: 0,
                                    report: false,
                                })
                            }),
                            state,
                        )
                    }
                };
                if let Err(error) = &result {
                    if !error.is::<crate::span_processor::StopTracing>() {
                        *last_error.lock() = Some(error.to_string());
                    }
                }
                let request = match delivery.into_completed().await {
                    Ok(request) => request,
                    Err(failed) => {
                        *last_error.lock() =
                            Some(format!("routing completion failed: {}", failed.error));
                        // Dropping the unfinished request closes its reply; the
                        // caller receives an error instead of a success response.
                        continue;
                    }
                };
                let _ = request.reply.send(Response {
                    result,
                    pending: state.pending,
                    pending_span_ids: state.pending_span_ids,
                    permalink: state.permalink,
                });
            }
        });
        Self {
            tx,
            task,
            config: None,
            policy_guard: None,
            pending: false,
            pending_span_ids: None,
            deferred: Vec::new(),
            permalink: None,
        }
    }

    pub fn guard_policy(
        &mut self,
        receiver: tokio::sync::watch::Receiver<crate::system_trace_config::Policy>,
        policy: crate::system_trace_config::Policy,
        digests: Vec<Option<[u8; 32]>>,
    ) {
        self.policy_guard = Some(PolicyGuard {
            receiver,
            policy,
            digests,
        });
    }

    /// Return the original operations that have not reached the sink yet.
    /// Unknown sink state cannot safely distinguish accepted from deferred.
    pub fn deferred_ops(&self) -> Option<Vec<super::live::SharedOp>> {
        self.pending_span_ids
            .as_ref()
            .map(|_| self.deferred.clone())
    }

    pub async fn shutdown(self) {
        let Self { tx, mut task, .. } = self;
        drop(tx);
        // Join the sink owner so completed shutdown also releases its handles.
        // A stalled backend cannot keep daemon shutdown waiting indefinitely.
        if tokio::time::timeout(std::time::Duration::from_secs(2), &mut task)
            .await
            .is_err()
        {
            task.abort();
            let _ = task.await;
        }
    }

    async fn request(&mut self, operation: Operation) -> anyhow::Result<u64> {
        let config = self
            .config
            .clone()
            .ok_or_else(|| anyhow::anyhow!("route is not configured"))?;
        let (reply, receive) = oneshot::channel();
        let delivery = Delivery::new(operation, Forward).map(|operation| Request {
            config,
            operation,
            policy_guard: self.policy_guard.clone(),
            reply,
        });
        // Retain ownership on a failed send; no upstream completion is implied.
        if let Err(undelivered) = OutputPort::send(&mut self.tx, delivery).await {
            let _ = undelivered.value();
            anyhow::bail!("routing actor is gone");
        }
        let response = receive
            .await
            .map_err(|_| anyhow::anyhow!("routing actor dropped its reply"))?;
        self.pending = response.pending;
        self.pending_span_ids = response.pending_span_ids;
        self.permalink = response.permalink;
        response.result
    }
}

#[async_trait::async_trait]
impl Sink for RoutingSink {
    fn configure(&mut self, config: &SessionConfig) {
        self.config = Some(config.clone());
    }
    async fn emit(&mut self, ops: &[SpanOp]) -> anyhow::Result<u64> {
        self.emit_shared(
            &ops.iter()
                .cloned()
                .map(super::live::SharedOp::new)
                .collect::<Vec<_>>(),
        )
        .await
    }
    async fn emit_shared(&mut self, ops: &[super::live::SharedOp]) -> anyhow::Result<u64> {
        let count = self.request(Operation::Emit(ops.to_vec())).await?;
        if self.pending_span_ids.is_some() {
            self.deferred.extend_from_slice(ops);
        }
        Ok(count)
    }
    async fn flush(&mut self) -> anyhow::Result<()> {
        self.request(Operation::Flush).await?;
        if let Some(ids) = &self.pending_span_ids {
            self.deferred.retain(|op| {
                let (SpanOp::Insert(row) | SpanOp::Merge(row)) = op.as_ref();
                ids.contains(&row.span_id)
            });
        } else if !self.pending {
            self.deferred.clear();
        }
        Ok(())
    }
    fn has_pending_delivery(&self) -> bool {
        self.pending
    }
    fn permalink(&self) -> Option<String> {
        self.permalink.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        translate::SpanRow,
        wire::{BackendAuth, SessionRoute},
    };
    use std::sync::atomic::{AtomicU64, Ordering};

    struct CountingSink(Arc<AtomicU64>);
    #[async_trait::async_trait]
    impl Sink for CountingSink {
        async fn emit(&mut self, ops: &[SpanOp]) -> anyhow::Result<u64> {
            self.0.fetch_add(ops.len() as u64, Ordering::Relaxed);
            Ok(ops.len() as u64)
        }
        async fn flush(&mut self) -> anyhow::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn stop_signal_wins_over_changed_global_policy() {
        let tmp = tempfile::tempdir().unwrap();
        let plugin = tmp.path().join("global.mjs");
        std::fs::write(&plugin, "export default span => span;").unwrap();
        let policy = crate::system_trace_config::Policy::Valid(vec![plugin.clone()]);
        let digests = super::super::consumer::global_plugin_digests(&policy);
        let (_sender, receiver) = tokio::sync::watch::channel(policy.clone());
        let emitted = Arc::new(AtomicU64::new(0));
        let mut sink = RoutingSink::spawn(
            Box::new(CountingSink(emitted.clone())),
            "debug".into(),
            "session".into(),
            tmp.path().into(),
            Arc::new(Mutex::new(None)),
        );
        let config = SessionRoute {
            span_plugins: vec![plugin.clone()],
            ..Default::default()
        }
        .with_auth(BackendAuth {
            token: "test".into(),
            api_url: None,
            app_url: None,
            org_name: None,
            org_id: None,
        });
        sink.configure(&config);
        sink.guard_policy(receiver, policy, digests);
        std::fs::write(
            &plugin,
            "export default () => { throw new StopTracingError(); }",
        )
        .unwrap();
        assert!(sink
            .emit(&[SpanOp::Insert(SpanRow::default())])
            .await
            .unwrap_err()
            .is::<crate::span_processor::StopTracing>());
        assert_eq!(emitted.load(Ordering::SeqCst), 0);
        sink.shutdown().await;
    }

    #[tokio::test]
    async fn changed_global_plugin_is_not_submitted_to_sink() {
        let tmp = tempfile::tempdir().unwrap();
        let plugin = tmp.path().join("global.mjs");
        std::fs::write(&plugin, "export default span => span;").unwrap();
        let policy = crate::system_trace_config::Policy::Valid(vec![plugin.clone()]);
        let digests = super::super::consumer::global_plugin_digests(&policy);
        let (_sender, receiver) = tokio::sync::watch::channel(policy.clone());
        let emitted = Arc::new(AtomicU64::new(0));
        let mut sink = RoutingSink::spawn(
            Box::new(CountingSink(emitted.clone())),
            "debug".into(),
            "session".into(),
            tmp.path().into(),
            Arc::new(Mutex::new(None)),
        );
        let config = SessionRoute {
            span_plugins: vec![plugin.clone()],
            ..Default::default()
        }
        .with_auth(BackendAuth {
            token: "test".into(),
            api_url: None,
            app_url: None,
            org_name: None,
            org_id: None,
        });
        sink.configure(&config);
        sink.guard_policy(receiver, policy, digests);
        std::fs::write(
            &plugin,
            "export default span => ({ ...span, name: 'new' });",
        )
        .unwrap();
        assert!(sink
            .emit(&[SpanOp::Insert(SpanRow::default())])
            .await
            .is_err());
        assert_eq!(emitted.load(Ordering::SeqCst), 0);
        sink.shutdown().await;
    }

    #[tokio::test]
    async fn stop_discards_prepared_batch_and_stays_latched_after_reconfiguration() {
        let tmp = tempfile::tempdir().unwrap();
        let plugin = tmp.path().join("stop.mjs");
        std::fs::write(&plugin, "export default span => { if (span.name === 'private') throw new StopTracingError(); return span; }").unwrap();
        let emitted = Arc::new(AtomicU64::new(0));
        let error = Arc::new(Mutex::new(None));
        let mut sink = RoutingSink::spawn(
            Box::new(CountingSink(emitted.clone())),
            "debug".into(),
            "session".into(),
            tmp.path().into(),
            error.clone(),
        );
        let mut config = SessionRoute {
            span_plugins: vec![plugin],
            ..Default::default()
        }
        .with_auth(BackendAuth {
            token: "test".into(),
            api_url: None,
            app_url: None,
            org_name: None,
            org_id: None,
        });
        sink.configure(&config);
        let op = |name: &str| {
            SpanOp::Insert(SpanRow {
                name: name.into(),
                ..Default::default()
            })
        };
        assert!(sink
            .emit(&[op("allowed"), op("private"), op("later")])
            .await
            .unwrap_err()
            .is::<crate::span_processor::StopTracing>());
        config.span_plugins.clear();
        sink.configure(&config);
        assert!(sink
            .emit(&[op("future")])
            .await
            .unwrap_err()
            .is::<crate::span_processor::StopTracing>());
        assert_eq!(emitted.load(Ordering::SeqCst), 0);
        assert!(error.lock().is_none());
        sink.shutdown().await;
    }

    #[tokio::test]
    async fn shutdown_releases_the_owned_sink_before_returning() {
        struct Owned(std::sync::Arc<std::sync::atomic::AtomicBool>);
        impl Drop for Owned {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        #[async_trait::async_trait]
        impl Sink for Owned {
            async fn emit(&mut self, _: &[SpanOp]) -> anyhow::Result<u64> {
                Ok(0)
            }
            async fn flush(&mut self) -> anyhow::Result<()> {
                Ok(())
            }
        }
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let tmp = tempfile::tempdir().unwrap();
        let sink = RoutingSink::spawn(
            Box::new(Owned(dropped.clone())),
            "debug".into(),
            "owned".into(),
            tmp.path().into(),
            Arc::new(Mutex::new(None)),
        );
        sink.shutdown().await;
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn partial_plugin_failure_preserves_count_and_reports_only_once() {
        let tmp = tempfile::tempdir().unwrap();
        let plugin = tmp.path().join("selective.mjs");
        std::fs::write(&plugin, "export default span => { if (span.name === 'reject') throw new Error('rejected'); return span; }").unwrap();
        let emitted = Arc::new(AtomicU64::new(0));
        let error = Arc::new(Mutex::new(None));
        let mut sink = RoutingSink::spawn(
            Box::new(CountingSink(emitted.clone())),
            "debug".into(),
            "partial".into(),
            tmp.path().into(),
            error.clone(),
        );
        sink.configure(
            &SessionRoute {
                span_plugins: vec![plugin],
                ..SessionRoute::default()
            }
            .with_auth(BackendAuth {
                token: "test".into(),
                api_url: None,
                app_url: None,
                org_name: None,
                org_id: None,
            }),
        );
        let op = |name: &str| {
            SpanOp::Insert(SpanRow {
                span_id: name.into(),
                name: name.into(),
                ..SpanRow::default()
            })
        };
        let failure = sink.emit(&[op("accept"), op("reject")]).await.unwrap_err();
        let first = failure.downcast_ref::<RouteFailure>().unwrap();
        assert_eq!(first.emitted, 1);
        assert!(first.report);
        assert_eq!(emitted.load(Ordering::Relaxed), 1);
        let failure = sink.emit(&[op("accept")]).await.unwrap_err();
        let cached = failure.downcast_ref::<RouteFailure>().unwrap();
        assert_eq!(cached.emitted, 0);
        assert!(
            !cached.report,
            "cached failures must not request another warning"
        );
        assert!(error.lock().as_ref().unwrap().contains("rejected"));
        assert_eq!(emitted.load(Ordering::Relaxed), 1);
    }
}
