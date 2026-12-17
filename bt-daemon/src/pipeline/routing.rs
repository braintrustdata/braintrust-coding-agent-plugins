//! Routing owns its sink behind a bounded typed port. Session dispatch is its facade.
use super::delivery::{Delivery, InputPort, OutputPort};
use super::plugins::{PluginOutcome, Plugins};
use super::prepare::Prepare;
use super::recovery::{RetryCondition, RouteFailure};
use super::submission::{
    Input as SubmissionInput, Operation, Outcome as SubmissionOutcome, State, Submission,
};
use super::{Completion, Stage};
use crate::{
    sink::Sink,
    system_trace_config::{Policy, PolicyRevision},
    translate::SpanOp,
    wire::SessionConfig,
};
use parking_lot::Mutex;
use std::{path::PathBuf, sync::Arc};
use tokio::sync::{mpsc, oneshot, watch};

enum RouteOperation {
    Emit(Vec<super::live::SharedOp>, PolicyRevision),
    Flush,
}

struct Request {
    config: SessionConfig,
    operation: RouteOperation,
    reply: oneshot::Sender<Response>,
}

struct Response {
    result: anyhow::Result<u64>,
    state: State,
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
    state: State,
    deferred: Vec<super::live::SharedOp>,
}

impl RoutingSink {
    pub fn spawn(
        sink: Box<dyn Sink>,
        source: String,
        session_id: String,
        data_dir: PathBuf,
        last_error: Arc<Mutex<Option<String>>>,
        policy: watch::Receiver<Policy>,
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
                    RouteOperation::Emit(ops, revision) => 'emit: {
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
                            // Plugins may redact or replace attachments. Resolve the
                            // complete list only for this submission attempt.
                            let outcome = match op.for_send().await {
                                Ok(ready) => plugins.process(ready.as_ref()).await,
                                Err(error) => PluginOutcome::Unavailable(error),
                            };
                            match outcome {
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
                        if !stopped && !revision.is_current(&policy) {
                            break 'emit (
                                Err(anyhow::Error::new(RouteFailure {
                                    cause: anyhow::anyhow!(
                                        "global tracing policy changed during processing"
                                    ),
                                    retry: RetryCondition::Transient,
                                    emitted: 0,
                                    report: false,
                                })),
                                submission.state(),
                            );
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
                    RouteOperation::Flush => {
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
                let _ = request.reply.send(Response { result, state });
            }
        });
        Self {
            tx,
            task,
            state: State::default(),
            deferred: Vec::new(),
        }
    }

    /// Return the original operations that have not reached the sink yet.
    /// Unknown sink state cannot safely distinguish accepted from deferred.
    pub fn deferred_ops(&self) -> Option<Vec<super::live::SharedOp>> {
        self.state
            .pending_span_ids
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

    async fn request(
        &mut self,
        config: &SessionConfig,
        operation: RouteOperation,
    ) -> anyhow::Result<u64> {
        let (reply, receive) = oneshot::channel();
        let delivery = Delivery::new(
            Request {
                config: config.clone(),
                operation,
                reply,
            },
            Forward,
        );
        // Retain ownership on a failed send; no upstream completion is implied.
        if let Err(undelivered) = OutputPort::send(&mut self.tx, delivery).await {
            let _ = undelivered.value();
            anyhow::bail!("routing actor is gone");
        }
        let response = receive
            .await
            .map_err(|_| anyhow::anyhow!("routing actor dropped its reply"))?;
        self.state = response.state;
        response.result
    }

    pub async fn emit(
        &mut self,
        config: &SessionConfig,
        revision: PolicyRevision,
        ops: &[super::live::SharedOp],
    ) -> anyhow::Result<u64> {
        let count = self
            .request(config, RouteOperation::Emit(ops.to_vec(), revision))
            .await?;
        if self.state.pending_span_ids.is_some() {
            self.deferred.extend_from_slice(ops);
        }
        Ok(count)
    }
    pub async fn flush(&mut self, config: &SessionConfig) -> anyhow::Result<()> {
        self.request(config, RouteOperation::Flush).await?;
        if let Some(ids) = &self.state.pending_span_ids {
            self.deferred.retain(|op| {
                let (SpanOp::Insert(row) | SpanOp::Merge(row)) = op.as_ref();
                ids.contains(&row.span_id)
            });
        } else if !self.state.pending {
            self.deferred.clear();
        }
        Ok(())
    }
    pub fn has_pending_delivery(&self) -> bool {
        self.state.pending
    }
    pub fn permalink(&self) -> Option<String> {
        self.state.permalink.clone()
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

    async fn emit_with_changed_policy(replacement: &str) -> anyhow::Error {
        let tmp = tempfile::tempdir().unwrap();
        let plugin = tmp.path().join("global.mjs");
        std::fs::write(&plugin, "export default span => span;").unwrap();
        let policy = crate::system_trace_config::Policy::Valid(vec![plugin.clone()]);
        let (_sender, receiver) = watch::channel(policy.clone());
        let revision = policy.revision();
        let emitted = Arc::new(AtomicU64::new(0));
        let mut sink = RoutingSink::spawn(
            Box::new(CountingSink(emitted.clone())),
            "debug".into(),
            "session".into(),
            tmp.path().into(),
            Arc::new(Mutex::new(None)),
            receiver,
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
        std::fs::write(&plugin, replacement).unwrap();
        let error = sink
            .emit(
                &config,
                revision,
                &[super::super::live::SharedOp::new(SpanOp::Insert(
                    SpanRow::default(),
                ))],
            )
            .await
            .unwrap_err();
        assert_eq!(emitted.load(Ordering::SeqCst), 0);
        sink.shutdown().await;
        error
    }

    #[tokio::test]
    async fn stop_signal_wins_over_changed_global_policy() {
        let error =
            emit_with_changed_policy("export default () => { throw new StopTracingError(); }")
                .await;
        assert!(error.is::<crate::span_processor::StopTracing>());
    }

    #[tokio::test]
    async fn changed_global_plugin_is_not_submitted_to_sink() {
        let error =
            emit_with_changed_policy("export default span => ({ ...span, name: 'new' });").await;
        assert!(error.to_string().contains("global tracing policy changed"));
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
            crate::system_trace_config::fixed(Vec::new()),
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
        let revision = Policy::Valid(Vec::new()).revision();
        let op = |name: &str| {
            super::super::live::SharedOp::new(SpanOp::Insert(SpanRow {
                name: name.into(),
                ..Default::default()
            }))
        };
        assert!(sink
            .emit(
                &config,
                revision.clone(),
                &[op("allowed"), op("private"), op("later")]
            )
            .await
            .unwrap_err()
            .is::<crate::span_processor::StopTracing>());
        config.span_plugins.clear();
        assert!(sink
            .emit(&config, revision.clone(), &[op("future")])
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
            crate::system_trace_config::fixed(Vec::new()),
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
            crate::system_trace_config::fixed(Vec::new()),
        );
        let config = SessionRoute {
            span_plugins: vec![plugin],
            ..SessionRoute::default()
        }
        .with_auth(BackendAuth {
            token: "test".into(),
            api_url: None,
            app_url: None,
            org_name: None,
            org_id: None,
        });
        let revision = Policy::Valid(Vec::new()).revision();
        let op = |name: &str| {
            super::super::live::SharedOp::new(SpanOp::Insert(SpanRow {
                span_id: name.into(),
                name: name.into(),
                ..SpanRow::default()
            }))
        };
        let failure = sink
            .emit(&config, revision.clone(), &[op("accept"), op("reject")])
            .await
            .unwrap_err();
        let first = failure.downcast_ref::<RouteFailure>().unwrap();
        assert_eq!(first.emitted, 1);
        assert!(first.report);
        assert_eq!(emitted.load(Ordering::Relaxed), 1);
        let failure = sink
            .emit(&config, revision.clone(), &[op("accept")])
            .await
            .unwrap_err();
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
