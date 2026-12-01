//! Route processing consumes managed deliveries independently of their source.
use super::{
    delivery::InputPort,
    recovery::{Boundary, Failure, Recovery, RecoveryOutcome},
    routing::RoutingSink,
    Delivery, Stage,
};
use crate::{
    dispatch::Counters,
    sink::{Sink, SinkFactory},
    wire::{RecoveryInfo, SessionConfig, SessionRoute},
    AuthProvider, AuthResolveReason,
};
use parking_lot::Mutex;
use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::{atomic::Ordering, Arc},
};
use tokio::sync::{watch, Notify};

enum Work {
    Resubmit,
    ReplayDeferred,
    Flush,
    Complete,
}
type Held = Box<(Failure, Work)>;

pub(crate) struct Consumer {
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    config: watch::Sender<SessionConfig>,
    stop: Arc<Notify>,
    system_policy: watch::Receiver<crate::system_trace_config::Policy>,
    route_config: Arc<Mutex<SessionConfig>>,
}
pub(crate) struct ConsumerOptions {
    pub source: String,
    pub session_id: String,
    pub version: String,
    pub data_dir: PathBuf,
    pub system_policy: watch::Receiver<crate::system_trace_config::Policy>,
    pub route: SessionRoute,
    pub config: watch::Sender<SessionConfig>,
    pub counters: Arc<Counters>,
    pub error: Arc<Mutex<Option<String>>>,
    pub recovery: Arc<Mutex<Option<RecoveryInfo>>>,
    pub permalink: Arc<Mutex<Option<String>>>,
    pub factory: Arc<dyn SinkFactory>,
    pub auth_provider: Option<Arc<dyn AuthProvider>>,
}

impl ConsumerOptions {
    async fn sink(&self, config: &SessionConfig) -> anyhow::Result<RoutingSink> {
        let inner = self.factory.create(&self.session_id, &self.source)?;
        let mut sink = RoutingSink::spawn(
            inner,
            self.source.clone(),
            self.session_id.clone(),
            self.data_dir.clone(),
            self.error.clone(),
        );
        sink.configure(config);
        Ok(sink)
    }
    async fn hold(&self, pending: &mut VecDeque<Delivery<()>>, failure: &mut Failure) -> bool {
        let result = match pending.front_mut() {
            Some(delivery) => delivery.failed(failure).await,
            None => Ok(()), // Input errors are reported by the source itself.
        };
        *self.error.lock() = Some(failure.message());
        *self.recovery.lock() = Some(failure.info(false));
        if let Err(error) = result {
            tracing::warn!(%error,"delivery recovery evidence could not be reported; original failure retained");
            return false;
        }
        true
    }
    async fn credentials(&self, config: &mut SessionConfig) -> anyhow::Result<()> {
        let provider = self
            .auth_provider
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("daemon host has no auth provider"))?;
        let route = &self.route;
        let lease = crate::server::resolve_route_auth(
            provider.as_ref(),
            &route.auth,
            AuthResolveReason::Unauthorized,
            route.auth.org_name.as_deref(),
        )
        .await?;
        anyhow::ensure!(
            route.auth.profile_id.is_none() || route.auth.profile_id == lease.selection.profile_id,
            "credential refresh changed the pinned profile"
        );
        anyhow::ensure!(
            config.auth.org_id.is_none() || config.auth.org_id == lease.auth.org_id,
            "credential refresh changed the pinned organization"
        );
        anyhow::ensure!(
            config.auth.api_url.is_none() || config.auth.api_url == lease.auth.api_url,
            "credential refresh changed the pinned backend"
        );
        config.auth = lease.auth;
        Ok(())
    }

    fn storage(&self, error: &anyhow::Error, attempt: u32, work: Work) -> Held {
        let mut failure = Failure::storage(error, &self.version, attempt);
        failure.boundary = match work {
            Work::Complete => Boundary::Completion,
            Work::Flush => Boundary::Ledger,
            Work::Resubmit | Work::ReplayDeferred => failure.boundary,
        };
        Box::new((failure, work))
    }

    fn routing(&self, error: &anyhow::Error, config: &SessionConfig, attempt: u32) -> Held {
        if let Some(partial) = error.downcast_ref::<super::recovery::RouteFailure>() {
            self.counters
                .spans_emitted
                .fetch_add(partial.emitted, Ordering::Relaxed);
            if partial.report {
                tracing::warn!(session_id=%self.session_id, %error, "route processing failed");
            }
        }
        Box::new((
            Failure::routing(error, config, attempt, &self.version),
            Work::Resubmit,
        ))
    }

    // Keep the original acknowledgement obligations until checked delivery has
    // resolved every deferred row. Completion failures retry only acknowledgement.
    async fn finish(
        &self,
        pending: &mut VecDeque<Delivery<()>>,
        sink: &mut Option<RoutingSink>,
        config: &SessionConfig,
        attempt: u32,
        work: Work,
    ) -> Result<bool, Held> {
        match work {
            Work::ReplayDeferred => {
                if let Some(previous) = sink.take() {
                    previous.shutdown().await;
                }
                return Ok(false);
            }
            Work::Resubmit => {
                // Dropping unresolved obligations asks their source to replay.
                // Recreate the consumed SDK batch too.
                if let Some(previous) = sink.take() {
                    previous.shutdown().await;
                }
                pending.clear();
                return Ok(false);
            }
            Work::Flush => {
                let sink = sink.as_mut().ok_or_else(|| {
                    self.storage(
                        &anyhow::anyhow!("accepted delivery has no sink"),
                        attempt,
                        Work::Flush,
                    )
                })?;
                sink.flush()
                    .await
                    .map_err(|error| self.routing(&error, config, attempt))?;
                *self.permalink.lock() = sink.permalink();
                if sink.has_pending_delivery() {
                    return Ok(false);
                }
            }
            Work::Complete => {}
        }
        while let Some(delivery) = pending.pop_front() {
            if let Err(unfinished) = delivery.into_completed().await {
                pending.push_front(unfinished.delivery);
                return Err(self.storage(&unfinished.error, attempt, Work::Complete));
            }
        }
        Ok(true)
    }
}

pub(super) fn global_plugin_digests(
    policy: &crate::system_trace_config::Policy,
) -> Vec<Option<[u8; 32]>> {
    match policy {
        crate::system_trace_config::Policy::Valid(plugins) => plugins
            .iter()
            .map(|path| crate::span_processor::file_digest(path))
            .collect(),
        _ => Vec::new(),
    }
}

fn apply_policy(
    config: &watch::Sender<SessionConfig>,
    route_config: &Mutex<SessionConfig>,
    policy: &crate::system_trace_config::Policy,
) {
    if let crate::system_trace_config::Policy::Valid(plugins) = policy {
        let route = route_config.lock();
        let mut effective = route.clone();
        effective.span_plugins.splice(0..0, plugins.iter().cloned());
        config.send_if_modified(|current| {
            if serde_json::to_value(&*current).ok() == serde_json::to_value(&effective).ok() {
                false
            } else {
                *current = effective;
                true
            }
        });
    }
}

impl Consumer {
    pub fn spawn(
        mut input: Box<dyn InputPort<Item = Vec<super::live::SharedOp>>>,
        options: ConsumerOptions,
    ) -> Arc<Self> {
        let config = options.config.clone();
        let route_config = Arc::new(Mutex::new(config.borrow().clone()));
        let mut policy = options.system_policy.clone();
        apply_policy(&config, &route_config, &policy.borrow());
        let mut settings = config.subscribe();
        let stop = Arc::new(Notify::new());
        let handle = Arc::new(Self {
            task: Mutex::new(None),
            config: config.clone(),
            stop: stop.clone(),
            system_policy: options.system_policy.clone(),
            route_config: route_config.clone(),
        });
        let task = tokio::spawn(async move {
            let mut sink: Option<RoutingSink> = None;
            let mut pending = VecDeque::new();
            let mut held: Option<Held> = None;
            let mut attempts = 0;
            let mut recorded = None;
            let mut record_retry = 0;
            let mut previous_policy = None;
            let mut deferred_replay: Option<Vec<super::live::SharedOp>> = None;
            'consumer: loop {
                let current_policy = policy.borrow_and_update().clone();
                let current_digests = global_plugin_digests(&current_policy);
                let current_revision = (current_policy.clone(), current_digests.clone());
                if previous_policy
                    .as_ref()
                    .is_some_and(|previous| previous != &current_revision)
                    && !pending.is_empty()
                    && !held
                        .as_ref()
                        .is_some_and(|held| matches!(held.1, Work::Complete))
                {
                    let replaying = held
                        .as_ref()
                        .is_some_and(|held| matches!(held.1, Work::ReplayDeferred));
                    let deferred = if held.is_none() && deferred_replay.is_none() {
                        sink.as_ref().and_then(RoutingSink::deferred_ops)
                    } else {
                        None
                    };
                    if let Some(previous) = sink.take() {
                        previous.shutdown().await;
                    }
                    if let Some(ops) = deferred {
                        deferred_replay = Some(ops);
                    } else if deferred_replay.is_none() || (held.is_some() && !replaying) {
                        pending.clear();
                        deferred_replay = None;
                    }
                    held = None;
                    recorded = None;
                    attempts = 0;
                }
                previous_policy = Some(current_revision);
                if matches!(
                    current_policy,
                    crate::system_trace_config::Policy::Starting
                        | crate::system_trace_config::Policy::Invalid(_)
                ) && !held
                    .as_ref()
                    .is_some_and(|held| matches!(held.1, Work::Complete))
                {
                    input.pause();
                    if let crate::system_trace_config::Policy::Invalid(error) = &current_policy {
                        *options.error.lock() = Some(format!("system tracing settings: {error}"));
                    }
                    tokio::select! {
                        _ = stop.notified() => break,
                        result = policy.changed() => if result.is_err() { break; },
                    }
                    continue;
                }
                apply_policy(&config, &route_config, &current_policy);
                {
                    let mut error = options.error.lock();
                    if error
                        .as_ref()
                        .is_some_and(|message| message.starts_with("system tracing settings:"))
                    {
                        *error = held.as_ref().map(|held| held.0.message());
                    }
                }
                if held.is_none() {
                    if let Some(ops) = deferred_replay.as_ref() {
                        let current = settings.borrow_and_update().clone();
                        let result = tokio::select! {
                          _ = stop.notified() => break,
                          result = async {
                            if sink.is_none() {
                                sink = Some(options.sink(&current).await?);
                            }
                            let routing = sink
                                .as_mut()
                                .ok_or_else(|| anyhow::anyhow!("configured sink is missing"))?;
                            routing.configure(&current);
                            routing.guard_policy(
                                policy.clone(),
                                current_policy.clone(),
                                current_digests.clone(),
                            );
                            let count = routing.emit_shared(ops).await?;
                            options.counters.spans_emitted.fetch_add(count, Ordering::Relaxed);
                            routing.flush().await?;
                            Ok::<(), anyhow::Error>(())
                          } => result,
                        };
                        if let Err(error) = result {
                            if error.is::<crate::span_processor::StopTracing>() {
                                loop {
                                    let result = tokio::select! {
                                        _ = stop.notified() => break 'consumer,
                                        result = input.detach() => result,
                                    };
                                    match result {
                                        Ok(()) => break,
                                        Err(error) => {
                                            *options.error.lock() = Some(error.to_string())
                                        }
                                    }
                                    tokio::select! {
                                        _ = stop.notified() => break 'consumer,
                                        _ = tokio::time::sleep(std::time::Duration::from_millis(250)) => {}
                                    }
                                }
                                *options.error.lock() = None;
                                pending.clear();
                                break;
                            }
                            let mut failure = options.routing(&error, &current, attempts);
                            failure.1 = Work::ReplayDeferred;
                            held = Some(failure);
                            continue;
                        }
                        deferred_replay = None;
                        *options.error.lock() = None;
                        *options.recovery.lock() = None;
                        recorded = None;
                        attempts = 0;
                        let finished = tokio::select! {
                            _ = stop.notified() => break,
                            result = options.finish(&mut pending, &mut sink, &current, attempts, Work::Flush) => result,
                        };
                        match finished {
                            Ok(_) => {}
                            Err(failure) => held = Some(failure),
                        }
                        continue;
                    }
                }
                if let Some(waiting) = held.take() {
                    let (mut failure, work) = *waiting;
                    let mut reported = failure.clone();
                    if recorded.as_ref() != Some(&reported)
                        && super::recovery::now_ms() >= record_retry
                    {
                        if options.hold(&mut pending, &mut failure).await {
                            reported = failure.clone();
                            recorded = Some(reported.clone());
                        } else {
                            record_retry = super::recovery::now_ms().saturating_add(1_000);
                        }
                    }
                    tokio::select! {
                        _=stop.notified()=>break,
                        _=tokio::time::sleep(std::time::Duration::from_millis(250))=>{},
                        result=settings.changed()=>if result.is_err() { break; },
                        result=policy.changed()=>if result.is_err() { break; },
                    }
                    if *policy.borrow() != current_policy
                        || global_plugin_digests(&current_policy) != current_digests
                    {
                        held = Some(Box::new((failure, work)));
                        continue;
                    }
                    let mut current = settings.borrow_and_update().clone();
                    if recorded.as_ref() != Some(&reported)
                        || matches!(
                            (Recovery {
                                config: Some(&current),
                                version: &options.version
                            })
                            .process(&failure)
                            .await,
                            RecoveryOutcome::Waiting
                        )
                    {
                        held = Some(Box::new((failure, work)));
                        continue;
                    }
                    *options.recovery.lock() = Some(failure.info(true));
                    attempts = failure.attempt.saturating_add(1);
                    if matches!(failure.boundary, Boundary::Credentials) {
                        if let Err(error) = options.credentials(&mut current).await {
                            held = Some(Box::new((
                                Failure::credentials(error.to_string(), attempts),
                                work,
                            )));
                            continue;
                        }
                        if *policy.borrow() != current_policy {
                            held = Some(Box::new((failure, work)));
                            continue;
                        }
                        route_config.lock().auth = current.auth.clone();
                        apply_policy(&config, &route_config, &current_policy);
                        current = config.borrow().clone();
                    }
                    match options
                        .finish(&mut pending, &mut sink, &current, attempts, work)
                        .await
                    {
                        Ok(completed) => {
                            if completed {
                                *options.error.lock() = None;
                                *options.recovery.lock() = None;
                                recorded = None;
                            }
                        }
                        Err(failure) => held = Some(failure),
                    }
                    continue;
                }
                let attempt = async {
                    let received = tokio::select! {
                        result=input.receive()=>result,
                        result=settings.changed()=> {
                            return if result.is_err() { Ok(None) } else { Ok(Some(false)) };
                        },
                        result=policy.changed()=> {
                            return if result.is_err() { Ok(None) } else { Ok(Some(false)) };
                        },
                    };
                    let delivery = received.map_err(|error| match error.downcast::<Failure>() {
                        Ok(failure) => Box::new((failure, Work::Resubmit)),
                        Err(error) => options.storage(&error, attempts, Work::Resubmit),
                    })?;
                    let Some(delivery) = delivery else {
                        return Ok(None);
                    };
                    let current_policy = policy.borrow().clone();
                    if matches!(
                        current_policy,
                        crate::system_trace_config::Policy::Starting
                            | crate::system_trace_config::Policy::Invalid(_)
                    ) {
                        drop(delivery);
                        return Ok(Some(false));
                    }
                    apply_policy(&config, &route_config, &current_policy);
                    let current = settings.borrow_and_update().clone();
                    let creation = if sink.is_none() {
                        options
                            .sink(&current)
                            .await
                            .map(|created| sink = Some(created))
                            .map_err(|error| options.routing(&error, &current, attempts))
                    } else {
                        Ok(())
                    };
                    if *policy.borrow() != current_policy
                        || global_plugin_digests(&current_policy) != current_digests
                    {
                        drop(delivery);
                        return Ok(Some(false));
                    }
                    let ops = delivery.value().as_slice();
                    let mut stopped = false;
                    let result = async {
                        creation?;
                        let routing = sink.as_mut().ok_or_else(|| {
                            options.storage(
                                &anyhow::anyhow!("configured sink is missing"),
                                attempts,
                                Work::Resubmit,
                            )
                        })?;
                        routing.configure(&current);
                        routing.guard_policy(
                            policy.clone(),
                            current_policy.clone(),
                            current_digests.clone(),
                        );
                        match routing.emit_shared(ops).await {
                            Err(error) if error.is::<crate::span_processor::StopTracing>() => {
                                // Never resubmit after the signal, including when
                                // the terminal-state write temporarily fails.
                                while let Err(error) = input.detach().await {
                                    *options.error.lock() = Some(error.to_string());
                                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                                }
                                *options.error.lock() = None;
                                stopped = true;
                                Ok(0)
                            }
                            result => {
                                result.map_err(|error| options.routing(&error, &current, attempts))
                            }
                        }
                    }
                    .await;
                    if result.is_ok() {
                        options.counters.record(ops.iter().map(|op| op.as_ref()));
                    }
                    pending.push_back(delivery.map(|_| ()));
                    if stopped {
                        pending.clear();
                        return Ok(None);
                    }
                    let count = result?;
                    options
                        .counters
                        .spans_emitted
                        .fetch_add(count, Ordering::Relaxed);
                    options
                        .finish(&mut pending, &mut sink, &current, attempts, Work::Flush)
                        .await
                        .map(Some)
                };
                let result = tokio::select! {
                    _=stop.notified()=>break,
                    result=attempt=>result,
                };
                match result {
                    Ok(None) => break,
                    Ok(Some(false)) => {}
                    Ok(Some(true)) => {
                        *options.error.lock() = None;
                        *options.recovery.lock() = None;
                        attempts = 0;
                        recorded = None;
                    }
                    Err(failure) => held = Some(failure),
                }
            }
            if let Some(sink) = sink {
                sink.shutdown().await;
            }
        });
        *handle.task.lock() = Some(task);
        handle
    }
    pub fn configure(&self, config: SessionConfig) {
        *self.route_config.lock() = config;
        apply_policy(
            &self.config,
            &self.route_config,
            &self.system_policy.borrow(),
        );
    }
    pub async fn shutdown(&self) {
        self.stop.notify_one();
        let task = self.task.lock().take();
        if let Some(task) = task {
            let _ = task.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        translate::{SpanOp, SpanRow},
        wire::BackendAuth,
        {collections::SessionStorage, pipeline::cursor::Cursor},
    };
    use std::sync::atomic::{AtomicBool, AtomicU64};

    #[derive(Default)]
    struct Recording {
        submitted: AtomicU64,
        accepted: AtomicU64,
        reject: AtomicBool,
        unauthorized: AtomicBool,
        defer_until: AtomicU64,
    }
    struct Factory(Arc<Recording>);

    struct ReplayFactory {
        creations: AtomicU64,
        ready: Arc<Notify>,
        entered: Arc<Notify>,
        block: bool,
    }
    struct ReplaySink {
        initial: bool,
        ready: Arc<Notify>,
        entered: Arc<Notify>,
        block: bool,
    }
    impl SinkFactory for ReplayFactory {
        fn create(&self, _: &str, _: &str) -> anyhow::Result<Box<dyn Sink>> {
            Ok(Box::new(ReplaySink {
                initial: self.creations.fetch_add(1, Ordering::SeqCst) == 0,
                ready: self.ready.clone(),
                entered: self.entered.clone(),
                block: self.block,
            }))
        }
    }
    #[async_trait::async_trait]
    impl Sink for ReplaySink {
        async fn emit(&mut self, _ops: &[SpanOp]) -> anyhow::Result<u64> {
            Ok(u64::from(!self.initial))
        }
        async fn flush(&mut self) -> anyhow::Result<()> {
            if self.initial {
                self.ready.notify_one();
            } else {
                self.entered.notify_one();
                if self.block {
                    std::future::pending::<()>().await;
                }
            }
            Ok(())
        }
        fn has_pending_delivery(&self) -> bool {
            self.initial
        }
        fn pending_delivery_span_ids(&self) -> Option<Vec<String>> {
            Some(if self.initial {
                vec!["one".into()]
            } else {
                Vec::new()
            })
        }
    }
    struct CheckedSink {
        record: Arc<Recording>,
        pending: u64,
    }
    impl SinkFactory for Factory {
        fn create(&self, _: &str, _: &str) -> anyhow::Result<Box<dyn Sink>> {
            Ok(Box::new(CheckedSink {
                record: self.0.clone(),
                pending: 0,
            }))
        }
    }
    #[async_trait::async_trait]
    impl Sink for CheckedSink {
        async fn emit(&mut self, ops: &[SpanOp]) -> anyhow::Result<u64> {
            self.pending += ops.len() as u64;
            self.record
                .submitted
                .fetch_add(ops.len() as u64, Ordering::SeqCst);
            Ok(ops.len() as u64)
        }
        async fn flush(&mut self) -> anyhow::Result<()> {
            if self.pending < self.record.defer_until.load(Ordering::SeqCst) {
                return Ok(());
            }
            // The SDK consumes its pending batch even when delivery is rejected.
            let pending = std::mem::take(&mut self.pending);
            if self.record.reject.swap(false, Ordering::SeqCst) {
                return Err(braintrust_sdk_rust::BraintrustError::Api {
                    status: if self.record.unauthorized.load(Ordering::SeqCst) {
                        401
                    } else {
                        503
                    },
                    message: "unavailable".into(),
                }
                .into());
            }
            self.record.accepted.fetch_add(pending, Ordering::SeqCst);
            Ok(())
        }
        fn has_pending_delivery(&self) -> bool {
            self.pending > 0
        }
    }
    fn options(
        dir: &std::path::Path,
        route: &SessionRoute,
        record: Arc<Recording>,
    ) -> ConsumerOptions {
        ConsumerOptions {
            source: "debug".into(),
            session_id: "test".into(),
            version: "test".into(),
            data_dir: dir.into(),
            system_policy: crate::system_trace_config::fixed(Vec::new()),
            route: route.clone(),
            config: watch::channel(route.with_auth(BackendAuth {
                token: "never-persist-this".into(),
                api_url: None,
                app_url: None,
                org_id: None,
                org_name: None,
            }))
            .0,
            counters: Arc::new(Counters::default()),
            error: Arc::new(Mutex::new(None)),
            recovery: Arc::new(Mutex::new(None)),
            permalink: Arc::new(Mutex::new(None)),
            factory: Arc::new(Factory(record)),
            auth_provider: None,
        }
    }
    fn spawn(
        cursor: crate::pipeline::cursor::Cursor,
        options: ConsumerOptions,
    ) -> (
        Arc<Consumer>,
        crate::pipeline::cursor::Progress,
        Arc<Mutex<Option<String>>>,
    ) {
        let subscription = cursor.into_input(
            options.config.subscribe(),
            options.version.clone(),
            options.error.clone(),
            options.recovery.clone(),
        );
        let error = options.error.clone();
        (
            Consumer::spawn(subscription.input, options),
            subscription.progress,
            error,
        )
    }
    async fn wait_for(mut predicate: impl FnMut() -> bool) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !predicate() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn stored(journal: &SessionStorage) {
        journal
            .translated(
                10,
                vec![SpanOp::Insert(SpanRow {
                    span_id: "one".into(),
                    name: "one".into(),
                    root_span_id: "one".into(),
                    end_ms: Some(1),
                    ..Default::default()
                })],
            )
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn system_plugins_run_before_route_plugins_and_survive_reconfiguration() {
        let tmp = tempfile::tempdir().unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        let redactor = tmp.path().join("redact.mjs");
        let verify = tmp.path().join("verify.mjs");
        std::fs::write(
            &redactor,
            "export default span => ({...span, name: 'redacted'})",
        )
        .unwrap();
        std::fs::write(&verify, "export default span => { if (span.name !== 'redacted') throw new Error('not redacted'); return span; }").unwrap();
        let route = SessionRoute {
            span_plugins: vec![verify.clone()],
            ..Default::default()
        };
        let record = Arc::new(Recording::default());
        let mut opts = options(tmp.path(), &route, record.clone());
        opts.system_policy = crate::system_trace_config::fixed(vec![redactor.clone()]);
        stored(&journal).await;
        let (consumer, progress, _) = spawn(Cursor::open(&journal, &route).await.unwrap(), opts);
        wait_for(|| progress.completed() == 1).await;
        assert_eq!(record.submitted.load(Ordering::SeqCst), 1);
        let mut replacement = consumer.config.borrow().clone();
        replacement.span_plugins.clear();
        consumer.configure(replacement);
        assert_eq!(consumer.config.borrow().span_plugins, [redactor]);
        consumer.shutdown().await;
    }

    #[tokio::test]
    async fn system_policy_reloads_and_invalid_edits_hold_delivery_until_repaired() {
        let tmp = tempfile::tempdir().unwrap();
        let policy_path = tmp.path().join("trace.json");
        let plugin = tmp.path().join("redact.mjs");
        std::fs::write(
            &plugin,
            "export default span => ({...span, name: 'redacted'})",
        )
        .unwrap();
        std::fs::write(&policy_path, r#"{"span_plugins":[]}"#).unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        let route = SessionRoute::default();
        let record = Arc::new(Recording::default());
        let mut opts = options(tmp.path(), &route, record.clone());
        opts.system_policy = crate::system_trace_config::watch(policy_path.clone());
        let (consumer, progress, error) =
            spawn(Cursor::open(&journal, &route).await.unwrap(), opts);
        std::fs::write(&policy_path, r#"{"span_plugins":["redact.mjs"]}"#).unwrap();
        wait_for(|| consumer.config.borrow().span_plugins == [plugin.clone()]).await;
        std::fs::write(&policy_path, "{").unwrap();
        wait_for(|| {
            error
                .lock()
                .as_ref()
                .is_some_and(|e| e.contains("system tracing settings"))
        })
        .await;
        stored(&journal).await;
        tokio::time::sleep(std::time::Duration::from_millis(350)).await;
        assert_eq!(record.submitted.load(Ordering::SeqCst), 0);
        std::fs::write(&policy_path, r#"{"span_plugins":["redact.mjs"]}"#).unwrap();
        wait_for(|| error.lock().is_none()).await;
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            progress.through(1, &error),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(record.submitted.load(Ordering::SeqCst), 1);
        consumer.shutdown().await;
    }

    #[tokio::test]
    async fn invalid_global_config_pauses_live_feed_and_replays_after_repair() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("trace.json");
        std::fs::write(&path, "{").unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        let route = SessionRoute::default();
        let record = Arc::new(Recording::default());
        let mut opts = options(tmp.path(), &route, record.clone());
        opts.system_policy = crate::system_trace_config::watch(path.clone());
        let (consumer, progress, error) =
            spawn(Cursor::open(&journal, &route).await.unwrap(), opts);
        wait_for(|| {
            error
                .lock()
                .as_ref()
                .is_some_and(|e| e.contains("system tracing settings"))
        })
        .await;
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            for i in 0..40 {
                journal
                    .translated(
                        10 + i,
                        vec![SpanOp::Insert(SpanRow {
                            span_id: format!("{i}"),
                            root_span_id: "root".into(),
                            name: "event".into(),
                            ..Default::default()
                        })],
                    )
                    .await
                    .unwrap();
            }
        })
        .await
        .expect("invalid policy must not block translation");
        assert_eq!(record.submitted.load(Ordering::SeqCst), 0);
        std::fs::write(&path, "{}").unwrap();
        wait_for(|| error.lock().is_none()).await;
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            progress.through(40, &error),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(record.accepted.load(Ordering::SeqCst), 40);
        consumer.shutdown().await;
    }

    #[tokio::test]
    async fn repairing_global_config_restores_existing_plugin_failure() {
        let tmp = tempfile::tempdir().unwrap();
        let config_path = tmp.path().join("trace.json");
        let plugin = tmp.path().join("fail.mjs");
        std::fs::write(&config_path, r#"{"span_plugins":["fail.mjs"]}"#).unwrap();
        std::fs::write(
            &plugin,
            "export default () => { throw new Error('plugin failed'); }",
        )
        .unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        let route = SessionRoute::default();
        let record = Arc::new(Recording::default());
        stored(&journal).await;
        let mut opts = options(tmp.path(), &route, record);
        opts.system_policy = crate::system_trace_config::watch(config_path.clone());
        let (consumer, _, error) = spawn(Cursor::open(&journal, &route).await.unwrap(), opts);
        wait_for(|| {
            error
                .lock()
                .as_ref()
                .is_some_and(|e| e.contains("plugin failed"))
        })
        .await;
        std::fs::write(&config_path, "{").unwrap();
        wait_for(|| {
            error
                .lock()
                .as_ref()
                .is_some_and(|e| e.contains("system tracing settings"))
        })
        .await;
        std::fs::write(&config_path, r#"{"span_plugins":["fail.mjs"]}"#).unwrap();
        wait_for(|| {
            error
                .lock()
                .as_ref()
                .is_some_and(|e| e.contains("plugin failed"))
        })
        .await;
        consumer.shutdown().await;
    }

    #[tokio::test]
    async fn changing_global_plugins_replays_buffered_unacknowledged_spans() {
        let tmp = tempfile::tempdir().unwrap();
        let config_path = tmp.path().join("trace.json");
        let plugin = tmp.path().join("guard.mjs");
        std::fs::write(&config_path, "{}").unwrap();
        std::fs::write(&plugin, "export default span => { if (span.name === 'one') throw new Error('blocked old span'); return span; }").unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        let route = SessionRoute::default();
        let record = Arc::new(Recording::default());
        record.defer_until.store(2, Ordering::SeqCst);
        stored(&journal).await;
        let mut opts = options(tmp.path(), &route, record.clone());
        opts.system_policy = crate::system_trace_config::watch(config_path.clone());
        let (consumer, _progress, error) =
            spawn(Cursor::open(&journal, &route).await.unwrap(), opts);
        wait_for(|| record.submitted.load(Ordering::SeqCst) == 1).await;
        assert_eq!(record.accepted.load(Ordering::SeqCst), 0);
        std::fs::write(&config_path, r#"{"span_plugins":["guard.mjs"]}"#).unwrap();
        wait_for(|| {
            error
                .lock()
                .as_ref()
                .is_some_and(|error| error.contains("blocked old span"))
        })
        .await;
        assert_eq!(record.accepted.load(Ordering::SeqCst), 0);
        consumer.shutdown().await;
    }

    #[tokio::test]
    async fn editing_global_plugin_replays_buffered_spans_before_later_delivery() {
        let tmp = tempfile::tempdir().unwrap();
        let plugin = tmp.path().join("guard.mjs");
        std::fs::write(&plugin, "export default span => span").unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        let route = SessionRoute::default();
        let record = Arc::new(Recording::default());
        record.defer_until.store(2, Ordering::SeqCst);
        stored(&journal).await;
        let mut opts = options(tmp.path(), &route, record.clone());
        opts.system_policy = crate::system_trace_config::fixed(vec![plugin.clone()]);
        let (consumer, progress, error) =
            spawn(Cursor::open(&journal, &route).await.unwrap(), opts);
        wait_for(|| record.submitted.load(Ordering::SeqCst) == 1).await;
        std::fs::write(&plugin, "export default span => { if (span.name === 'one') throw new Error('blocked old span'); return span; }").unwrap();
        journal
            .translated(
                20,
                vec![SpanOp::Insert(SpanRow {
                    span_id: "two".into(),
                    root_span_id: "one".into(),
                    name: "two".into(),
                    ..Default::default()
                })],
            )
            .await
            .unwrap();
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            progress.through(2, &error),
        )
        .await;
        wait_for(|| {
            error
                .lock()
                .as_ref()
                .is_some_and(|error| error.contains("blocked old span"))
        })
        .await;
        assert_eq!(record.accepted.load(Ordering::SeqCst), 0);
        consumer.shutdown().await;
    }

    #[tokio::test]
    async fn transient_rejection_resubmits_consumed_batch_before_completing() {
        let tmp = tempfile::tempdir().unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        stored(&journal).await;
        let route = SessionRoute::default();
        let record = Arc::new(Recording::default());
        record.reject.store(true, Ordering::SeqCst);
        let cursor = Cursor::open(&journal, &route).await.unwrap();
        let opts = options(tmp.path(), &route, record.clone());
        let subscription = cursor.into_input(
            opts.config.subscribe(),
            opts.version.clone(),
            opts.error.clone(),
            opts.recovery.clone(),
        );
        let progress = subscription.progress;
        let mut input = subscription.input;
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let forward = tokio::spawn(async move {
            while let Ok(Some(delivery)) = input.receive().await {
                if tx.send(delivery).await.is_err() {
                    break;
                }
            }
        });
        let error = opts.error.clone();
        let consumer = Consumer::spawn(Box::new(rx), opts);
        wait_for(|| record.accepted.load(Ordering::SeqCst) == 1).await;
        wait_for(|| progress.completed() == 1).await;
        assert_eq!(record.submitted.load(Ordering::SeqCst), 2);
        assert!(error.lock().is_none());
        assert!(journal
            .head(&serde_json::to_string(&route).unwrap())
            .await
            .unwrap()
            .and_then(|head| head.failure)
            .is_none());
        consumer.shutdown().await;
        forward.abort();
        let _ = forward.await;
        drop(journal);
    }

    #[tokio::test]
    async fn transient_plugin_timeout_replays_the_held_operation_without_an_edit() {
        let tmp = tempfile::tempdir().unwrap();
        let plugin = tmp.path().join("redact.mjs");
        std::fs::write(&plugin, "let calls=0; export default span => {if(calls++===0) {while(true){}} return {...span,name:'redacted'};}").unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        stored(&journal).await;
        let route = SessionRoute {
            span_plugins: vec![plugin],
            ..Default::default()
        };
        let record = Arc::new(Recording::default());
        let opts = options(tmp.path(), &route, record.clone());
        let recovery = opts.recovery.clone();
        let (consumer, progress, error) =
            spawn(Cursor::open(&journal, &route).await.unwrap(), opts);
        wait_for(|| recovery.lock().is_some()).await;
        assert_eq!(progress.completed(), 0);
        assert_eq!(record.accepted.load(Ordering::SeqCst), 0);
        assert_eq!(recovery.lock().as_ref().unwrap().stage, "plugin");
        wait_for(|| progress.completed() == 1).await;
        assert_eq!(record.accepted.load(Ordering::SeqCst), 1);
        assert!(error.lock().is_none());
        assert!(recovery.lock().is_none());
        assert!(journal
            .head(&serde_json::to_string(&route).unwrap())
            .await
            .unwrap()
            .and_then(|head| head.failure)
            .is_none());
        consumer.shutdown().await;
        drop(journal);
    }
    struct Acknowledged(Arc<AtomicU64>);
    #[async_trait::async_trait]
    impl crate::pipeline::Completion for Acknowledged {
        async fn complete(&mut self) -> anyhow::Result<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn plain_channel_uses_the_same_consumer_and_completion_contract() {
        let tmp = tempfile::tempdir().unwrap();
        let record = Arc::new(Recording::default());
        let acknowledged = Arc::new(AtomicU64::new(0));
        let opts = options(tmp.path(), &SessionRoute::default(), record.clone());
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let consumer = Consumer::spawn(Box::new(rx), opts);
        tx.send(Delivery::new(
            vec![SpanOp::Insert(SpanRow {
                span_id: "one".into(),
                name: "one".into(),
                root_span_id: "one".into(),
                end_ms: Some(1),
                ..Default::default()
            })
            .into()],
            Acknowledged(acknowledged.clone()),
        ))
        .await
        .unwrap_or_else(|_| panic!("consumer stopped"));
        wait_for(|| acknowledged.load(Ordering::SeqCst) == 1).await;
        assert_eq!(record.accepted.load(Ordering::SeqCst), 1);
        consumer.shutdown().await;
    }

    #[tokio::test]
    async fn deferred_delivery_can_read_ahead_and_acknowledge_original_receipts() {
        let tmp = tempfile::tempdir().unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        let ops: Vec<_> = (0..129)
            .map(|index| {
                SpanOp::Insert(SpanRow {
                    span_id: index.to_string(),
                    name: index.to_string(),
                    root_span_id: index.to_string(),
                    end_ms: Some(1),
                    ..Default::default()
                })
            })
            .collect();
        journal.translated(1, ops.clone()).await.unwrap();
        let route = SessionRoute::default();
        let record = Arc::new(Recording::default());
        record.defer_until.store(129, Ordering::SeqCst);
        let (consumer, progress, _error) = spawn(
            Cursor::open(&journal, &route).await.unwrap(),
            options(tmp.path(), &route, record.clone()),
        );
        wait_for(|| progress.completed() == 129).await;
        assert_eq!(record.submitted.load(Ordering::SeqCst), 129);
        assert_eq!(record.accepted.load(Ordering::SeqCst), 129);
        assert_eq!(progress.pending(), 0);
        consumer.shutdown().await;
    }

    async fn setup_deferred_replay(
        block: bool,
    ) -> (tempfile::TempDir, Arc<Consumer>, Arc<Notify>, Arc<Counters>) {
        let tmp = tempfile::tempdir().unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        stored(&journal).await;
        let route = SessionRoute::default();
        let mut opts = options(tmp.path(), &route, Arc::new(Recording::default()));
        let (policy, receiver) =
            watch::channel(crate::system_trace_config::Policy::Valid(Vec::new()));
        opts.system_policy = receiver;
        let ready = Arc::new(Notify::new());
        let entered = Arc::new(Notify::new());
        let counters = opts.counters.clone();
        opts.factory = Arc::new(ReplayFactory {
            creations: AtomicU64::new(0),
            ready: ready.clone(),
            entered: entered.clone(),
            block,
        });
        let (consumer, _, _) = spawn(Cursor::open(&journal, &route).await.unwrap(), opts);
        tokio::time::timeout(std::time::Duration::from_secs(5), ready.notified())
            .await
            .unwrap();
        let plugin = tmp.path().join("plugin.mjs");
        std::fs::write(&plugin, "export default span => span").unwrap();
        policy.send_replace(crate::system_trace_config::Policy::Valid(vec![plugin]));
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        (tmp, consumer, entered, counters)
    }

    #[tokio::test]
    async fn shutdown_interrupts_a_stalled_deferred_replay() {
        let (_tmp, consumer, _entered, _) = setup_deferred_replay(true).await;
        tokio::time::timeout(std::time::Duration::from_secs(4), consumer.shutdown())
            .await
            .expect("shutdown must not wait for the backend");
    }

    #[tokio::test]
    async fn counts_rows_emitted_during_deferred_replay() {
        let (_tmp, consumer, _entered, counters) = setup_deferred_replay(false).await;
        wait_for(|| counters.spans_emitted.load(Ordering::SeqCst) == 1).await;
        consumer.shutdown().await;
    }

    #[tokio::test]
    async fn head_write_recovery_retries_only_completion() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("spans.sqlite");
        let journal = SessionStorage::at(&path).await.unwrap();
        stored(&journal).await;
        let route = SessionRoute::default();
        let cursor = Cursor::open(&journal, &route).await.unwrap();
        let db = crate::collections::inspect::Inspector::open(&path).unwrap();
        db.inject(crate::collections::inspect::Fault::AdvanceHead)
            .unwrap();
        let record = Arc::new(Recording::default());
        let (consumer, progress, error) =
            spawn(cursor, options(tmp.path(), &route, record.clone()));
        wait_for(|| error.lock().is_some()).await;
        assert_eq!(progress.completed(), 0);
        assert_eq!(record.accepted.load(Ordering::SeqCst), 1);
        db.clear(crate::collections::inspect::Fault::AdvanceHead)
            .unwrap();
        wait_for(|| progress.completed() == 1).await;
        assert_eq!(record.submitted.load(Ordering::SeqCst), 1);
        assert_eq!(record.accepted.load(Ordering::SeqCst), 1);
        consumer.shutdown().await;
    }
    #[tokio::test]
    async fn policy_change_does_not_reprocess_accepted_rows_behind_deferred_root() {
        use serde_json::json;
        use wiremock::{
            matchers::{method, path},
            Mock, MockServer, ResponseTemplate,
        };
        let backend = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/version"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount(&backend)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/project/register"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"project":{"id":"proj-1"}})),
            )
            .mount(&backend)
            .await;
        Mock::given(method("POST"))
            .and(path("/logs3"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .mount(&backend)
            .await;
        let tmp = tempfile::tempdir().unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        let route = SessionRoute::default();
        let root = SpanOp::Insert(SpanRow {
            span_id: "root-a".into(),
            root_span_id: "root-a".into(),
            name: "root-a".into(),
            metadata: Some(json!({"_bt_defer_root":true})),
            ..Default::default()
        });
        let accepted = SpanOp::Insert(SpanRow {
            span_id: "accepted-b".into(),
            root_span_id: "accepted-b".into(),
            name: "accepted-b".into(),
            ..Default::default()
        });
        journal.translated(1, vec![root, accepted]).await.unwrap();
        let mut opts = options(tmp.path(), &route, Arc::new(Recording::default()));
        let (policy, receiver) =
            watch::channel(crate::system_trace_config::Policy::Valid(Vec::new()));
        opts.system_policy = receiver;
        opts.factory = Arc::new(crate::BraintrustSinkFactory::new(
            crate::BraintrustSinkConfig {
                api_url: Some(backend.uri()),
                app_url: Some(backend.uri()),
            },
        ));
        let mut config = opts.config.borrow().clone();
        config.auth.api_url = Some(backend.uri());
        config.auth.app_url = Some(backend.uri());
        opts.config.send_replace(config);
        let (consumer, progress, error) =
            spawn(Cursor::open(&journal, &route).await.unwrap(), opts);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if backend.received_requests().await.unwrap().iter().any(|r| {
                    r.url.path() == "/logs3"
                        && String::from_utf8_lossy(&r.body).contains("accepted-b")
                }) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(progress.completed(), 0);
        let plugin = tmp.path().join("new.mjs");
        std::fs::write(
            &plugin,
            "export default span => { throw new Error('temporary policy failure'); }",
        )
        .unwrap();
        policy.send_replace(crate::system_trace_config::Policy::Valid(vec![plugin]));
        wait_for(|| {
            error
                .lock()
                .as_ref()
                .is_some_and(|message| message.contains("temporary policy failure"))
        })
        .await;
        std::fs::write(tmp.path().join("new.mjs"), "export default span => { if (span.name === 'accepted-b') throw new Error('accepted row replayed'); return span.name === 'root-a' ? {...span, name: 'redacted-root'} : span; }").unwrap();
        wait_for(|| error.lock().is_none()).await;
        journal
            .translated(
                2,
                vec![SpanOp::Insert(SpanRow {
                    span_id: "child-a".into(),
                    root_span_id: "root-a".into(),
                    parent_span_ids: vec!["root-a".into()],
                    name: "child-a".into(),
                    ..Default::default()
                })],
            )
            .await
            .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            progress.through(3, &error),
        )
        .await
        .unwrap()
        .unwrap();
        let rows: Vec<serde_json::Value> = backend
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path() == "/logs3")
            .flat_map(|r| {
                serde_json::from_slice::<serde_json::Value>(&r.body).unwrap()["rows"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
            })
            .collect();
        assert_eq!(
            rows.iter()
                .filter(|row| row["span_id"] == "accepted-b")
                .count(),
            1
        );
        assert!(rows.iter().any(|row| row["span_id"] == "child-a"));
        assert!(rows
            .iter()
            .any(|row| row["span_id"] == "root-a"
                && row["span_attributes"]["name"] == "redacted-root"));
        consumer.shutdown().await;
    }

    #[tokio::test]
    async fn policy_change_preserves_accepted_completion_receipts() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("spans.sqlite");
        let journal = SessionStorage::at(&path).await.unwrap();
        stored(&journal).await;
        let route = SessionRoute::default();
        let db = crate::collections::inspect::Inspector::open(&path).unwrap();
        db.inject(crate::collections::inspect::Fault::AdvanceHead)
            .unwrap();
        let plugin = tmp.path().join("reject.mjs");
        std::fs::write(
            &plugin,
            "export default () => { throw new Error('new policy'); }",
        )
        .unwrap();
        let record = Arc::new(Recording::default());
        let mut opts = options(tmp.path(), &route, record.clone());
        let (policy, receiver) =
            watch::channel(crate::system_trace_config::Policy::Valid(Vec::new()));
        opts.system_policy = receiver;
        let (consumer, progress, error) =
            spawn(Cursor::open(&journal, &route).await.unwrap(), opts);
        wait_for(|| error.lock().is_some()).await;
        assert_eq!(record.accepted.load(Ordering::SeqCst), 1);
        policy.send_replace(crate::system_trace_config::Policy::Valid(vec![plugin]));
        db.clear(crate::collections::inspect::Fault::AdvanceHead)
            .unwrap();
        wait_for(|| progress.completed() == 1).await;
        assert_eq!(record.submitted.load(Ordering::SeqCst), 1);
        assert_eq!(record.accepted.load(Ordering::SeqCst), 1);
        consumer.shutdown().await;
    }

    #[tokio::test]
    async fn plugin_hold_survives_restart_and_file_edit_recovers_without_native_input() {
        let tmp = tempfile::tempdir().unwrap();
        let plugin = tmp.path().join("plugin.mjs");
        std::fs::write(&plugin, "export default () => {throw new Error('bad')}").unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        stored(&journal).await;
        let route = SessionRoute {
            span_plugins: vec![plugin.clone()],
            ..Default::default()
        };
        let key = serde_json::to_string(&route).unwrap();
        let record = Arc::new(Recording::default());
        let (consumer, _progress, error) = spawn(
            Cursor::open(&journal, &route).await.unwrap(),
            options(tmp.path(), &route, record.clone()),
        );
        wait_for(|| error.lock().is_some()).await;
        consumer.shutdown().await;
        let evidence = journal
            .head(&key)
            .await
            .unwrap()
            .and_then(|head| head.failure)
            .unwrap();
        assert!(!evidence.contains("never-persist-this"));
        // Restart with an ordinary channel between the durable source and the
        // same consumer. Historical failure gating belongs to the source.
        let opts = options(tmp.path(), &route, record.clone());
        let subscription = Cursor::open(&journal, &route).await.unwrap().into_input(
            opts.config.subscribe(),
            opts.version.clone(),
            opts.error.clone(),
            opts.recovery.clone(),
        );
        let progress = subscription.progress;
        let mut input = subscription.input;
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let forward = tokio::spawn(async move {
            while let Ok(Some(delivery)) = input.receive().await {
                if tx.send(delivery).await.is_err() {
                    break;
                }
            }
        });
        let consumer = Consumer::spawn(Box::new(rx), opts);
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        assert_eq!(record.submitted.load(Ordering::SeqCst), 0);
        std::fs::write(&plugin, "export default span => span").unwrap();
        wait_for(|| progress.completed() == 1).await;
        assert_eq!(record.accepted.load(Ordering::SeqCst), 1);
        assert!(journal
            .head(&key)
            .await
            .unwrap()
            .and_then(|head| head.failure)
            .is_none());
        consumer.shutdown().await;
        forward.abort();
        let _ = forward.await;
        drop(journal);
    }
    #[tokio::test]
    async fn system_plugin_failure_survives_restart_and_recovers_after_edit() {
        let tmp = tempfile::tempdir().unwrap();
        let plugin = tmp.path().join("plugin.mjs");
        std::fs::write(&plugin, "export default () => {throw new Error('bad')}").unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        stored(&journal).await;
        let route = SessionRoute::default();
        let key = serde_json::to_string(&route).unwrap();
        let record = Arc::new(Recording::default());
        let mut initial = options(tmp.path(), &route, record.clone());
        initial.system_policy = crate::system_trace_config::fixed(vec![plugin.clone()]);
        let (consumer, _progress, error) =
            spawn(Cursor::open(&journal, &route).await.unwrap(), initial);
        wait_for(|| error.lock().is_some()).await;
        consumer.shutdown().await;
        let evidence = journal
            .head(&key)
            .await
            .unwrap()
            .and_then(|head| head.failure)
            .unwrap();
        assert!(!evidence.contains("never-persist-this"));
        // Restart with an ordinary channel between the durable source and the
        // same consumer. Historical failure gating belongs to the source.
        let mut opts = options(tmp.path(), &route, record.clone());
        opts.system_policy = crate::system_trace_config::fixed(vec![plugin.clone()]);
        let subscription = Cursor::open(&journal, &route).await.unwrap().into_input(
            opts.config.subscribe(),
            opts.version.clone(),
            opts.error.clone(),
            opts.recovery.clone(),
        );
        let progress = subscription.progress;
        let mut input = subscription.input;
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let forward = tokio::spawn(async move {
            while let Ok(Some(delivery)) = input.receive().await {
                if tx.send(delivery).await.is_err() {
                    break;
                }
            }
        });
        let consumer = Consumer::spawn(Box::new(rx), opts);
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        assert_eq!(record.submitted.load(Ordering::SeqCst), 0);
        std::fs::write(&plugin, "export default span => span").unwrap();
        wait_for(|| progress.completed() == 1).await;
        assert_eq!(record.accepted.load(Ordering::SeqCst), 1);
        assert!(journal
            .head(&key)
            .await
            .unwrap()
            .and_then(|head| head.failure)
            .is_none());
        consumer.shutdown().await;
        forward.abort();
        let _ = forward.await;
        drop(journal);
    }
    struct RefreshAuth(Arc<AtomicU64>);
    #[async_trait::async_trait]
    impl AuthProvider for RefreshAuth {
        async fn resolve(
            &self,
            selection: &crate::wire::AuthSelection,
            reason: AuthResolveReason,
        ) -> anyhow::Result<crate::AuthLease> {
            assert_eq!(reason, AuthResolveReason::Unauthorized);
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(crate::AuthLease {
                selection: selection.clone(),
                auth: BackendAuth {
                    token: "fresh".into(),
                    api_url: None,
                    app_url: None,
                    org_id: None,
                    org_name: None,
                },
                expires_at_ms: None,
            })
        }
    }
    #[tokio::test]
    async fn stop_signal_detaches_only_its_route_without_reporting_failure() {
        let tmp = tempfile::tempdir().unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        let plugin = tmp.path().join("stop.mjs");
        std::fs::write(
            &plugin,
            "export default () => { throw new StopTracingError('private'); }",
        )
        .unwrap();
        let stopped_route = SessionRoute {
            span_plugins: vec![plugin],
            ..Default::default()
        };
        let healthy_route = SessionRoute::default();
        let stopped_record = Arc::new(Recording::default());
        let healthy_record = Arc::new(Recording::default());
        stored(&journal).await;
        let stopped_cursor = Cursor::open(&journal, &stopped_route).await.unwrap();
        let healthy_cursor = Cursor::open(&journal, &healthy_route).await.unwrap();
        let (stopped, stopped_progress, error) = spawn(
            stopped_cursor,
            options(tmp.path(), &stopped_route, stopped_record.clone()),
        );
        let (healthy, healthy_progress, _) = spawn(
            healthy_cursor,
            options(tmp.path(), &healthy_route, healthy_record.clone()),
        );
        wait_for(|| {
            stopped_progress.completed() == crate::collections::DETACHED
                && healthy_progress.completed() == 1
        })
        .await;
        assert!(error.lock().is_none());
        assert_eq!(stopped_record.submitted.load(Ordering::SeqCst), 0);
        assert_eq!(healthy_record.submitted.load(Ordering::SeqCst), 1);
        assert!(journal
            .head(&serde_json::to_string(&stopped_route).unwrap())
            .await
            .unwrap()
            .and_then(|head| head.failure)
            .is_none());
        stopped.shutdown().await;
        healthy.shutdown().await;
    }

    #[tokio::test]
    async fn unauthorized_delivery_refreshes_credentials_at_the_same_head() {
        let tmp = tempfile::tempdir().unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        stored(&journal).await;
        let route = SessionRoute::default();
        let record = Arc::new(Recording::default());
        record.reject.store(true, Ordering::SeqCst);
        record.unauthorized.store(true, Ordering::SeqCst);
        let refreshed = Arc::new(AtomicU64::new(0));
        let mut opts = options(tmp.path(), &route, record.clone());
        opts.auth_provider = Some(Arc::new(RefreshAuth(refreshed.clone())));
        let (consumer, progress, _error) =
            spawn(Cursor::open(&journal, &route).await.unwrap(), opts);
        wait_for(|| progress.completed() == 1).await;
        assert_eq!(refreshed.load(Ordering::SeqCst), 1);
        assert_eq!(consumer.config.borrow().auth.token, "fresh");
        assert_eq!(record.submitted.load(Ordering::SeqCst), 2);
        consumer.shutdown().await;
    }
    #[tokio::test]
    async fn real_sdk_rejection_holds_until_relevant_configuration_changes() {
        use wiremock::{
            matchers::{method, path},
            Mock, MockServer, ResponseTemplate,
        };
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/version"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .mount(&server)
            .await;
        let rejection = Mock::given(method("POST"))
            .and(path("/logs3"))
            .respond_with(ResponseTemplate::new(400).set_body_string("invalid row"))
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        let tmp = tempfile::tempdir().unwrap();
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        stored(&journal).await;
        let route = SessionRoute {
            destination: Some(crate::wire::TraceDestination::ProjectLogs {
                project_id: Some("project".into()),
                project_name: None,
            }),
            ..Default::default()
        };
        let mut opts = options(tmp.path(), &route, Arc::new(Recording::default()));
        opts.config.send_modify(|config| {
            config.auth.api_url = Some(server.uri());
            config.auth.app_url = Some(server.uri());
        });
        opts.factory = Arc::new(crate::BraintrustSinkFactory::new(
            crate::BraintrustSinkConfig::default(),
        ));
        let mut config = opts.config.borrow().clone();
        let (consumer, progress, error) =
            spawn(Cursor::open(&journal, &route).await.unwrap(), opts);
        wait_for(|| error.lock().is_some()).await;
        assert_eq!(progress.completed(), 0);
        drop(rejection);
        Mock::given(method("POST"))
            .and(path("/logs3"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .expect(1)
            .mount(&server)
            .await;
        // A new credential cannot cure a permanently rejected span body.
        config.auth.token = "replacement-token".into();
        consumer.configure(config.clone());
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(progress.completed(), 0);
        config.tags.insert("corrected".into());
        consumer.configure(config);
        wait_for(|| progress.completed() == 1).await;
        assert!(error.lock().is_none());
        consumer.shutdown().await;
    }

    #[tokio::test]
    async fn editing_a_predecessor_releases_a_later_plugins_hold() {
        let tmp = tempfile::tempdir().unwrap();
        let first = tmp.path().join("first.mjs");
        let last = tmp.path().join("last.mjs");
        std::fs::write(&first, "export default span => ({...span,name:'bad'})").unwrap();
        std::fs::write(&last,"export default span => {if(span.name==='bad') throw new Error('bad input'); return span}").unwrap();
        let last_digest = crate::span_processor::file_digest(&last);
        let journal = SessionStorage::at(&tmp.path().join("spans.sqlite"))
            .await
            .unwrap();
        stored(&journal).await;
        let route = SessionRoute {
            span_plugins: vec![first.clone(), last.clone()],
            ..Default::default()
        };
        let record = Arc::new(Recording::default());
        let (consumer, progress, error) = spawn(
            Cursor::open(&journal, &route).await.unwrap(),
            options(tmp.path(), &route, record.clone()),
        );
        wait_for(|| error.lock().is_some()).await;
        let failure: Failure = serde_json::from_str(
            &journal
                .head(&serde_json::to_string(&route).unwrap())
                .await
                .unwrap()
                .and_then(|head| head.failure)
                .unwrap(),
        )
        .unwrap();
        std::fs::write(
            tmp.path().join("unrelated.mjs"),
            "export default span => span",
        )
        .unwrap();
        let config = consumer.config.borrow().clone();
        assert!(matches!(
            (Recovery {
                config: Some(&config),
                version: "test"
            })
            .process(&failure)
            .await,
            RecoveryOutcome::Waiting
        ));
        std::fs::write(&first, "export default span => ({...span,name:'good'})").unwrap();
        wait_for(|| progress.completed() == 1).await;
        assert_eq!(crate::span_processor::file_digest(&last), last_digest);
        assert_eq!(record.accepted.load(Ordering::SeqCst), 1);
        consumer.shutdown().await;
    }
}
