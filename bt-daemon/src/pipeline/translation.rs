//! One ordered source consumer. Output publication is independent of route delivery.
use super::cursor::Cursor;
use super::input::{
    ControlKind, PipelineControl, SourceEvent, SourceInput, SourcePosition, SourceRecord,
};
use super::prepare::Prepare;
use super::roots::Roots;
use super::{
    recovery::{Boundary, Failure, Recovery, RecoveryOutcome},
    Stage,
};
use crate::{
    collections::{EventReader, EventRecord, Handoff, SessionStorage, StagedOp, Translated},
    translate::{AgentTranslator, OriginSnapshot, Registry, SessionCtx, SpanOp, WeakOrigins},
    wire::{SessionConfig, SessionRoute},
};
use futures::TryStreamExt;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::sync::{mpsc, oneshot, Notify};

#[derive(Clone)]
pub(crate) struct Observation {
    pub key: String,
    pub route: SessionRoute,
    pub config: SessionConfig,
}

enum Command {
    Observe(Box<Observation>),
    Advance(u64),
    Unobserve(String),
    Stop,
    Barrier(oneshot::Sender<Result<u64, String>>),
    Control(ControlKind, oneshot::Sender<Result<u64, String>>),
}

#[derive(Default)]
pub(crate) struct Progress {
    requested: AtomicU64,
    committed: AtomicU64,
}
impl Progress {
    pub fn pending(&self) -> u64 {
        u64::from(self.requested.load(Ordering::Relaxed) > self.committed.load(Ordering::Relaxed))
    }
}

#[derive(Default)]
struct RouteLifetimes {
    active: usize,
    draining: usize,
}

pub(crate) struct Translation {
    tx: mpsc::Sender<Command>,
    task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    storage: SessionStorage,
    pub error: Arc<Mutex<Option<String>>>,
    pub recovery: Arc<Mutex<Option<crate::wire::RecoveryInfo>>>,
    routes: Mutex<RouteLifetimes>,
    pub progress: Arc<Progress>,
}

#[derive(Clone)]
pub(crate) struct TranslationOptions {
    pub source: String,
    pub session_id: String,
    pub namespace: String,
    pub version: String,
    pub data_dir: PathBuf,
    pub storage: SessionStorage,
    pub input: SourceInput,
    pub registry: Arc<Registry>,
    pub correlation: Arc<crate::correlation::CorrelationRegistry>,
    pub correlation_changed: Arc<Notify>,
}

impl Translation {
    pub async fn spawn(options: TranslationOptions) -> anyhow::Result<Arc<Self>> {
        let actor = Producer::open(options).await?;
        let storage = actor.options.storage.clone();
        let progress = actor.progress.clone();
        let error = actor.error.clone();
        let recovery = actor.recovery.clone();
        let (tx, rx) = mpsc::channel(64);
        let task = tokio::spawn(actor.run(rx));
        Ok(Arc::new(Self {
            tx,
            task: tokio::sync::Mutex::new(Some(task)),
            storage,
            error,
            recovery,
            routes: Mutex::new(RouteLifetimes::default()),
            progress,
        }))
    }
    pub async fn shutdown(&self) {
        let _ = self.tx.send(Command::Stop).await;
        let mut task = self.task.lock().await;
        if let Some(task) = task.take() {
            let _ = task.await;
        }
    }
    pub async fn observe(&self, observer: Observation) -> anyhow::Result<()> {
        self.routes.lock().active += 1;
        self.tx
            .send(Command::Observe(Box::new(observer)))
            .await
            .map_err(|_| anyhow::anyhow!("translation actor is gone"))
    }
    pub fn begin_route_shutdown(&self) -> bool {
        let mut routes = self.routes.lock();
        routes.active -= 1;
        routes.draining += 1;
        routes.active == 0
    }
    pub async fn finish_route_shutdown(&self) {
        let finished = {
            let mut routes = self.routes.lock();
            routes.draining -= 1;
            routes.active == 0 && routes.draining == 0
        };
        // The last route to finish owns closing storage. Merely starting
        // shutdown on every route does not mean their acknowledgements are saved.
        if finished {
            self.shutdown().await;
        }
    }
    pub async fn unobserve(&self, key: String) {
        let _ = self.tx.send(Command::Unobserve(key)).await;
    }
    pub async fn advance(&self, through: u64) -> anyhow::Result<()> {
        self.progress
            .requested
            .fetch_max(through, Ordering::Relaxed);
        self.tx
            .send(Command::Advance(through))
            .await
            .map_err(|_| anyhow::anyhow!("translation actor is gone"))
    }
    pub async fn barrier(&self) -> Result<u64, String> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Barrier(tx))
            .await
            .map_err(|_| "translation actor is gone".to_owned())?;
        rx.await
            .map_err(|_| "translation barrier lost".to_owned())?
    }
    pub async fn control(&self, kind: ControlKind) -> Result<u64, String> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(Command::Control(kind, tx))
            .await
            .map_err(|_| "translation actor is gone".to_owned())?;
        rx.await
            .map_err(|_| "translation control lost".to_owned())?
    }

    pub async fn reconfigure_held(
        &self,
        route: &SessionRoute,
        through: u64,
    ) -> anyhow::Result<Vec<(SessionRoute, SessionRoute)>> {
        super::cursor::reconfigure_held(&self.storage, route, through).await
    }

    pub async fn route_settings(&self, route: &SessionRoute) -> anyhow::Result<SessionRoute> {
        self.storage.route_settings(route).await
    }

    /// Connect a route to the committed SpanOp stream without exposing its
    /// storage adapter to the route actor.
    pub async fn subscribe(&self, route: &SessionRoute) -> anyhow::Result<Cursor> {
        Cursor::open(&self.storage, route).await
    }
}

enum State {
    Processing,
    Recovering(Failure),
}
#[derive(Serialize, Deserialize)]
struct Continuation {
    source: String,
    native: Box<serde_json::value::RawValue>,
    #[serde(default)]
    last_control: Option<PipelineControl>,
    bounds: HashMap<String, u64>,
    capture: Option<OriginSnapshot>,
}

/// Staged output held in memory before it is handed over. An input whose
/// output exceeds it is handed over in parts while the translator drains, and
/// consecutive small inputs are batched only up to it.
const HANDOFF_BUDGET: usize = 8 * 1024 * 1024;

/// One input's translation in progress. Chunks are prepared and staged into
/// `built`, so a storage failure retries only the handoff and never
/// translates the input again. Staged output reaching [`HANDOFF_BUDGET`] is
/// handed over before the translator produces more.
#[derive(Default)]
struct Publication {
    input: u64,
    observation: bool,
    capture: Option<OriginSnapshot>,
    /// The next chunk the translator produced, not yet prepared.
    ops: Option<Vec<SpanOp>>,
    /// Prepared ops not yet staged for storage.
    staging: Vec<SpanOp>,
    built: Vec<StagedOp>,
    built_bytes: usize,
    complete: bool,
    continuation: Option<Arc<[u8]>>,
}

/// The saved translation of an input whose output is being handed over in
/// parts: the translator mid-drain, and what completing the input needs.
#[derive(Serialize, Deserialize)]
struct Drain {
    input: u64,
    observation: bool,
    capture: Option<OriginSnapshot>,
    /// The continuation the completed input commits, when it was saved
    /// before translation (retirement saves the state preceding its output).
    after: Option<Box<serde_json::value::RawValue>>,
    state: Continuation,
}

struct Producer {
    options: TranslationOptions,
    progress: Arc<Progress>,
    error: Arc<Mutex<Option<String>>>,
    recovery: Arc<Mutex<Option<crate::wire::RecoveryInfo>>>,
    translator: Option<Box<dyn AgentTranslator>>,
    reader: Option<EventReader>,
    observers: Vec<Observation>,
    origins: WeakOrigins,
    roots: Roots,
    capture: Option<OriginSnapshot>,
    pending_snapshots: HashSet<String>,
    bounds: HashMap<String, u64>,
    last_control: Option<PipelineControl>,
    position: u64,
    committed: u64,
    state: State,
    publication: Option<Publication>,
    phase: Boundary,
    buffered: Vec<StagedOp>,
    history_blobs: Vec<Arc<[crate::attachments::Attachment]>>,
    buffered_bytes: usize,
    buffered_events: usize,
    defer_commit: bool,
    /// [`HANDOFF_BUDGET`], which tests lower to hand over every chunk apart.
    handoff_budget: usize,
    /// Size of the last saved drain. Each part saves the whole translator, so
    /// a part is at least this large: checkpoint writes never exceed output.
    drain_bytes: usize,
}

impl Producer {
    async fn open(options: TranslationOptions) -> anyhow::Result<Self> {
        let status = options.storage.status().await?;
        let committed = status.translated_through;
        let progress = Arc::new(Progress {
            requested: AtomicU64::new(committed),
            committed: AtomicU64::new(committed),
        });
        let recovery = Arc::new(Mutex::new(None));
        let error = Arc::new(Mutex::new(None));
        let state = match status.source_failure {
            Some(raw) => State::Recovering(serde_json::from_str(&raw).unwrap_or_else(|_| {
                Failure::revision(Boundary::Journal, committed + 1, raw, &options.version)
            })),
            None => State::Processing,
        };
        Ok(Self {
            options,
            progress,
            error,
            recovery,
            translator: None,
            reader: None,
            observers: Vec::new(),
            origins: WeakOrigins::default(),
            roots: Roots::default(),
            capture: None,
            pending_snapshots: HashSet::new(),
            bounds: HashMap::new(),
            last_control: None,
            position: 0,
            committed,
            state,
            publication: None,
            phase: Boundary::Journal,
            buffered: Vec::new(),
            history_blobs: Vec::new(),
            buffered_bytes: 0,
            buffered_events: 0,
            defer_commit: false,
            handoff_budget: HANDOFF_BUDGET,
            drain_bytes: 0,
        })
    }

    /// Translators perform synchronous native transcript I/O and reduction.
    /// Keep both replay and live reduction off the runtime serving hook IPC.
    async fn translate<T: Send + 'static>(
        &mut self,
        operation: impl FnOnce(&mut dyn AgentTranslator, &SessionCtx) -> anyhow::Result<T>
            + Send
            + 'static,
    ) -> anyhow::Result<T> {
        let mut translator = self
            .translator
            .take()
            .ok_or_else(|| anyhow::anyhow!("translator is missing"))?;
        let ctx = SessionCtx {
            session_id: crate::ids::native_session_id(&self.options.session_id).to_owned(),
            config: None,
        };
        let (translator, (result, blobs)) = tokio::task::spawn_blocking(move || {
            let result =
                crate::attachments::capture_history(|| operation(translator.as_mut(), &ctx));
            (translator, result)
        })
        .await?;
        self.translator = Some(translator);
        if !blobs.is_empty() {
            self.buffered_bytes += blobs.iter().map(|b| b.data.len()).sum::<usize>();
            self.history_blobs.push(blobs.into());
        }
        result
    }

    async fn run(mut self, mut rx: mpsc::Receiver<Command>) {
        let mut recorded = None;
        let mut record_retry = 0;
        let mut attempts = 0;
        loop {
            if let State::Recovering(mut failure) = self.state {
                *self.error.lock() = Some(failure.message());
                *self.recovery.lock() = Some(failure.info(false));
                let encoded = match serde_json::to_string(&failure) {
                    Ok(encoded) => encoded,
                    Err(error) => {
                        self.state = State::Recovering(Failure::revision(
                            Boundary::Journal,
                            failure.position,
                            format!(
                                "{}; recovery evidence cannot be encoded: {error}",
                                failure.message()
                            ),
                            &self.options.version,
                        ));
                        continue;
                    }
                };
                if recorded.as_ref() != Some(&encoded) && super::recovery::now_ms() >= record_retry
                {
                    match self
                        .options
                        .storage
                        .set_source_failure(Some(encoded.clone()))
                        .await
                    {
                        Ok(()) => recorded = Some(encoded.clone()),
                        Err(error) => {
                            record_retry = super::recovery::now_ms().saturating_add(1_000);
                            tracing::warn!(%error,"source recovery evidence could not be persisted; original failure retained");
                        }
                    }
                }
                self.state = State::Recovering(failure.clone());
                tokio::select! {
                    command=rx.recv()=>match command {
                        Some(Command::Stop)|None=>break,
                        Some(Command::Barrier(reply))=> { let _=reply.send(self.boundary().await); },
                        Some(Command::Observe(observer))=> { let _=self.observe_history(&observer).await; self.observers.push(*observer); },
                        Some(Command::Advance(_))=>{},
                        Some(Command::Unobserve(key))=>self.observers.retain(|observer| observer.key != key),
                        Some(Command::Control(kind,reply))=> {
                            let result=self.append_control(kind).await;
                            if let Err(error)=result { tracing::warn!(%error,"ordered control could not be persisted while source is recovering"); }
                            let _=reply.send(self.boundary().await);
                        },
                    },
                    _=tokio::time::sleep(std::time::Duration::from_millis(250))=>{},
                }
                if recorded.as_ref() != Some(&encoded)
                    || matches!(
                        (Recovery {
                            config: None,
                            version: &self.options.version
                        })
                        .process(&failure)
                        .await,
                        RecoveryOutcome::Waiting
                    )
                {
                    continue;
                }
                *self.recovery.lock() = Some(failure.info(true));
                attempts = failure.attempt.saturating_add(1);
                self.state = State::Processing;
                let result = async {
                    // Retry a failed correlation write before releasing the
                    // canonical candidate, even if registry observation is idempotent.
                    for key in self.pending_snapshots.clone() {
                        self.phase = Boundary::Journal;
                        crate::server::persist_active_parent_snapshot(
                            &self.options.data_dir,
                            &key,
                            &self.options.correlation,
                        )
                        .await
                        .map_err(anyhow::Error::msg)?;
                        self.pending_snapshots.remove(&key);
                    }
                    if self.publication.is_some() {
                        self.publish().await?;
                    } else if self.progress.requested.load(Ordering::Relaxed) > self.committed {
                        self.reader = None;
                        self.translator = None;
                        self.position = 0;
                    } else {
                        for observer in self.observers.clone() {
                            self.observe_history(&observer).await?;
                        }
                    }
                    self.advance(self.progress.requested.load(Ordering::Relaxed))
                        .await
                }
                .await;
                if let Err(error) = result {
                    failure = self.failure(error, attempts);
                    self.state = State::Recovering(failure);
                    continue;
                }
                if let Err(error) = self.options.storage.set_source_failure(None).await {
                    self.phase = Boundary::Journal;
                    self.state = State::Recovering(self.failure(error, attempts));
                    continue;
                }
                *self.error.lock() = None;
                *self.recovery.lock() = None;
                recorded = None;
                attempts = 0;
                continue;
            }
            let Some(command) = rx.recv().await else {
                break;
            };
            let result = match command {
                Command::Stop => break,
                Command::Observe(observer) => {
                    self.phase = Boundary::Journal;
                    let result = self.observe_history(&observer).await;
                    self.observers.push(*observer);
                    result
                }
                Command::Advance(through) => self.advance(through).await,
                Command::Unobserve(key) => {
                    self.observers.retain(|observer| observer.key != key);
                    Ok(())
                }
                Command::Barrier(reply) => {
                    let _ = reply.send(self.boundary().await);
                    Ok(())
                }
                Command::Control(kind, reply) => {
                    let result = self.control(kind).await;
                    let _ = reply.send(result.as_ref().copied().map_err(ToString::to_string));
                    result.map(|_| ())
                }
            };
            if let Err(error) = result {
                self.state = State::Recovering(self.failure(error, attempts));
            }
        }
    }

    fn failure(&self, error: anyhow::Error, attempt: u32) -> Failure {
        let position = self.committed.saturating_add(1);
        let mut failure = if matches!(self.phase, Boundary::Translation) {
            Failure::revision(
                self.phase,
                position,
                error.to_string(),
                &self.options.version,
            )
        } else {
            Failure::storage(&error, &self.options.version, attempt).at(position)
        };
        failure.through = self
            .publication
            .as_ref()
            .map(|publication| publication.input);
        failure
    }

    async fn boundary(&mut self) -> Result<u64, String> {
        if let State::Recovering(failure) = &self.state {
            return Err(failure.message());
        }
        self.options
            .storage
            .status()
            .await
            .map(|status| status.op_tail)
            .map_err(|error| error.to_string())
    }

    async fn control(&mut self, kind: ControlKind) -> anyhow::Result<u64> {
        anyhow::ensure!(
            matches!(self.state, State::Processing),
            "translation is recovering"
        );
        self.initialize().await?;
        self.advance(self.progress.requested.load(Ordering::Relaxed))
            .await?;
        if let Some(through) = self.append_control(kind).await? {
            self.advance(through).await?;
        }
        Ok(self.options.storage.status().await?.op_tail)
    }
    async fn append_control(&mut self, kind: ControlKind) -> anyhow::Result<Option<u64>> {
        self.phase = Boundary::Journal;
        let mut bounds = HashMap::new();
        for path in self.bounds.keys() {
            let through = tokio::fs::metadata(path)
                .await
                .map(|m| m.len())
                .unwrap_or(0);
            bounds.insert(path.clone(), through);
        }
        let control = PipelineControl { kind, bounds };
        if matches!(kind, ControlKind::Retire) && self.last_control.as_ref() == Some(&control) {
            return Ok(None);
        }
        // A checkpoint observes dispatched work. If capture is ahead, flush the
        // published tail and let queued events arrive normally; chasing capture
        // here can reorder parent/child processing.
        let Some(appended) = self
            .options
            .storage
            .append(control.clone(), Some(self.position))
            .await?
        else {
            return Ok(None);
        };
        let through = appended.through;
        self.options.input.push(SourceRecord {
            event: SourceEvent::Control(control),
            position: appended,
        });
        self.progress
            .requested
            .fetch_max(through, Ordering::Relaxed);
        Ok(Some(through))
    }

    async fn initialize(&mut self) -> anyhow::Result<()> {
        if self.translator.is_some() {
            return Ok(());
        }
        self.history_blobs.clear();
        self.buffered.clear();
        self.buffered_bytes = 0;
        self.buffered_events = 0;
        let continuation = self.options.storage.continuation().await?;
        self.committed = self.options.storage.status().await?.translated_through;
        self.roots = Roots::restore(self.options.storage.root_candidates().await?);
        for ops in self.roots.pending().values() {
            for row in ops.iter().map(SpanOp::row) {
                if let Some(origin) = &row.origin {
                    self.origins.insert(row.span_id.clone(), origin);
                }
            }
        }
        self.translator = Some(self.new_translator().await?);
        if let Some(bytes) = self.options.storage.drain().await? {
            // Part of an input's output is handed over: resume its translation
            // where the handoff left it, after the events it already consumed.
            let source = self.options.source.clone();
            let drain = self
                .translate(move |translator, _| {
                    let drain: Drain = serde_json::from_slice(&bytes)?;
                    anyhow::ensure!(drain.state.source == source, "checkpoint source mismatch");
                    translator.restore_state(&drain.state.native)?;
                    Ok(drain)
                })
                .await?;
            self.bounds = drain.state.bounds;
            self.last_control = drain.state.last_control;
            self.capture = drain.state.capture;
            self.position = drain.input;
            self.reader = None;
            self.publication = Some(Publication {
                input: drain.input,
                observation: drain.observation,
                capture: drain.capture,
                continuation: drain.after.map(|after| Arc::from(after.get().as_bytes())),
                ..Default::default()
            });
            return Ok(());
        }
        if let Some(bytes) = continuation {
            let source = self.options.source.clone();
            let saved = self
                .translate(move |translator, _| {
                    let saved: Continuation = serde_json::from_slice(&bytes)?;
                    anyhow::ensure!(saved.source == source, "checkpoint source mismatch");
                    translator.restore_state(&saved.native)?;
                    Ok(saved)
                })
                .await?;
            self.bounds = saved.bounds;
            self.last_control = saved.last_control;
            self.capture = saved.capture;
            self.position = self.committed;
            self.reader = None;
            return Ok(());
        }
        self.position = 0;
        // Storage without a continuation predates checkpoints: rebuild
        // translator state from the retained input it already translated.
        self.reader = (self.committed > 0).then(|| self.options.storage.read(0, self.committed));
        Ok(())
    }

    async fn next_input(&mut self, through: u64) -> anyhow::Result<Option<SourceRecord>> {
        if let Some(record) = self.options.input.take(self.position, through) {
            // A future gap resumes from this logical position. The live path
            // does not open, seek, read, or pass payloads through a journal reader.
            self.reader = None;
            return Ok(Some(record));
        }
        if self.position >= through {
            return Ok(None);
        }
        if self.reader.is_none() {
            self.reader = Some(self.options.storage.read(self.position, through));
        }
        let reader = self
            .reader
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("recovery reader is missing"))?;
        reader.extend(through);
        let Some(entry) = reader.try_next().await? else {
            return Ok(None);
        };
        let event = match entry.record {
            EventRecord::Event(event) => SourceEvent::Event(Box::new(event.into_envelope())),
            EventRecord::Control(control) => SourceEvent::Control(control),
        };
        Ok(Some(SourceRecord {
            event,
            position: SourcePosition {
                before: self.position,
                through: entry.id,
            },
        }))
    }

    async fn advance(&mut self, through: u64) -> anyhow::Result<()> {
        anyhow::ensure!(
            matches!(self.state, State::Processing),
            "translation is recovering"
        );
        if self.translator.is_none() && through <= self.committed {
            return Ok(());
        }
        self.phase = Boundary::Journal;
        self.initialize().await?;
        if self.publication.is_some() {
            // A drain restored from storage completes before later input.
            self.defer_commit = false;
            self.publish().await?;
        }
        let through = through.max(self.committed);
        if self.position >= through {
            return Ok(());
        }
        self.phase = Boundary::Journal;
        while let Some(entry) = self.next_input(through).await? {
            // A control must observe a fully committed prefix, especially Retire,
            // whose continuation intentionally precedes terminal updates.
            if matches!(&entry.event, SourceEvent::Control(_)) && self.buffered_events > 0 {
                self.defer_commit = false;
                self.publication = Some(Publication {
                    input: self.position,
                    observation: true,
                    capture: self.capture.clone(),
                    complete: true,
                    ..Default::default()
                });
                self.publish().await?;
            }
            let input = entry.position.through;
            self.defer_commit = matches!(&entry.event, SourceEvent::Event(_))
                && input < through
                && self.buffered_events < 15
                && self.buffered_bytes < self.handoff_budget;
            let observation = !matches!(&entry.event,SourceEvent::Control(control) if matches!(control.kind,ControlKind::Retire));
            let mut continuation = None;
            let (first, capture) = match entry.event {
                SourceEvent::Event(mut env) => {
                    self.last_control = None;
                    if let Some(route) = &env.route {
                        self.options.storage.register(route).await?;
                    }
                    if crate::translate::canonical_source_name(&env.source) != self.options.source {
                        self.position = input;
                        continue;
                    }
                    if env.source == "claude-code" {
                        if let Some(payload) = env.payload.as_object_mut() {
                            payload.insert("_bt_transcript_replay".into(), true.into());
                        }
                    }
                    if let Some(path) = env
                        .payload
                        .pointer("/_bt_transcript_mirror/mirror")
                        .and_then(|v| v.as_str())
                        .or_else(|| env.payload.get("transcript_path").and_then(|v| v.as_str()))
                        .or_else(|| {
                            env.payload
                                .get("agent_transcript_path")
                                .and_then(|v| v.as_str())
                        })
                    {
                        self.bounds.entry(path.into()).or_insert(0);
                    }
                    let capture = OriginSnapshot {
                        plugin_version: env.plugin_version.clone(),
                        source_version: env.source_version.clone(),
                        bt_version: self.options.version.clone(),
                    };
                    self.capture = Some(capture.clone());
                    self.phase = Boundary::Translation;
                    (
                        self.translate(move |translator, ctx| translator.handle(&env, ctx))
                            .await?,
                        Some(capture),
                    )
                }
                SourceEvent::Control(control) => {
                    self.last_control = Some(control.clone());
                    // Retirement exports defensive terminal updates but does not
                    // close native state when rebuilding for later captured work.
                    if input <= self.committed && matches!(control.kind, ControlKind::Retire) {
                        self.position = input;
                        continue;
                    }
                    self.phase = Boundary::Translation;
                    if matches!(control.kind, ControlKind::Retire) {
                        if let Some(translator) = self.translator.as_mut() {
                            translator.prepare_retirement();
                        }
                        continuation = Some(Arc::from(self.continuation().await?));
                    }
                    let ops = if matches!(control.kind, ControlKind::Reset) {
                        self.translator = Some(self.new_translator().await?);
                        Vec::new()
                    } else {
                        self.translate(move |translator, ctx| {
                            if !matches!(control.kind, ControlKind::Checkpoint) {
                                translator.finalize_at(ctx, &control.bounds)
                            } else {
                                translator.checkpoint_at(ctx, &control.bounds)
                            }
                        })
                        .await?
                    };
                    (ops, self.capture.clone())
                }
            };
            self.publication = Some(Publication {
                input,
                observation,
                capture,
                ops: Some(first),
                continuation,
                ..Default::default()
            });
            self.publish().await?;
            self.phase = Boundary::Journal;
            self.position = input;
        }
        if self.buffered_events > 0 {
            self.defer_commit = false;
            self.publication = Some(Publication {
                input: self.position,
                observation: true,
                capture: self.capture.clone(),
                complete: true,
                ..Default::default()
            });
            self.publish().await?;
        }
        if self.position < through {
            // Every stored record through `through` is consumed. The rest of
            // the range is what a legacy journal reserved without importing a
            // record (such as a delivery checkpoint): input with no output.
            if through > self.committed {
                let state = self.continuation().await?;
                self.options
                    .storage
                    .commit_translation(Translated {
                        input: through,
                        observation: true,
                        ops: Vec::new(),
                        roots: self.roots.pending().clone(),
                        state: Some(state),
                    })
                    .await?;
                self.committed = through;
                self.progress.committed.store(through, Ordering::Relaxed);
            }
            self.position = through;
        }
        Ok(())
    }

    fn new_translator(
        &self,
    ) -> impl std::future::Future<Output = anyhow::Result<Box<dyn AgentTranslator>>> + Send + 'static
    {
        let registry = self.options.registry.clone();
        let source = self.options.source.clone();
        let namespace = self.options.namespace.clone();
        async move {
            tokio::task::spawn_blocking(move || {
                registry.create_checked_with_session_namespace(&source, &namespace)
            })
            .await?
        }
    }

    async fn continuation(&mut self) -> anyhow::Result<Vec<u8>> {
        let source = self.options.source.clone();
        let last_control = self.last_control.clone();
        let bounds = self.bounds.clone();
        let capture = self.capture.clone();
        self.translate(move |translator, _| {
            Ok(serde_json::to_vec(&Continuation {
                source,
                native: translator.save_state()?,
                last_control,
                bounds,
                capture,
            })?)
        })
        .await
    }

    /// Each chunk stays owned until it is prepared and staged. Output is
    /// handed to delivery with the input's removal, in parts while it exceeds
    /// [`HANDOFF_BUDGET`]. A commit retry cannot call translation or advance
    /// to the following event.
    async fn publish(&mut self) -> anyhow::Result<()> {
        let mut pending = self
            .publication
            .take()
            .ok_or_else(|| anyhow::anyhow!("pending publication is missing"))?;
        let result = async {
            let publish = pending.input > self.committed;
            while !pending.complete {
                if let Some(mut ops) = pending.ops.take() {
                    if let Err(error) = self.prepare(&pending, &mut ops).await {
                        pending.ops = Some(ops);
                        return Err(error);
                    }
                    if publish {
                        pending.staging.extend(self.roots.process_owned(ops));
                    }
                }
                Self::stage(&mut pending)?;
                if publish
                    && pending.built_bytes + self.buffered_bytes
                        >= self.handoff_budget.max(self.drain_bytes)
                {
                    // Save the translator before it produces the next chunk,
                    // so the remainder of this input resumes from storage.
                    self.hand_over_part(&mut pending).await?;
                }
                self.phase = Boundary::Translation;
                pending.ops = self
                    .translate(|translator, ctx| translator.drain_pending(ctx))
                    .await?;
                pending.complete = pending.ops.is_none();
            }
            if publish {
                if self.defer_commit
                    && self.history_blobs.is_empty()
                    && pending.built_bytes + self.buffered_bytes < self.handoff_budget
                {
                    self.buffered_bytes += std::mem::take(&mut pending.built_bytes);
                    self.buffered.append(&mut pending.built);
                    self.buffered_events += 1;
                    self.position = pending.input;
                    return Ok(());
                }
                self.take_buffered(&mut pending);
                self.phase = Boundary::Journal;
                let state = match &pending.continuation {
                    Some(state) => state.clone(),
                    None => Arc::from(self.continuation().await?),
                };
                pending.continuation = Some(state.clone());
                let mut handoff = Handoff {
                    history_blobs: std::mem::take(&mut self.history_blobs),
                    input: pending.input,
                    observation: pending.observation,
                    ops: std::mem::take(&mut pending.built),
                    roots: self.roots.pending().clone(),
                    state: Some(state),
                    drain: None,
                };
                if let Err(error) = self.options.storage.hand_over(&mut handoff).await {
                    self.history_blobs = handoff.history_blobs;
                    pending.built = handoff.ops;
                    return Err(error);
                }
                pending.built_bytes = 0;
                self.committed = pending.input;
                self.progress
                    .committed
                    .store(pending.input, Ordering::Relaxed);
            }
            self.position = pending.input;
            Ok(())
        }
        .await;
        if result.is_err() {
            self.publication = Some(pending);
        }
        result
    }

    /// Encode prepared ops for storage. An op that cannot be encoded stays
    /// unstaged, with every op after it, for the retry.
    fn stage(pending: &mut Publication) -> anyhow::Result<()> {
        let mut ops = std::mem::take(&mut pending.staging).into_iter();
        while let Some(op) = ops.next() {
            match StagedOp::new(op) {
                Ok(staged) => {
                    pending.built_bytes += staged.bytes();
                    pending.built.push(staged);
                }
                Err(failed) => {
                    let (op, error) = *failed;
                    pending.staging = std::iter::once(op).chain(ops).collect();
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    /// Batched output of earlier inputs is handed over ahead of this input's.
    fn take_buffered(&mut self, pending: &mut Publication) {
        if self.buffered_bytes == 0 && self.buffered.is_empty() && self.buffered_events == 0 {
            return;
        }
        self.buffered.append(&mut pending.built);
        pending.built = std::mem::take(&mut self.buffered);
        pending.built_bytes += std::mem::take(&mut self.buffered_bytes);
        self.buffered_events = 0;
    }

    /// Hand over the output staged so far for an input that is still being
    /// translated, with the translation that resumes it. Batched inputs before
    /// it are consumed by the same saved translation.
    async fn hand_over_part(&mut self, pending: &mut Publication) -> anyhow::Result<()> {
        self.take_buffered(pending);
        self.phase = Boundary::Journal;
        let source = self.options.source.clone();
        let last_control = self.last_control.clone();
        let bounds = self.bounds.clone();
        let capture = self.capture.clone();
        let (input, observation) = (pending.input, pending.observation);
        let origin = pending.capture.clone();
        let after = pending.continuation.clone();
        let drain = self
            .translate(move |translator, _| {
                let after = after
                    .map(|after| {
                        serde_json::value::RawValue::from_string(String::from_utf8(after.to_vec())?)
                            .map_err(anyhow::Error::from)
                    })
                    .transpose()?;
                Ok(serde_json::to_vec(&Drain {
                    input,
                    observation,
                    capture: origin,
                    after,
                    state: Continuation {
                        source,
                        native: translator.save_state()?,
                        last_control,
                        bounds,
                        capture,
                    },
                })?)
            })
            .await?;
        self.drain_bytes = drain.len();
        let mut handoff = Handoff {
            history_blobs: std::mem::take(&mut self.history_blobs),
            input,
            observation,
            ops: std::mem::take(&mut pending.built),
            roots: self.roots.pending().clone(),
            state: None,
            drain: Some(Arc::from(drain)),
        };
        if let Err(error) = self.options.storage.hand_over(&mut handoff).await {
            self.history_blobs = handoff.history_blobs;
            pending.built = handoff.ops;
            return Err(error);
        }
        pending.built_bytes = 0;
        Ok(())
    }

    /// Stamp provenance and let correlation observe one translated chunk.
    async fn prepare(&mut self, pending: &Publication, ops: &mut [SpanOp]) -> anyhow::Result<()> {
        let missing = ops
            .iter()
            .map(|op| &op.row().span_id)
            .filter(|span| self.origins.get(span).is_none())
            .cloned()
            .collect();
        let mut saved = self.options.storage.origins_for(missing).await?;
        for op in ops.iter_mut() {
            let insert = matches!(op, SpanOp::Insert(_));
            let row = op.row_mut();
            let origin = self
                .origins
                .get(&row.span_id)
                .or_else(|| saved.remove(&row.span_id))
                .or_else(|| {
                    // Output rebuilt from input an earlier daemon already
                    // delivered keeps only the provenance it recorded.
                    (insert && pending.input > self.committed).then(|| {
                        Arc::new(pending.capture.clone().unwrap_or_else(|| OriginSnapshot {
                            plugin_version: None,
                            source_version: None,
                            bt_version: self.options.version.clone(),
                        }))
                    })
                });
            if let Some(origin) = &origin {
                self.origins.insert(row.span_id.clone(), origin);
            }
            row.origin = origin;
        }
        self.phase = Boundary::Journal;
        if pending.observation {
            for observer in &self.observers {
                Self::observe(&self.options, &mut self.pending_snapshots, ops, observer).await?;
            }
        }
        Ok(())
    }

    async fn observe_history(&mut self, observer: &Observation) -> anyhow::Result<()> {
        // Candidates have no delivery position yet, but their birth records
        // identify the session for correlation. Defensive retirement updates
        // are not native observations and must not close a recreated observer.
        for ops in self.options.storage.root_candidates().await?.into_values() {
            let births = ops
                .into_iter()
                .filter(|op| matches!(op, SpanOp::Insert(_)))
                .collect::<Vec<_>>();
            Self::observe(
                &self.options,
                &mut self.pending_snapshots,
                &births,
                observer,
            )
            .await?;
        }
        let ops = self.options.storage.observations().await?;
        Self::observe(&self.options, &mut self.pending_snapshots, &ops, observer).await?;
        Ok(())
    }
    async fn observe(
        options: &TranslationOptions,
        pending_snapshots: &mut HashSet<String>,
        ops: &[SpanOp],
        observer: &Observation,
    ) -> anyhow::Result<()> {
        let mut ops = ops
            .iter()
            .map(crate::collections::metadata_only)
            .collect::<Vec<_>>();
        Prepare::new(&options.source).apply(&mut ops, &observer.config);
        if options
            .correlation
            .observe_ops(&observer.key, &observer.route, &observer.config, &ops)
        {
            pending_snapshots.insert(observer.key.clone());
        }
        if pending_snapshots.contains(&observer.key) {
            crate::server::persist_active_parent_snapshot(
                &options.data_dir,
                &observer.key,
                &options.correlation,
            )
            .await
            .map_err(anyhow::Error::msg)?;
            pending_snapshots.remove(&observer.key);
            options.correlation_changed.notify_one();
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::collections::inspect::{Fault, Inspector, Table};
    use crate::{pipeline::delivery::InputPort, translate::SpanRow};
    mod streams {
        use crate as bt_daemon;
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/translation_streams.rs"
        ));
    }

    pub(crate) struct SourceFixture {
        _dir: tempfile::TempDir,
        pub(crate) options: TranslationOptions,
        pub(crate) source: Arc<Translation>,
    }
    impl SourceFixture {
        pub(crate) async fn new(agent: &str) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let options = TranslationOptions {
                source: agent.into(),
                session_id: "checkpoint".into(),
                namespace: crate::ids::session_namespace(agent, "checkpoint"),
                version: "test".into(),
                data_dir: dir.path().into(),
                storage: SessionStorage::open(dir.path(), agent, "checkpoint")
                    .await
                    .unwrap(),
                input: SourceInput::default(),
                registry: Arc::new(Registry::default_agents()),
                correlation: Arc::default(),
                correlation_changed: Arc::default(),
            };
            let source = Translation::spawn(options.clone()).await.unwrap();
            Self {
                _dir: dir,
                options,
                source,
            }
        }
        pub(crate) async fn write(&self, event: &crate::wire::Envelope, live: bool) -> u64 {
            let appended = self
                .options
                .storage
                .append(event, None)
                .await
                .unwrap()
                .unwrap();
            if live {
                self.options.input.push_event(event.clone(), appended);
            }
            appended.through
        }
        pub(crate) async fn process(&self, through: u64) {
            self.source.advance(through).await.unwrap();
            self.source.barrier().await.unwrap();
            assert_eq!(
                self.source
                    .storage
                    .status()
                    .await
                    .unwrap()
                    .translated_through,
                through
            );
        }
        async fn reopen(&mut self) {
            self.source.shutdown().await;
            self.options.input = SourceInput::default();
            self.source = Translation::spawn(self.options.clone()).await.unwrap();
        }
        fn db(&self) -> Inspector {
            Inspector::session(
                &self.options.data_dir,
                &self.options.source,
                &self.options.session_id,
            )
            .unwrap()
        }
        pub(crate) async fn poison(&self, range: std::ops::Range<u64>) {
            self.db().corrupt_events(range.start, range.end).unwrap();
        }
    }

    pub(crate) fn sdk897_backlog_events(
        root: &std::path::Path,
        turns: usize,
        body_bytes: usize,
    ) -> (Vec<crate::wire::Envelope>, usize) {
        use crate::wire::Envelope;
        use serde_json::json;
        let transcript = root.join("claude-replay.jsonl");
        let mut contents = Vec::new();
        let mut events = Vec::new();
        for turn in 0..turns {
            for (kind, record, hook) in [
                (
                    "user",
                    json!({"type":"user","uuid":format!("u-{turn}"),"timestamp":"2026-01-01T00:00:00Z","message":{"role":"user","content":format!("turn {turn} {}", "x".repeat(body_bytes))}}),
                    "UserPromptSubmit",
                ),
                (
                    "assistant",
                    json!({"type":"assistant","uuid":format!("a-{turn}"),"timestamp":"2026-01-01T00:00:01Z","message":{"id":format!("m-{turn}"),"model":"claude-test","role":"assistant","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":1,"output_tokens":1}}}),
                    "Stop",
                ),
            ] {
                contents.extend_from_slice(record.to_string().as_bytes());
                contents.push(b'\n');
                let mut payload = json!({"transcript_path": transcript, "_bt_claude_transcript_mirrors": {transcript.to_string_lossy().to_string(): {"mirror": transcript,"through": contents.len()}}});
                if kind == "user" {
                    payload["prompt"] = json!(format!("turn {turn}"));
                }
                events.push(Envelope {
                    source: "claude-code".into(),
                    session_id: "checkpoint".into(),
                    event: hook.into(),
                    ts_ms: 1_767_225_600_000 + turn as i64 * 2000,
                    payload,
                    source_version: None,
                    plugin_version: None,
                    managed_run_id: None,
                    capture: None,
                    route: None,
                    config: None,
                });
            }
        }
        std::fs::write(&transcript, &contents).unwrap();
        (events, contents.len())
    }

    /// Run explicitly with `cargo test --lib sdk897_claude_backlog -- --ignored --nocapture`.
    /// This diagnostic preloads a real SQLite event backlog and translates it
    /// through the production Claude translator and checkpoint transaction.
    #[tokio::test]
    #[ignore = "manual replay performance diagnostic"]
    async fn sdk897_claude_backlog() {
        use std::time::{Duration, Instant};

        let turns = std::env::var("SDK897_TURNS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(300);
        let body_bytes = std::env::var("SDK897_BODY_BYTES")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(2048);
        let interval = (turns / 3).max(1);
        assert!(turns > 0, "SDK897_TURNS must be positive");
        let f = SourceFixture::new("claude-code").await;
        let (events, transcript_bytes) =
            sdk897_backlog_events(&f.options.data_dir, turns, body_bytes);
        let mut boundaries = Vec::new();
        for event in &events {
            boundaries.push(f.write(event, false).await);
        }
        assert_eq!(f.db().count(Table::Events), (turns * 2) as u64);
        let db_path = crate::collections::inspect::session_path(
            &f.options.data_dir,
            &f.options.source,
            &f.options.session_id,
        );
        let storage_bytes = || {
            let db = std::fs::metadata(&db_path).map(|m| m.len()).unwrap_or(0);
            let wal_path = format!("{}-wal", db_path.display());
            let wal = std::fs::metadata(wal_path).map(|m| m.len()).unwrap_or(0);
            (db, wal)
        };
        let (db_bytes, wal_bytes) = storage_bytes();
        println!(
            "preloaded_events={} transcript_bytes={} db_bytes={db_bytes} wal_bytes={wal_bytes}",
            events.len(),
            transcript_bytes
        );
        let mut replay_time = Duration::ZERO;
        for completed in (interval..=turns)
            .step_by(interval)
            .chain(std::iter::once(turns))
            .collect::<std::collections::BTreeSet<_>>()
        {
            let start = Instant::now();
            f.process(boundaries[completed * 2 - 1]).await;
            replay_time += start.elapsed();
            let continuation = f.options.storage.continuation().await.unwrap().unwrap();
            let saved: Continuation = serde_json::from_slice(&continuation).unwrap();
            let mut translator = f
                .options
                .registry
                .create_checked_with_session_namespace("claude-code", &f.options.namespace)
                .unwrap();
            translator.restore_state(&saved.native).unwrap();
            let serial_start = Instant::now();
            for _ in 0..10 {
                std::hint::black_box(translator.save_state().unwrap());
            }
            let mean_save_us = serial_start.elapsed().as_micros() / 10;
            let (db_bytes, wal_bytes) = storage_bytes();
            let status = f.options.storage.status().await.unwrap();
            println!(
                "turns={completed} events={} continuation_bytes={} replay_ms={} mean_save_us={} remaining_event_bytes={} db_bytes={db_bytes} wal_bytes={wal_bytes}",
                completed * 2,
                continuation.len(),
                replay_time.as_millis(),
                mean_save_us,
                status.event_tail.saturating_sub(status.translated_through),
            );
        }
        if let Ok(budget) = std::env::var("SDK897_MAX_REPLAY_MS") {
            let budget = budget
                .parse::<u128>()
                .expect("SDK897_MAX_REPLAY_MS must be an integer");
            assert!(
                replay_time.as_millis() <= budget,
                "replay exceeded {budget} ms"
            );
        }
        f.source.shutdown().await;
        if std::env::var_os("SDK897_KEEP_DATA").is_some() {
            println!("retained_data_dir={}", f._dir.keep().display());
        }
    }

    #[test]
    fn every_agent_resumes_from_saved_state_at_every_native_boundary() {
        let registry = crate::translate::Registry::default_agents();
        let mut covered = Vec::new();
        for (agent, events, _files) in streams::native_streams() {
            covered.push(agent.clone());
            let ctx = crate::translate::SessionCtx {
                session_id: "checkpoint".into(),
                config: None,
            };
            let translate = |split: Option<usize>| {
                let mut translator = registry.create(&agent, "checkpoint");
                let mut ops = Vec::new();
                for (index, event) in events.iter().enumerate() {
                    if split == Some(index) {
                        let state = translator.save_state().unwrap();
                        translator = registry.create(&agent, "checkpoint");
                        translator.restore_state(&state).unwrap();
                    }
                    ops.extend(translator.handle(event, &ctx).unwrap());
                }
                ops.extend(translator.flush(&ctx).unwrap());
                serde_json::to_value(ops).unwrap()
            };
            let expected = translate(None);
            for split in 1..events.len() {
                assert_eq!(translate(Some(split)), expected, "{agent} split {split}");
            }
        }
        covered.sort();
        covered.dedup();
        assert_eq!(
            covered,
            crate::translate::Registry::default_agents().sources()
        );
    }

    #[tokio::test]
    async fn every_agent_recovers_equivalent_spans_at_every_native_boundary() {
        let mut covered = Vec::new();
        for (agent, mut events, _files) in streams::native_streams() {
            covered.push(agent.clone());
            // A repeated native event, captured separately.
            let mut repeated = events[0].clone();
            repeated.ts_ms += 1;
            events.insert(0, repeated);
            for event in &mut events {
                event.payload["padding"] = serde_json::json!("é📚history".repeat(1024));
            }
            let mut cases = vec![("journal", 0), ("live", 0), ("overflow", 2)];
            cases.extend((1..events.len()).map(|split| ("gap", split)));
            cases.extend((1..=events.len()).map(|split| ("cold", split)));
            let mut expected = None;
            for (mode, split) in cases {
                let mut f = SourceFixture::new(&agent).await;
                let mut positions = vec![0];
                for (index, event) in events.iter().enumerate() {
                    let live =
                        mode == "live" || mode == "overflow" || (mode == "gap" && index != split);
                    positions.push(f.write(event, live).await);
                }
                let tail = *positions.last().unwrap();
                match mode {
                    "live" => {
                        f.process(positions[1]).await;
                        f.source.control(ControlKind::Checkpoint).await.unwrap();
                        assert_eq!(
                            f.source.storage.status().await.unwrap().translated_through,
                            positions[1]
                        );
                        assert_eq!(f.options.storage.status().await.unwrap().event_tail, tail);
                        f.poison(0..tail).await;
                    }
                    "overflow" => {
                        assert!(f.options.input.take(0, positions[1]).is_some());
                        assert!(f.options.input.take(positions[1], positions[2]).is_some());
                        f.poison(positions[2]..tail).await;
                    }
                    "gap" => {
                        // Rebuild decoder context after live input, then return
                        // to live input without rereading its retained tail.
                        f.poison(positions[split + 1]..tail).await;
                    }
                    _ => {
                        f.process(positions[split]).await;
                        f.source.shutdown().await;
                        f.reopen().await;
                    }
                }
                f.process(tail).await;
                f.source.control(ControlKind::Finalize).await.unwrap();
                assert!(f.source.storage.status().await.unwrap().translated_through > tail);
                // StoredOp already includes the private correlation fields;
                // compare its complete encoding rather than duplicate its codec.
                // A restart may start a history delta chain anew, so compare
                // the expanded ops rather than their stored rows.
                let rows: Vec<Vec<u8>> = f.options.storage.expanded_records().await;
                assert!(!rows.is_empty(), "{agent} {mode} produced no observations");
                if let Some(expected) = &expected {
                    assert_eq!(&rows, expected, "{agent} {mode} split {split}");
                } else {
                    expected = Some(rows);
                }
                f.source.shutdown().await;
            }
        }
        covered.sort();
        covered.dedup();
        assert_eq!(covered, Registry::default_agents().sources());
    }

    #[tokio::test]
    async fn failed_batch_retains_inputs_and_restart_replays_without_duplicates() {
        let mut f = SourceFixture::new("claude-code").await;
        let (events, _) = sdk897_backlog_events(&f.options.data_dir, 16, 128);
        let mut tail = 0;
        for event in &events {
            tail = f.write(event, false).await;
        }
        let db = f.db();
        db.inject(Fault::Handoff).unwrap();
        f.source.advance(tail).await.unwrap();
        assert!(f.source.barrier().await.is_err());
        assert_eq!(db.count(Table::Events), 32);
        assert_eq!(db.count(Table::Ops), 0);
        assert!(f.options.storage.continuation().await.unwrap().is_none());
        f.source.shutdown().await;
        db.clear(Fault::Handoff).unwrap();
        f.reopen().await;
        f.source.advance(tail).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while f.source.barrier().await.is_err() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(db.count(Table::Events), 0);
        let rows = db.op_records();
        assert!(!rows.is_empty());
        f.reopen().await;
        f.process(tail).await;
        assert_eq!(db.op_records(), rows);
        f.source.shutdown().await;
    }

    #[tokio::test]
    async fn a_failed_checkpoint_publishes_nothing_and_retries_the_whole_handoff() {
        let mut f = SourceFixture::new("debug").await;
        let db = f.db();
        db.inject(Fault::Handoff).unwrap();
        let event: crate::wire::Envelope = serde_json::from_value(serde_json::json!({
            "source":"debug", "session_id":"checkpoint", "event":"tool", "ts_ms":1,
            "payload":{"value":1}, "route":{}
        }))
        .unwrap();
        let through = f.write(&event, true).await;
        f.source.advance(through).await.unwrap();
        assert!(f.source.barrier().await.is_err());
        // The input is kept and none of its output reached delivery.
        assert_eq!(db.count(Table::Events), 1);
        assert_eq!(db.count(Table::Ops), 0);
        let mut route = f
            .source
            .subscribe(event.route.as_ref().unwrap())
            .await
            .unwrap();
        assert!(route.next_batch(8).await.unwrap().is_none());
        drop(route);
        f.source.shutdown().await;
        db.clear(Fault::Handoff).unwrap();
        f.reopen().await;
        f.source.advance(through).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while f.source.barrier().await.is_err() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(f.source.storage.status().await.unwrap().op_tail, 2);
        assert_eq!(f.source.storage.stored().await.len(), 2);
        let bytes = f.source.storage.continuation().await.unwrap().unwrap();
        let state: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(state["native"]["event_seq"], 1);
        assert_eq!(db.count(Table::Events), 0);
        f.source.shutdown().await;
    }

    #[tokio::test]
    async fn completion_after_retirement_clears_defensive_turn_markers() {
        // SDK-1005: idle retirement during a long Claude turn, then Stop.
        let mut f = SourceFixture::new("claude-code").await;
        let event = |name: &str, ts_ms: i64, payload: serde_json::Value| {
            serde_json::from_value::<crate::wire::Envelope>(serde_json::json!({
                "source": "claude-code", "session_id": "checkpoint", "event": name,
                "ts_ms": ts_ms, "payload": payload, "route": {}
            }))
            .unwrap()
        };
        let through = f
            .write(
                &event(
                    "UserPromptSubmit",
                    10,
                    serde_json::json!({"prompt": "task"}),
                ),
                true,
            )
            .await;
        f.process(through).await;
        f.source.control(ControlKind::Retire).await.unwrap();
        f.reopen().await;
        let through = f
            .write(
                &event(
                    "Stop",
                    40,
                    serde_json::json!({"last_assistant_message": "done"}),
                ),
                true,
            )
            .await;
        f.process(through).await;

        let ops = f.source.storage.stored().await;
        let turn = ops
            .iter()
            .find_map(|op| match op {
                SpanOp::Insert(row) if row.name == "Turn 1" => Some(row.span_id.clone()),
                _ => None,
            })
            .unwrap();
        let mut metadata = serde_json::Map::new();
        for row in ops
            .iter()
            .map(SpanOp::row)
            .filter(|row| row.span_id == turn)
        {
            if let Some(serde_json::Value::Object(update)) = &row.metadata {
                metadata.extend(update.clone());
            }
        }
        assert_eq!(metadata["outcome"], "completed", "{metadata:?}");
        assert_eq!(metadata["incomplete"], false, "{metadata:?}");
        assert!(metadata["termination_reason"].is_null(), "{metadata:?}");
        f.source.shutdown().await;
    }

    #[tokio::test]
    async fn pi_completion_after_retirement_clears_the_defensive_turn_error() {
        // Idle retirement while Pi's model is still generating, then agent_end.
        let mut f = SourceFixture::new("pi").await;
        let event = |name: &str, ts_ms: i64, payload: serde_json::Value| {
            serde_json::from_value::<crate::wire::Envelope>(serde_json::json!({
                "source": "pi", "session_id": "checkpoint", "event": name,
                "ts_ms": ts_ms, "payload": payload, "route": {}
            }))
            .unwrap()
        };
        let through = f
            .write(
                &event(
                    "before_agent_start",
                    10,
                    serde_json::json!({"prompt": "task"}),
                ),
                true,
            )
            .await;
        f.process(through).await;
        f.source.control(ControlKind::Retire).await.unwrap();
        f.reopen().await;
        let through = f
            .write(
                &event("agent_end", 40, serde_json::json!({"messages": []})),
                true,
            )
            .await;
        f.process(through).await;

        let ops = f.source.storage.stored().await;
        let turn = ops
            .iter()
            .find_map(|op| match op {
                SpanOp::Insert(row) if row.name == "Turn 1" => Some(row.span_id.clone()),
                _ => None,
            })
            .unwrap();
        let mut error = None;
        let mut interrupted = false;
        for row in ops
            .iter()
            .map(SpanOp::row)
            .filter(|row| row.span_id == turn)
        {
            if row.error.is_some() {
                interrupted |= row.error.as_deref() == Some("Interrupted before completion");
                error = row.error.clone();
            } else if row.clear_error {
                error = None;
            }
        }
        assert!(interrupted, "retirement did not finalize the open turn");
        assert_eq!(error, None);
        f.source.shutdown().await;
    }

    #[tokio::test]
    async fn unchanged_restarts_do_not_append_retirement_records() {
        let mut f = SourceFixture::new("debug").await;
        let event: crate::wire::Envelope = serde_json::from_value(serde_json::json!({
            "source":"debug", "session_id":"checkpoint", "event":"tool", "ts_ms":1,
            "payload":{}, "route":{}
        }))
        .unwrap();
        let through = f.write(&event, true).await;
        f.process(through).await;
        f.source.control(ControlKind::Retire).await.unwrap();
        let through = f.options.storage.status().await.unwrap().event_tail;
        let tail = f.source.storage.status().await.unwrap().op_tail;
        for _ in 0..3 {
            f.reopen().await;
            f.source.control(ControlKind::Retire).await.unwrap();
            assert_eq!(
                f.options.storage.status().await.unwrap().event_tail,
                through
            );
            assert_eq!(f.source.storage.status().await.unwrap().op_tail, tail);
            assert_eq!(f.db().count(Table::Events), 0);
        }
        f.source.shutdown().await;
    }

    fn legacy_line(value: &serde_json::Value) -> Vec<u8> {
        let mut line = serde_json::to_vec(value).unwrap();
        line.push(b'\n');
        line
    }

    fn legacy_options(dir: &std::path::Path, storage: SessionStorage) -> TranslationOptions {
        TranslationOptions {
            source: "debug".into(),
            session_id: "s".into(),
            namespace: crate::ids::session_namespace("debug", "s"),
            version: "test".into(),
            data_dir: dir.into(),
            storage,
            input: SourceInput::default(),
            registry: Arc::new(Registry::default_agents()),
            correlation: Arc::default(),
            correlation_changed: Arc::default(),
        }
    }

    #[tokio::test]
    async fn bytes_a_legacy_journal_reserved_without_records_are_translated() {
        let tmp = tempfile::tempdir().unwrap();
        let path = crate::journal::source_journal_path(tmp.path(), "debug", "s");
        let route = serde_json::json!({});
        let event = serde_json::json!({"source":"debug","session_id":"s","event":"tool",
            "ts_ms":1,"payload":{},"route":route});
        let mut bytes = legacy_line(&event);
        let first = bytes.len() as u64;
        bytes.extend(legacy_line(&event));
        // A trailing checkpoint is reserved but not imported as a record.
        bytes.extend(legacy_line(&serde_json::json!({
            "_bt_record_type":"delivery_checkpoint","route":route,"through":first})));
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&path, &bytes).await.unwrap();
        let events = SessionStorage::open(tmp.path(), "debug", "s")
            .await
            .unwrap();
        let tail = events.status().await.unwrap().event_tail;
        assert_eq!(tail, bytes.len() as u64);
        let translation = Translation::spawn(legacy_options(tmp.path(), events.clone()))
            .await
            .unwrap();
        translation.advance(tail).await.unwrap();
        translation.barrier().await.unwrap();
        assert_eq!(events.status().await.unwrap().translated_through, tail);
        // Lifecycle controls can be ordered after the reserved range again.
        translation.control(ControlKind::Retire).await.unwrap();
        assert!(events.status().await.unwrap().event_tail > tail);
        let mut route = translation
            .subscribe(&serde_json::from_value(route).unwrap())
            .await
            .unwrap();
        while let Some(delivery) = route.next_batch(100).await.unwrap() {
            delivery.into_completed().await.ok().unwrap();
        }
        assert!(events.complete().await.unwrap());
        translation.shutdown().await;
    }

    #[tokio::test]
    async fn a_delivered_session_migrated_from_main_is_complete() {
        let tmp = tempfile::tempdir().unwrap();
        let path = crate::journal::source_journal_path(tmp.path(), "debug", "s");
        let event = serde_json::json!({"source":"debug","session_id":"s","event":"tool",
            "ts_ms":1,"payload":{},"route":{}});
        let bytes = legacy_line(&event);
        tokio::fs::create_dir_all(path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&path, &bytes).await.unwrap();
        // Main translated and delivered the journal's only event.
        let db = crate::collections::inspect::Inspector::session(tmp.path(), "debug", "s").unwrap();
        db.add_head(&SessionRoute::default()).unwrap();
        db.set_translated(bytes.len() as u64).unwrap();
        drop(db);
        let sessions = crate::collections::SessionStorage::all(tmp.path())
            .await
            .unwrap();
        let session = SessionStorage::at(&sessions[0]).await.unwrap();
        // The imported input only rebuilds translator state if the session
        // resumes; it does not keep a delivered session from collection.
        assert!(session.complete().await.unwrap());
    }

    struct BlockedTranslator {
        entered: Arc<Notify>,
        release: std::sync::mpsc::Receiver<()>,
    }
    impl BlockedTranslator {
        fn block(&self) {
            self.entered.notify_one();
            self.release
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
        }
    }
    impl crate::translate::TranslatorState for BlockedTranslator {
        fn save_state(&self) -> anyhow::Result<Box<crate::translate::RawValue>> {
            Ok(serde_json::value::to_raw_value(&())?)
        }
        fn restore_state(&mut self, _: &crate::translate::RawValue) -> anyhow::Result<()> {
            Ok(())
        }
    }
    impl AgentTranslator for BlockedTranslator {
        fn handle(
            &mut self,
            _: &crate::wire::Envelope,
            _: &SessionCtx,
        ) -> anyhow::Result<Vec<SpanOp>> {
            self.block();
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn synchronous_replay_does_not_block_capture_or_chase_new_events() {
        let f = SourceFixture::new("debug").await;
        let event = streams::native_streams().pop().unwrap().1.remove(0);
        let through = f.write(&event, false).await;
        let mut later = event.clone();
        later.ts_ms += 1;
        let mut producer = Producer::open(f.options.clone()).await.unwrap();
        let entered = Arc::new(Notify::new());
        let (release, receiver) = std::sync::mpsc::channel();
        producer.translator = Some(Box::new(BlockedTranslator {
            entered: entered.clone(),
            release: receiver,
        }));
        let started = std::time::Instant::now();
        let work = tokio::spawn(async move {
            let result = producer.advance(through).await;
            (producer, result)
        });
        entered.notified().await;
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(1), f.write(&later, true))
                .await
                .unwrap()
                > through
        );
        assert!(
            !work.is_finished(),
            "capture must complete before replay is released"
        );
        release.send(()).unwrap();
        let (producer, result) = work.await.unwrap();
        result.unwrap();
        assert_eq!(
            producer
                .options
                .storage
                .status()
                .await
                .unwrap()
                .translated_through,
            through
        );
        f.source.shutdown().await;
    }

    #[tokio::test]
    async fn translation_stays_running_until_the_last_route_finishes_draining() {
        let f = SourceFixture::new("debug").await;
        let translation = &f.source;
        translation.routes.lock().active = 2;
        assert!(!translation.begin_route_shutdown());
        assert!(translation.begin_route_shutdown());
        translation.finish_route_shutdown().await;
        assert_eq!(translation.barrier().await.unwrap(), 0);
        translation.finish_route_shutdown().await;
        assert!(translation.barrier().await.is_err());
    }

    #[tokio::test]
    async fn recreated_observer_restores_a_staged_session_root() {
        let f = SourceFixture::new("debug").await;
        let translation = &f.source;
        let correlation = &f.options.correlation;
        let mut roots = Roots::default();
        roots
            .process(&vec![
                SpanOp::Insert(SpanRow {
                    span_id: "root".into(),
                    root_span_id: "root".into(),
                    metadata: Some(serde_json::json!({"_bt_defer_root":true})),
                    ..Default::default()
                }),
                SpanOp::Merge(SpanRow {
                    span_id: "root".into(),
                    end_ms: Some(1),
                    ..Default::default()
                }),
            ])
            .await;
        translation
            .storage
            .commit_translation(Translated {
                input: 10,
                observation: false,
                ops: Vec::new(),
                roots: roots.pending().clone(),
                state: None,
            })
            .await
            .unwrap();
        let route = SessionRoute::default();
        let observer = Observation {
            key: "observer".into(),
            config: route.with_auth(crate::wire::BackendAuth {
                token: "test".into(),
                api_url: None,
                app_url: None,
                org_name: Some("org".into()),
                org_id: None,
            }),
            route,
        };
        for _ in 0..2 {
            translation.observe(observer.clone()).await.unwrap();
            translation.barrier().await.unwrap();
            // A retired producer's defensive terminal update must not close
            // the newly restored session fallback.
            assert!(
                correlation.active_parent_snapshot(&observer.key).is_some(),
                "staged root must restore the session fallback"
            );
            translation.unobserve(observer.key.clone()).await;
            correlation.remove_session(&observer.key);
        }
        translation.shutdown().await;
    }

    #[tokio::test]
    async fn routing_resume_does_not_read_or_translate_the_committed_event_prefix() {
        let tmp = tempfile::tempdir().unwrap();
        let source = "debug";
        let session = "stored";
        let events = SessionStorage::open(tmp.path(), source, session)
            .await
            .unwrap();
        let input = events
            .append(
                &serde_json::from_value::<crate::wire::Envelope>(serde_json::json!({
                    "source": source, "session_id": session, "event": "native",
                    "ts_ms": 1, "payload": {}
                }))
                .unwrap(),
                None,
            )
            .await
            .unwrap()
            .unwrap()
            .through;
        // Any translation replay of this record would fail immediately.
        Inspector::session(tmp.path(), source, session)
            .unwrap()
            .corrupt_events(0, input)
            .unwrap();
        let tail = events
            .translated(
                input,
                vec![SpanOp::Insert(SpanRow {
                    span_id: "durable".into(),
                    root_span_id: "durable".into(),
                    name: "already translated".into(),
                    ..SpanRow::default()
                })],
            )
            .await
            .unwrap();
        let translation = Translation::spawn(TranslationOptions {
            source: source.into(),
            session_id: session.into(),
            namespace: crate::ids::session_namespace(source, session),
            version: "test".into(),
            data_dir: tmp.path().into(),
            storage: events,
            input: SourceInput::default(),
            registry: Arc::new(Registry::default_agents()),
            correlation: Arc::new(crate::correlation::CorrelationRegistry::default()),
            correlation_changed: Arc::new(Notify::new()),
        })
        .await
        .unwrap();
        translation.advance(input).await.unwrap();
        assert_eq!(translation.barrier().await.unwrap(), tail);
        assert_eq!(translation.progress.pending(), 0);
        assert!(translation.error.lock().is_none());
        let mut route = translation
            .subscribe(&SessionRoute::default())
            .await
            .unwrap();
        let delivery = InputPort::receive(&mut route).await.unwrap().unwrap();
        let (SpanOp::Insert(row) | SpanOp::Merge(row)) = &delivery.value()[0];
        assert_eq!(row.name, "already translated");
        delivery.into_completed().await.ok().unwrap();
        route.rewind().await.unwrap();
        assert_eq!(route.completed_position(), tail);
    }
    struct CountedTranslation(Arc<AtomicU64>);
    impl crate::translate::TranslatorState for CountedTranslation {
        fn save_state(&self) -> anyhow::Result<Box<crate::translate::RawValue>> {
            Ok(serde_json::value::to_raw_value(&())?)
        }
        fn restore_state(&mut self, _: &crate::translate::RawValue) -> anyhow::Result<()> {
            Ok(())
        }
    }
    impl AgentTranslator for CountedTranslation {
        fn handle(
            &mut self,
            _: &crate::wire::Envelope,
            _: &SessionCtx,
        ) -> anyhow::Result<Vec<SpanOp>> {
            panic!("publication retry must not translate the event again")
        }
        fn drain_pending(&mut self, _: &SessionCtx) -> anyhow::Result<Option<Vec<SpanOp>>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(None)
        }
    }
    #[tokio::test]
    async fn failed_append_and_commit_retain_the_built_chunk() {
        let f = SourceFixture::new("debug").await;
        f.source.shutdown().await;
        let mut producer = Producer::open(f.options.clone()).await.unwrap();
        let journal = producer.options.storage.clone();
        let db = f.db();
        let drains = Arc::new(AtomicU64::new(0));
        producer.translator = Some(Box::new(CountedTranslation(drains.clone())));
        producer.publication = Some(Publication {
            input: 10,
            observation: true,
            capture: None,
            ops: Some(vec![
                SpanOp::Insert(SpanRow {
                    span_id: "unused-root".into(),
                    metadata: Some(serde_json::json!({"_bt_defer_root": true})),
                    ..Default::default()
                }),
                SpanOp::Insert(SpanRow {
                    span_id: "built".into(),
                    ..Default::default()
                }),
            ]),
            ..Default::default()
        });
        // A failed handoff publishes nothing and keeps the built output.
        db.inject(Fault::InsertOps).unwrap();
        assert!(producer.publish().await.is_err());
        assert_eq!(drains.load(Ordering::Relaxed), 1);
        assert_eq!(journal.status().await.unwrap().translated_through, 0);
        assert_eq!(journal.status().await.unwrap().op_tail, 0);
        db.clear(Fault::InsertOps).unwrap();
        db.inject(Fault::Handoff).unwrap();
        assert!(producer.publish().await.is_err());
        assert_eq!(journal.status().await.unwrap().op_tail, 0);
        db.clear(Fault::Handoff).unwrap();
        producer.publish().await.unwrap();
        assert_eq!(drains.load(Ordering::Relaxed), 1);
        assert_eq!(journal.status().await.unwrap().translated_through, 10);
        assert_eq!(journal.status().await.unwrap().op_tail, 1);
        let roots = journal.root_candidates().await.unwrap();
        assert_eq!(
            roots["unused-root"].len(),
            1,
            "a local retry must not stage the root twice"
        );
    }

    /// A Claude session whose `Stop` catches up every LLM call of the turn,
    /// one `drain_pending` chunk per call.
    fn claude_tool_turn(root: &std::path::Path, tools: usize) -> Vec<crate::wire::Envelope> {
        use serde_json::json;
        let transcript = root.join("claude-tools.jsonl");
        let mut contents = Vec::new();
        let stamp = "2026-01-01T00:00:00Z";
        let mut hook =
            |ts: i64, name: &str, extra: serde_json::Value, records: &[serde_json::Value]| {
                for record in records {
                    contents.extend_from_slice(record.to_string().as_bytes());
                    contents.push(b'\n');
                }
                std::fs::write(&transcript, &contents).unwrap();
                let mut payload = json!({
                    "cwd": "/workspace/demo",
                    "transcript_path": transcript,
                    "_bt_claude_transcript_mirrors": {
                        transcript.to_string_lossy().to_string():
                            {"mirror": transcript, "through": contents.len()}
                    }
                });
                for (key, value) in extra.as_object().unwrap() {
                    payload[key] = value.clone();
                }
                crate::wire::Envelope {
                    source: "claude-code".into(),
                    session_id: "checkpoint".into(),
                    event: name.into(),
                    ts_ms: 1_767_225_600_000 + ts,
                    payload,
                    source_version: None,
                    plugin_version: None,
                    managed_run_id: None,
                    capture: None,
                    route: None,
                    config: None,
                }
            };
        let mut events = vec![
            hook(0, "SessionStart", json!({}), &[]),
            hook(
                1,
                "UserPromptSubmit",
                json!({"prompt": "go"}),
                &[json!({"type":"user","uuid":"u","timestamp":stamp,
                    "message":{"role":"user","content":"go"}})],
            ),
        ];
        let mut records = Vec::new();
        for tool in 0..tools {
            let id = format!("tool-{tool}");
            let input = json!({"command": format!("cat {tool}")});
            records.push(
                json!({"type":"assistant","uuid":format!("a-{id}"),"timestamp":stamp,
                "message":{"id":format!("m-{id}"),"model":"claude-test","role":"assistant",
                    "content":[{"type":"tool_use","id":id,"name":"Bash","input":input}],
                    "usage":{"input_tokens":1,"output_tokens":1}}}),
            );
            records.push(
                json!({"type":"user","uuid":format!("r-{id}"),"timestamp":stamp,
                "message":{"role":"user","content":[{"type":"tool_result","tool_use_id":id,
                    "content":format!("{id} {}", "r".repeat(2048))}]}}),
            );
        }
        records.push(
            json!({"type":"assistant","uuid":"a-final","timestamp":stamp,
            "message":{"id":"m-final","model":"claude-test","role":"assistant",
                "content":[{"type":"text","text":"done"}],
                "usage":{"input_tokens":1,"output_tokens":1}}}),
        );
        events.push(hook(2, "Stop", json!({}), &records));
        events.push(hook(3, "SessionEnd", json!({}), &[]));
        events
    }

    /// Stored ops with the row fields wire JSON omits but delivery needs.
    async fn stored_values(storage: &SessionStorage) -> Vec<serde_json::Value> {
        storage
            .stored()
            .await
            .iter()
            .map(|op| {
                serde_json::json!({
                    "op": op,
                    "sink": crate::translate::SinkFields::of(op.row()),
                })
            })
            .collect()
    }

    #[tokio::test]
    async fn large_output_is_handed_over_in_parts_and_resumes_mid_drain() {
        // The uninterrupted run hands each input over whole.
        let whole = SourceFixture::new("claude-code").await;
        whole.source.shutdown().await;
        let events = claude_tool_turn(&whole.options.data_dir, 12);
        let mut through = 0;
        for event in &events {
            through = whole.write(event, false).await;
        }
        let mut producer = Producer::open(whole.options.clone()).await.unwrap();
        producer.advance(through).await.unwrap();
        let expected = stored_values(&whole.options.storage).await;
        assert!(expected.len() > 12, "the turn emits one LLM span per call");
        assert!(
            whole
                .options
                .storage
                .stored()
                .await
                .iter()
                .any(|op| op.row().turn_span_id.is_some() || op.row().is_turn),
            "the comparison covers delivery-only fields"
        );
        drop(producer);

        // With a minimal budget every chunk is handed over as it is produced.
        let parts = SourceFixture::new("claude-code").await;
        parts.source.shutdown().await;
        let events = claude_tool_turn(&parts.options.data_dir, 12);
        let mut boundaries = Vec::new();
        for event in &events {
            boundaries.push(parts.write(event, false).await);
        }
        let before_stop = boundaries[1];
        let mut producer = Producer::open(parts.options.clone()).await.unwrap();
        producer.handoff_budget = 1;
        producer.advance(before_stop).await.unwrap();
        let storage = parts.options.storage.clone();
        let handed = storage.status().await.unwrap().op_tail;
        // Fail a handoff partway through the Stop's catch-up, then drop the
        // producer as a crashed daemon would.
        let db_path = crate::collections::inspect::session_path(
            &parts.options.data_dir,
            &parts.options.source,
            &parts.options.session_id,
        );
        let raw = rusqlite::Connection::open(&db_path).unwrap();
        raw.execute_batch(&format!(
            "CREATE TRIGGER halt BEFORE INSERT ON ops WHEN (SELECT count(*) FROM ops)>={}
             BEGIN SELECT RAISE(FAIL,'halt'); END;",
            handed + 4
        ))
        .unwrap();
        assert!(producer.advance(boundaries[2]).await.is_err());
        drop(producer);
        let status = storage.status().await.unwrap();
        assert_eq!(status.translated_through, before_stop, "Stop is incomplete");
        assert!(status.op_tail > handed, "earlier parts were handed over");
        assert!(storage.drain().await.unwrap().is_some());
        raw.execute_batch("DROP TRIGGER halt").unwrap();

        // A new producer resumes the Stop from its saved drain.
        let mut producer = Producer::open(parts.options.clone()).await.unwrap();
        producer.handoff_budget = 1;
        producer.advance(*boundaries.last().unwrap()).await.unwrap();
        assert!(storage.drain().await.unwrap().is_none());
        assert_eq!(
            storage.status().await.unwrap().translated_through,
            *boundaries.last().unwrap()
        );
        assert_eq!(stored_values(&storage).await, expected);
    }

    #[tokio::test]
    async fn resumed_retirement_commits_the_continuation_saved_before_it() {
        // Leave the turn open so retirement has terminal updates to publish.
        let run = |halt: bool| async move {
            let f = SourceFixture::new("claude-code").await;
            f.source.shutdown().await;
            let mut events = claude_tool_turn(&f.options.data_dir, 8);
            events.retain(|event| event.event != "SessionEnd");
            let stop = events
                .iter()
                .position(|event| event.event == "Stop")
                .unwrap();
            // Let Claude see the transcript without closing the turn.
            events[stop].event = "PostToolUse".into();
            let mut through = 0;
            for event in &events {
                through = f.write(event, false).await;
            }
            let mut producer = Producer::open(f.options.clone()).await.unwrap();
            producer.advance(through).await.unwrap();
            let storage = f.options.storage.clone();
            if halt {
                // Publish retirement's output before committing its continuation.
                // Fail that commit independently of how many ops retirement emits.
                producer.handoff_budget = 1;
                let handed = storage.status().await.unwrap().op_tail;
                let db = f.db();
                db.inject(Fault::Handoff).unwrap();
                assert!(producer.control(ControlKind::Retire).await.is_err());
                drop(producer);
                let status = storage.status().await.unwrap();
                assert!(status.op_tail > handed);
                assert_eq!(status.translated_through, through);
                let drain = storage
                    .drain()
                    .await
                    .unwrap()
                    .expect("retirement has a saved drain awaiting commit");
                let drain: Drain = serde_json::from_slice(&drain).unwrap();
                let expected = drain.after.expect("retirement saved its continuation");
                db.clear(Fault::Handoff).unwrap();
                producer = Producer::open(f.options.clone()).await.unwrap();
                producer.advance(status.event_tail).await.unwrap();
                assert_eq!(
                    storage.continuation().await.unwrap().unwrap(),
                    expected.get().as_bytes(),
                    "recovery commits the continuation saved before retirement's output"
                );
            } else {
                producer.control(ControlKind::Retire).await.unwrap();
            }
            assert!(storage.drain().await.unwrap().is_none());
            stored_values(&storage).await
        };
        let expected = run(false).await;
        let resumed = run(true).await;
        assert_eq!(resumed, expected);
    }
}
