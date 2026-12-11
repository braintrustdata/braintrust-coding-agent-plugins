//! The daemon: owns the session map + shared deps, binds the UDS listener,
//! serves JSON-RPC connections, and shuts down gracefully (idle timeout,
//! `daemon.shutdown`, or SIGINT/SIGTERM).

mod auth;
mod claude_transcripts;
mod correlation_store;
mod ingress;
mod maintenance;
mod managed_run;
mod recovery;
mod rpc;
mod sessions;

pub(crate) use auth::resolve_route_auth;
use claude_transcripts::*;
pub(crate) use correlation_store::persist_active_parent_snapshot;
use correlation_store::*;
use ingress::*;
use maintenance::*;
use recovery::*;
use rpc::*;
use sessions::*;

use crate::collections::{EventRecord, SessionStorage};
use crate::dispatch::{hydrate_transcript_reference, Session, SessionOptions};
use crate::journal;
use crate::sink::{BraintrustSinkConfig, BraintrustSinkFactory, DebugSinkFactory, SinkFactory};
use crate::translate::Registry;
use crate::transport::{self, Listener, ServerStream};
use crate::wire::{
    error_code, method, AuthDiagnoseParams, AuthDiagnoseResult, Capabilities, ClientInfo, Envelope,
    EventLogResult, FlushParams, FlushResult, InitializeParams, InitializeResult,
    ManagedRunFlushParams, Message, Request, Response, RpcError, SessionStatus, ShutdownResult,
    StatusParams, StatusResult, PROTOCOL_VERSION,
};
use crate::wire::{AuthSelection, BackendAuth, SessionRoute};
use crate::{paths, ServeArgs};
use async_trait::async_trait;
// Bookkeeping locks use the same non-poisoning policy as our Tokio locks.
// Critical sections mutate internal state and never invoke translators or sinks;
// recoverable failures are handled outside the guard through Result.
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot, Notify};

/// Injected dependencies for `serve`, so `bt` / tests can supply a sink
/// factory (Braintrust in production, debug in tests) and a version string.
pub struct ServeOptions {
    pub version: String,
    pub translators: Arc<Registry>,
    pub sink_factory: Arc<dyn SinkFactory>,
    /// Host-owned access to Braintrust profiles, OAuth, and keychains. The
    /// daemon owns lease timing and session routing; the embedding `bt`
    /// process owns the credential store implementation.
    pub auth_provider: Option<Arc<dyn AuthProvider>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthResolveReason {
    Initial,
    Expiring,
    Unauthorized,
}

/// A live credential lease. Only the canonical non-secret selection is
/// observable; the backend credential remains in daemon memory and is never
/// journaled.
#[derive(Debug, Clone)]
pub struct AuthLease {
    pub selection: AuthSelection,
    pub auth: BackendAuth,
    /// Epoch milliseconds. `None` is appropriate for non-expiring API keys.
    pub expires_at_ms: Option<i64>,
}

// `async_trait` marks its boxed futures as `must_use`; Clippy 1.99 flags that
// generated annotation as redundant on async trait methods.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait AuthProvider: Send + Sync {
    /// Resolve without prompting. On refresh, `selection` is the canonical
    /// source returned by the initial lease, keeping an active session pinned
    /// even if the user's default profile or environment changes.
    async fn resolve(
        &self,
        selection: &AuthSelection,
        reason: AuthResolveReason,
    ) -> anyhow::Result<AuthLease>;
}

#[derive(Clone)]
struct SessionAuthState {
    route: SessionRoute,
    lease: AuthLease,
}

type StorageSlot = Arc<tokio::sync::OnceCell<SessionStorage>>;

pub struct Daemon {
    version: String,
    data_dir: PathBuf,
    /// How long undelivered and idle state is kept on disk.
    retention: Duration,
    system_policy: tokio::sync::watch::Receiver<crate::system_trace_config::Policy>,
    translators: Arc<Registry>,
    sink_factory: Arc<dyn SinkFactory>,
    auth_provider: Option<Arc<dyn AuthProvider>>,
    session_auth: Arc<tokio::sync::Mutex<HashMap<DeliveryKey, SessionAuthState>>>,
    route_aliases: Mutex<HashMap<DeliveryKey, DeliveryKey>>,
    /// Serializes only capture-side journal appends for a source session.
    session_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Serializes daemon-side routing and actor creation independently of
    /// capture, which must never inherit actor or sink backpressure.
    dispatch_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Open session storage by source-session namespace.
    open_storage: Mutex<HashMap<String, StorageSlot>>,
    source_inputs: Mutex<HashMap<String, crate::pipeline::input::SourceInput>>,
    claude_transcripts: Mutex<HashMap<DeliveryKey, ClaudeTranscriptObservation>>,
    managed_run_sessions: Mutex<HashMap<String, HashSet<DeliveryKey>>>,
    auth_errors: Mutex<HashMap<DeliveryKey, (String, String)>>,
    sessions: Mutex<HashMap<DeliveryKey, Arc<Session>>>,
    translations: Mutex<HashMap<String, Arc<crate::pipeline::translation::Translation>>>,
    translation_init: tokio::sync::Mutex<()>,
    correlation: Arc<crate::correlation::CorrelationRegistry>,
    automatic_links: Mutex<HashMap<String, SessionRoute>>,
    standalone_links: Mutex<HashSet<String>>,
    pending_sessions: Mutex<HashMap<String, PendingSession>>,
    pending_reconcile_lock: tokio::sync::Mutex<()>,
    correlation_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    correlation_changed: Arc<Notify>,
    ingress_tx: mpsc::Sender<IngressMsg>,
    /// Earliest live append during startup, keyed by source journal path.
    /// Recovery must not absorb queued live events into its historical head.
    startup_cutoffs: Mutex<Option<HashMap<String, u64>>>,
    capture_buffer: Mutex<CaptureBuffer>,
    started: Instant,
    last_activity: Mutex<Instant>,
    /// Fences live ingress at the start of drain and waits for durable capture
    /// acknowledgements before releasing the endpoint to a replacement.
    capture_gate: tokio::sync::RwLock<()>,
    quiescing: AtomicBool,
    drained: tokio::sync::Mutex<bool>,
    shutting_down: AtomicBool,
    shutdown: Notify,
}

impl Daemon {
    #[cfg(test)]
    fn new(opts: ServeOptions, data_dir: PathBuf) -> Arc<Self> {
        Self::new_with_startup(
            opts,
            data_dir,
            None,
            maintenance::RETENTION,
            crate::system_trace_config::fixed(Vec::new()),
        )
    }

    fn new_with_startup(
        opts: ServeOptions,
        data_dir: PathBuf,
        startup: Option<oneshot::Receiver<()>>,
        retention: Duration,
        system_policy: tokio::sync::watch::Receiver<crate::system_trace_config::Policy>,
    ) -> Arc<Self> {
        let (ingress_tx, ingress_rx) = mpsc::channel(INGRESS_QUEUE_CAPACITY);
        let startup_cutoffs = startup.as_ref().map(|_| HashMap::new());
        let daemon = Arc::new(Daemon {
            version: opts.version,
            data_dir,
            retention,
            system_policy,
            translators: opts.translators,
            sink_factory: opts.sink_factory,
            auth_provider: opts.auth_provider,
            session_auth: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            route_aliases: Mutex::new(HashMap::new()),
            session_locks: Mutex::new(HashMap::new()),
            dispatch_locks: Mutex::new(HashMap::new()),
            open_storage: Mutex::new(HashMap::new()),
            source_inputs: Mutex::new(HashMap::new()),
            claude_transcripts: Mutex::new(HashMap::new()),
            managed_run_sessions: Mutex::new(HashMap::new()),
            auth_errors: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            translations: Mutex::new(HashMap::new()),
            translation_init: tokio::sync::Mutex::new(()),
            correlation: Arc::new(crate::correlation::CorrelationRegistry::default()),
            automatic_links: Mutex::new(HashMap::new()),
            standalone_links: Mutex::new(HashSet::new()),
            pending_sessions: Mutex::new(HashMap::new()),
            pending_reconcile_lock: tokio::sync::Mutex::new(()),
            correlation_locks: Mutex::new(HashMap::new()),
            correlation_changed: Arc::new(Notify::new()),
            ingress_tx,
            startup_cutoffs: Mutex::new(startup_cutoffs),
            capture_buffer: Mutex::new(CaptureBuffer::default()),
            started: Instant::now(),
            last_activity: Mutex::new(Instant::now()),
            capture_gate: tokio::sync::RwLock::new(()),
            quiescing: AtomicBool::new(false),
            drained: tokio::sync::Mutex::new(false),
            shutting_down: AtomicBool::new(false),
            shutdown: Notify::new(),
        });
        spawn_ingress_worker(daemon.clone(), ingress_rx, startup);
        daemon
    }

    fn touch(&self) {
        *self.last_activity.lock() = Instant::now();
    }

    /// Unresolved work keeps automatic recovery alive.
    fn total_queued(&self) -> u64 {
        let dispatched: u64 = self.sessions.lock().values().map(|s| s.pending()).sum();
        dispatched.saturating_add(
            self.pending_sessions
                .lock()
                .values()
                .map(|state| state.events.len() as u64)
                .sum(),
        )
    }

    fn trigger_shutdown(&self) {
        self.quiescing.store(true, Ordering::SeqCst);
        self.shutting_down.store(true, Ordering::SeqCst);
        self.shutdown.notify_waiters();
    }

    fn begin_quiesce(&self) -> bool {
        !self.quiescing.swap(true, Ordering::SeqCst)
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

/// Bind the socket (handling a stale/rival socket), serve until shutdown, then
/// drain sessions and remove the socket.
pub async fn run(args: ServeArgs, opts: ServeOptions) -> anyhow::Result<()> {
    let policy_path = crate::system_trace_config::path()?;
    let mut system_policy = crate::system_trace_config::watch(policy_path);
    while matches!(
        *system_policy.borrow_and_update(),
        crate::system_trace_config::Policy::Starting
    ) {
        system_policy.changed().await.map_err(|_| {
            anyhow::anyhow!("system tracing configuration watch stopped during startup")
        })?;
    }
    let socket = paths::socket_path(args.socket.as_deref());
    let data_dir = paths::data_dir(args.data_dir.as_deref());
    paths::ensure_private_dir(&data_dir)?;
    #[cfg(unix)]
    if let Some(parent) = socket.parent() {
        paths::ensure_private_dir(parent)?;
    }

    #[cfg(unix)]
    let Some(ownership) = transport::wait_for_endpoint_lock(&socket).await?
    else {
        tracing::info!("another daemon owns {}; exiting", socket.display());
        return Ok(());
    };
    let listener = match transport::claim(&socket, || probe_alive(&socket)).await? {
        Some(l) => l,
        None => {
            tracing::info!(
                "another daemon is already serving {}; exiting",
                socket.display()
            );
            return Ok(());
        }
    };
    tracing::info!(socket = %socket.display(), "bt-daemon listening");

    let (ready, startup) = oneshot::channel();
    let retention = args.retention();
    let daemon = Daemon::new_with_startup(opts, data_dir, Some(startup), retention, system_policy);
    let idle_timeout = Duration::from_secs(args.idle_timeout_secs);
    let session_idle_timeout = Duration::from_secs(args.session_idle_timeout_secs);
    let recovery_daemon = daemon.clone();
    let recovery = tokio::spawn(async move {
        restore_active_parent_snapshots(&recovery_daemon.data_dir, &recovery_daemon.correlation)
            .await;
        restore_pending_sessions(&recovery_daemon).await;
        let candidates = discover_unprocessed_journals(&recovery_daemon).await;
        *recovery_daemon.startup_cutoffs.lock() = None;
        for event in candidates {
            dispatch_ingress_event(&recovery_daemon, event).await;
        }
        recovery_daemon.settle_session_actors().await;
        let _ = retry_pending_sessions(&recovery_daemon).await;
        if let Err(error) = drain_capture_buffer(&recovery_daemon).await {
            tracing::error!(%error, "startup ingress recovery failed");
            recovery_daemon.trigger_shutdown();
            return;
        }
        let _ = ready.send(());
        if !recovery_daemon.shutting_down.load(Ordering::SeqCst) {
            spawn_pending_reconciler(recovery_daemon.clone());
            spawn_idle_watchdog(recovery_daemon.clone(), idle_timeout);
            spawn_session_reaper(recovery_daemon.clone(), session_idle_timeout);
            spawn_gc(recovery_daemon);
        }
    });

    let accept_result = accept_loop(daemon.clone(), listener).await;

    // Graceful drain regardless of why we stopped.
    daemon.trigger_shutdown();
    if let Err(error) = recovery.await {
        tracing::error!(%error, "startup recovery task failed");
    }
    drain_all(&daemon).await;
    {
        let _capture_guard = daemon.capture_gate.write().await;
        daemon.open_storage.lock().clear();
    }
    transport::cleanup(&socket);
    #[cfg(unix)]
    if let Err(error) = fs2::FileExt::unlock(&ownership) {
        tracing::warn!(%error, "daemon endpoint lock release failed");
    }
    accept_result
}

/// Run the daemon until shutdown.
pub async fn run_serve(args: ServeArgs, opts: ServeOptions) -> anyhow::Result<()> {
    run(args, opts).await
}

/// Build debug [`ServeOptions`]: the production translator registry plus a
/// debug sink writing NDJSON under `<data_dir>/spans/`.
pub fn debug_serve_options(version: impl Into<String>, data_dir: &std::path::Path) -> ServeOptions {
    ServeOptions {
        version: version.into(),
        translators: Arc::new(Registry::default_agents()),
        sink_factory: Arc::new(DebugSinkFactory {
            dir: data_dir.join("spans"),
        }),
        auth_provider: None,
    }
}

/// Build [`ServeOptions`] with the Braintrust sink. `translators` lets the
/// caller choose the translator registry (debug-only until Phase 3 adds the
/// Codex/Claude translators). Clients are built lazily per session URL, so this
/// is cheap and infallible.
pub fn braintrust_serve_options(
    version: impl Into<String>,
    sink_config: BraintrustSinkConfig,
    translators: Arc<Registry>,
) -> ServeOptions {
    ServeOptions {
        version: version.into(),
        translators,
        sink_factory: Arc::new(BraintrustSinkFactory::new(sink_config)),
        auth_provider: None,
    }
}

#[cfg(test)]
mod tests {
    use super::{client_may_shutdown, is_session_start, ClientInfo};

    #[test]
    fn antigravity_invocation_refreshes_a_resumed_conversations_process() {
        assert!(is_session_start("antigravity", "PreInvocation"));
        assert!(!is_session_start("claude-code", "PreInvocation"));
        assert!(is_session_start("claude-code", "SessionStart"));
        assert!(is_session_start("pi", "session_start"));
        assert!(is_session_start("opencode", "session.created"));
    }

    fn initialized(version: Option<&str>) -> ClientInfo {
        ClientInfo {
            source: "codex".into(),
            daemon_version: version.map(str::to_string),
            plugin_version: None,
            pid: None,
        }
    }

    #[test]
    fn legacy_initialized_clients_cannot_downgrade_the_daemon() {
        assert!(client_may_shutdown(None, "0.20.0"));
        assert!(!client_may_shutdown(Some(&initialized(None)), "0.20.0"));
        assert!(!client_may_shutdown(
            Some(&initialized(Some("0.19.3"))),
            "0.20.0"
        ));
        assert!(client_may_shutdown(
            Some(&initialized(Some("0.20.0"))),
            "0.20.0"
        ));
        assert!(client_may_shutdown(
            Some(&initialized(Some("0.21.0"))),
            "0.20.0"
        ));
    }
}
