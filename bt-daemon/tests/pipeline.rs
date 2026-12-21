#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "Integration test assertions and fixtures fail immediately on unexpected values."
)]

//! Phase 1 end-to-end: hook client → UDS → dispatch → journal → translate →
//! debug sink. Runs the daemon in-process on a temp socket (no process
//! spawning, so it's deterministic).

#![allow(
    clippy::disallowed_methods,
    reason = "Test fixtures intentionally launch raw children."
)]

#[path = "support/journal_store.rs"]
mod journal_store;

use async_trait::async_trait;
use bt_daemon::storage_inspect::{Inspector, Table};
use bt_daemon::wire::{
    AuthSelection, AuthSource, BackendAuth, Envelope, SessionConfig, SessionRoute,
};
#[cfg(all(feature = "cli", unix))]
use bt_daemon::DebugSinkFactory;
use bt_daemon::{
    debug_serve_options, flush_managed_run, flush_session, forward_envelope, run_serve, run_status,
    shutdown_daemon, source_journal_path, AuthLease, AuthProvider, AuthResolveReason, HostInfo,
    Registry, ServeArgs, ServeOptions, Sink, SinkFactory, SpanOp, StatusArgs,
};
#[cfg(all(feature = "cli", unix))]
use bt_daemon::{run_traced_with_host as run_traced, RunArgs, RunHookCommand, RunSource, SpanType};
use std::collections::{HashMap, HashSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

struct TrackingSinkFactory {
    flushes: Arc<Mutex<HashMap<String, usize>>>,
}

impl SinkFactory for TrackingSinkFactory {
    fn create(&self, session_id: &str, _source: &str) -> anyhow::Result<Box<dyn Sink>> {
        Ok(Box::new(TrackingSink {
            session_id: session_id.to_string(),
            flushes: self.flushes.clone(),
        }))
    }
}

struct TrackingSink {
    session_id: String,
    flushes: Arc<Mutex<HashMap<String, usize>>>,
}

struct SlowSink;

#[async_trait]
impl Sink for SlowSink {
    fn configure(&mut self, _config: &SessionConfig) {}
    async fn emit(&mut self, ops: &[SpanOp]) -> anyhow::Result<u64> {
        tokio::time::sleep(Duration::from_millis(500)).await;
        Ok(ops.len() as u64)
    }
    async fn flush(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
}

struct SlowSinkFactory;

impl SinkFactory for SlowSinkFactory {
    fn create(&self, _: &str, _: &str) -> anyhow::Result<Box<dyn Sink>> {
        Ok(Box::new(SlowSink))
    }
}

struct GateSinkFactory {
    blocked: Arc<std::sync::atomic::AtomicBool>,
    gate: Arc<tokio::sync::Notify>,
    emitted: Arc<std::sync::atomic::AtomicU64>,
}

struct GateSink {
    blocked: Arc<std::sync::atomic::AtomicBool>,
    gate: Arc<tokio::sync::Notify>,
    emitted: Arc<std::sync::atomic::AtomicU64>,
}

#[async_trait]
impl Sink for GateSink {
    async fn emit(&mut self, ops: &[SpanOp]) -> anyhow::Result<u64> {
        if self
            .blocked
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.gate.notified().await;
        }
        self.emitted
            .fetch_add(ops.len() as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(ops.len() as u64)
    }

    async fn flush(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
}

impl SinkFactory for GateSinkFactory {
    fn create(&self, _: &str, _: &str) -> anyhow::Result<Box<dyn Sink>> {
        Ok(Box::new(GateSink {
            blocked: self.blocked.clone(),
            gate: self.gate.clone(),
            emitted: self.emitted.clone(),
        }))
    }
}

#[async_trait]
impl Sink for TrackingSink {
    fn configure(&mut self, _config: &SessionConfig) {}

    async fn emit(&mut self, ops: &[SpanOp]) -> anyhow::Result<u64> {
        Ok(ops.len() as u64)
    }

    async fn flush(&mut self) -> anyhow::Result<()> {
        *self
            .flushes
            .lock()
            .unwrap()
            .entry(self.session_id.clone())
            .or_default() += 1;
        Ok(())
    }
}

/// One observed delivery pipeline: the resolved route configuration plus the
/// span activity delivered through it.
#[derive(Default)]
struct RouteSinkRecord {
    org: Mutex<Option<String>>,
    destination: Mutex<Option<bt_daemon::wire::TraceDestination>>,
    emitted: std::sync::atomic::AtomicU64,
    flushes: std::sync::atomic::AtomicU64,
    ops: Mutex<Vec<SpanOp>>,
}

#[derive(Default)]
struct RouteRecordingSinkFactory {
    sinks: Mutex<Vec<Arc<RouteSinkRecord>>>,
}

impl SinkFactory for RouteRecordingSinkFactory {
    fn create(&self, _session_id: &str, _source: &str) -> anyhow::Result<Box<dyn Sink>> {
        let record = Arc::new(RouteSinkRecord::default());
        self.sinks.lock().unwrap().push(record.clone());
        Ok(Box::new(RouteRecordingSink { record }))
    }
}

struct RouteRecordingSink {
    record: Arc<RouteSinkRecord>,
}

#[async_trait]
impl Sink for RouteRecordingSink {
    fn configure(&mut self, config: &SessionConfig) {
        *self.record.org.lock().unwrap() = config.auth.org_name.clone();
        *self.record.destination.lock().unwrap() = config.destination.clone();
    }

    async fn emit(&mut self, ops: &[SpanOp]) -> anyhow::Result<u64> {
        self.record.ops.lock().unwrap().extend_from_slice(ops);
        self.record
            .emitted
            .fetch_add(ops.len() as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(ops.len() as u64)
    }

    async fn flush(&mut self) -> anyhow::Result<()> {
        self.record
            .flushes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
}

/// Register a dormant route before any output exists, so completed peers cannot
/// reclaim the recovery payloads this fixture deliberately leaves unresolved.
fn seed_dormant_route(data: &Path, source: &str, session: &str, route: &SessionRoute) {
    Inspector::session(data, source, session)
        .unwrap()
        .add_head(route)
        .unwrap();
}

fn dummy_host() -> HostInfo {
    // The daemon is started in-process, so the client never spawns; serve_argv
    // is unused but must be non-empty.
    HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "test".into(),
    }
}

fn envelope(session_id: &str, event: &str, ts_ms: i64) -> Envelope {
    Envelope {
        source: "debug".into(),
        source_version: Some("0.0.0".into()),
        plugin_version: None,
        session_id: session_id.into(),
        event: event.into(),
        ts_ms,
        managed_run_id: None,
        payload: serde_json::json!({ "session_id": session_id, "hook_event_name": event, "n": ts_ms }),
        route: Some(SessionRoute {
            destination: Some(bt_daemon::wire::TraceDestination::ProjectLogs {
                project_id: None,
                project_name: Some("codex".into()),
            }),
            ..SessionRoute::default()
        }),
        config: None,
        capture: None,
    }
}

fn routed_envelope(session_id: &str, profile: &str, org: &str, event: &str) -> Envelope {
    let mut env = envelope(session_id, event, 1);
    env.route = Some(SessionRoute {
        auth: AuthSelection {
            source: AuthSource::SavedProfile,
            profile_id: None,
            profile: Some(profile.into()),
            org_name: Some(org.into()),
        },
        destination: Some(bt_daemon::wire::TraceDestination::ProjectLogs {
            project_id: None,
            project_name: Some(format!("{profile}-traces")),
        }),
        ..SessionRoute::default()
    });
    env
}

fn environment_routed_envelope(session_id: &str, org: &str, event: &str) -> Envelope {
    let mut env = envelope(session_id, event, 1);
    env.route = Some(SessionRoute {
        auth: AuthSelection {
            source: AuthSource::Environment,
            profile_id: None,
            profile: None,
            org_name: Some(org.into()),
        },
        destination: Some(bt_daemon::wire::TraceDestination::ProjectLogs {
            project_id: None,
            project_name: Some("environment-traces".into()),
        }),
        ..SessionRoute::default()
    });
    env
}

struct TestAuthProvider {
    calls: Mutex<Vec<(AuthSelection, AuthResolveReason)>>,
    fail: bool,
    first_lease_expired: bool,
}

#[async_trait]
impl AuthProvider for TestAuthProvider {
    async fn resolve(
        &self,
        selection: &AuthSelection,
        reason: AuthResolveReason,
    ) -> anyhow::Result<AuthLease> {
        let mut calls = self.calls.lock().unwrap();
        calls.push((selection.clone(), reason));
        let call_index = calls.len();
        drop(calls);
        if self.fail {
            anyhow::bail!("profile credential unavailable")
        }
        let canonical = selection.clone().canonicalized()?;
        let credential_name = canonical
            .profile
            .clone()
            .unwrap_or_else(|| "environment".into());
        Ok(AuthLease {
            selection: canonical.clone(),
            auth: BackendAuth {
                token: format!("secret-{credential_name}-{call_index}"),
                api_url: Some(format!("https://{credential_name}.example.test")),
                app_url: None,
                // Model a profile with a default organization for selections
                // that do not constrain one.
                org_name: selection
                    .org_name
                    .clone()
                    .or_else(|| Some(format!("{credential_name}-org"))),
                org_id: Some(format!("org-{credential_name}")),
            },
            expires_at_ms: (self.first_lease_expired && call_index == 1).then_some(0),
        })
    }
}

async fn start_routed_daemon(
    provider: Arc<TestAuthProvider>,
) -> (
    PathBuf,
    PathBuf,
    tokio::task::JoinHandle<()>,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir.clone()),
        idle_timeout_secs: 0,
        session_idle_timeout_secs: 0,
        retention: None,
    };
    let mut opts = debug_serve_options("test", &data_dir);
    opts.auth_provider = Some(provider);
    let handle = tokio::spawn(async move {
        let _ = run_serve(args, opts).await;
    });
    wait_for(&socket).await;
    (data_dir, socket, handle, tmp)
}

fn test_endpoint(tmp: &Path) -> PathBuf {
    #[cfg(unix)]
    {
        tmp.join("d.sock")
    }
    #[cfg(windows)]
    {
        let _ = tmp;
        PathBuf::from(format!(r"\\.\pipe\bt-daemon-test-{}", uuid::Uuid::new_v4()))
    }
}

async fn start_daemon_with(
    provider: Arc<TestAuthProvider>,
    sink_factory: Arc<RouteRecordingSinkFactory>,
) -> (
    PathBuf,
    PathBuf,
    tokio::task::JoinHandle<()>,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let handle =
        start_daemon_at_with(data_dir.clone(), socket.clone(), provider, sink_factory).await;
    (data_dir, socket, handle, tmp)
}

async fn start_daemon_at_with(
    data_dir: PathBuf,
    socket: PathBuf,
    provider: Arc<TestAuthProvider>,
    sink_factory: Arc<RouteRecordingSinkFactory>,
) -> tokio::task::JoinHandle<()> {
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir),
        idle_timeout_secs: 0,
        session_idle_timeout_secs: 0,
        retention: None,
    };
    let opts = ServeOptions {
        version: "test".to_string(),
        translators: Arc::new(Registry::default_agents()),
        sink_factory,
        auth_provider: Some(provider),
    };
    let handle = tokio::spawn(async move {
        let _ = run_serve(args, opts).await;
    });
    wait_for(&socket).await;
    handle
}

/// These fixtures contain one source partition. Read its durable progress directly.
fn pipeline_database(data_dir: &Path) -> Inspector {
    let path = std::fs::read_dir(data_dir.join("pipeline"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().and_then(|ext| ext.to_str()) == Some("sqlite"))
        .unwrap();
    Inspector::open(&path).unwrap()
}
fn head_and_tail(data_dir: &Path) -> (u64, u64) {
    let db = pipeline_database(data_dir);
    (db.heads()[0].position, db.published_tail())
}

async fn wait_for(endpoint: &Path) {
    for _ in 0..200 {
        if let Ok(Some(_)) = run_status(StatusArgs {
            socket: Some(endpoint.to_path_buf()),
            session_id: None,
        })
        .await
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("daemon never answered at: {}", endpoint.display());
}

async fn wait_until_gone(endpoint: &Path) {
    for _ in 0..1000 {
        match run_status(StatusArgs {
            socket: Some(endpoint.to_path_buf()),
            session_id: None,
        })
        .await
        {
            Ok(Some(_)) => {}
            // A Windows named pipe can still accept a client while the
            // daemon is unwinding, then close before answering initialize.
            // Either that or an unavailable endpoint means it is no longer
            // serving status requests.
            Ok(None) | Err(_) => return,
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("daemon still answered at: {}", endpoint.display());
}

/// Start an in-process daemon on a fresh temp socket/data dir. Returns
/// (data_dir, socket, serve task handle, tempdir guard).
async fn start_daemon() -> (
    PathBuf,
    PathBuf,
    tokio::task::JoinHandle<()>,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    std::fs::create_dir_all(&data_dir).unwrap();

    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir.clone()),
        idle_timeout_secs: 0, // disable the watchdog for the test
        session_idle_timeout_secs: 0,
        retention: None,
    };
    let mut opts = debug_serve_options("test", &data_dir);
    opts.auth_provider = Some(Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    }));
    let handle = tokio::spawn(async move {
        let _ = run_serve(args, opts).await;
    });
    wait_for(&socket).await;
    (data_dir, socket, handle, tmp)
}

async fn start_tracking_daemon(
    version: &str,
) -> (
    PathBuf,
    tokio::task::JoinHandle<()>,
    Arc<Mutex<HashMap<String, usize>>>,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let flushes = Arc::new(Mutex::new(HashMap::new()));
    let opts = ServeOptions {
        version: version.to_string(),
        translators: Arc::new(Registry::default_agents()),
        sink_factory: Arc::new(TrackingSinkFactory {
            flushes: flushes.clone(),
        }),
        auth_provider: Some(Arc::new(TestAuthProvider {
            calls: Mutex::new(Vec::new()),
            fail: false,
            first_lease_expired: false,
        })),
    };
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir),
        idle_timeout_secs: 0,
        session_idle_timeout_secs: 0,
        retention: None,
    };
    let handle = tokio::spawn(async move {
        let _ = run_serve(args, opts).await;
    });
    wait_for(&socket).await;
    (socket, handle, flushes, tmp)
}

async fn start_slow_daemon() -> (PathBuf, tokio::task::JoinHandle<()>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let opts = ServeOptions {
        version: "test".into(),
        translators: Arc::new(Registry::default_agents()),
        sink_factory: Arc::new(SlowSinkFactory),
        auth_provider: Some(Arc::new(TestAuthProvider {
            calls: Mutex::new(Vec::new()),
            fail: false,
            first_lease_expired: false,
        })),
    };
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir),
        idle_timeout_secs: 0,
        session_idle_timeout_secs: 0,
        retention: None,
    };
    let handle = tokio::spawn(async move {
        let _ = run_serve(args, opts).await;
    });
    wait_for(&socket).await;
    (socket, handle, tmp)
}

async fn start_gated_daemon(
    gate: Arc<tokio::sync::Notify>,
    emitted: Arc<std::sync::atomic::AtomicU64>,
) -> (
    PathBuf,
    PathBuf,
    tokio::task::JoinHandle<()>,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let opts = ServeOptions {
        version: "test".into(),
        translators: Arc::new(Registry::default_agents()),
        sink_factory: Arc::new(GateSinkFactory {
            blocked: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            gate,
            emitted,
        }),
        auth_provider: Some(Arc::new(TestAuthProvider {
            calls: Mutex::new(Vec::new()),
            fail: false,
            first_lease_expired: false,
        })),
    };
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir.clone()),
        idle_timeout_secs: 0,
        session_idle_timeout_secs: 0,
        retention: None,
    };
    let handle = tokio::spawn(async move {
        let _ = run_serve(args, opts).await;
    });
    wait_for(&socket).await;
    (data_dir, socket, handle, tmp)
}

async fn start_daemon_at(data_dir: PathBuf, socket: PathBuf) -> tokio::task::JoinHandle<()> {
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir.clone()),
        idle_timeout_secs: 0,
        session_idle_timeout_secs: 0,
        retention: None,
    };
    let mut opts = debug_serve_options("test", &data_dir);
    opts.auth_provider = Some(Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    }));
    let handle = tokio::spawn(async move {
        let _ = run_serve(args, opts).await;
    });
    wait_for(&socket).await;
    handle
}

async fn shutdown(socket: &Path) {
    shutdown_daemon(socket).await.unwrap();
}

/// A failed flush consumes its batch, just like checked SDK delivery. An empty
/// subsequent flush must not acknowledge that lost batch's source events.
#[tokio::test]
async fn rejected_flush_retries_the_span_journal_before_checkpointing() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct RejectOnce {
        flushes: AtomicUsize,
        emitted: AtomicUsize,
        replay_started: tokio::sync::Notify,
        allow_replay: tokio::sync::Notify,
    }
    struct RejectOnceSink(Arc<RejectOnce>);
    struct RejectOnceFactory(Arc<RejectOnce>);
    impl SinkFactory for RejectOnceFactory {
        fn create(&self, _: &str, _: &str) -> anyhow::Result<Box<dyn Sink>> {
            Ok(Box::new(RejectOnceSink(self.0.clone())))
        }
    }
    #[async_trait]
    impl Sink for RejectOnceSink {
        async fn emit(&mut self, ops: &[SpanOp]) -> anyhow::Result<u64> {
            self.0.emitted.fetch_add(ops.len(), Ordering::SeqCst);
            Ok(ops.len() as u64)
        }
        async fn flush(&mut self) -> anyhow::Result<()> {
            match self.0.flushes.fetch_add(1, Ordering::SeqCst) {
                0 => anyhow::bail!("backend rejected and consumed the batch"),
                1 => {
                    self.0.replay_started.notify_one();
                    self.0.allow_replay.notified().await;
                }
                _ => {}
            }
            Ok(())
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let sink = Arc::new(RejectOnce::default());
    let start = || {
        let args = ServeArgs {
            socket: Some(socket.clone()),
            data_dir: Some(data_dir.clone()),
            idle_timeout_secs: 0,
            session_idle_timeout_secs: 0,
            retention: None,
        };
        let opts = ServeOptions {
            version: "test".into(),
            translators: Arc::new(Registry::default_agents()),
            sink_factory: Arc::new(RejectOnceFactory(sink.clone())),
            auth_provider: Some(Arc::new(TestAuthProvider {
                calls: Mutex::new(Vec::new()),
                fail: false,
                first_lease_expired: false,
            })),
        };
        tokio::spawn(async move { run_serve(args, opts).await.unwrap() })
    };
    let handle = start();
    wait_for(&socket).await;
    let session = "rejected-flush";
    forward_envelope(
        &envelope(session, "SessionStart", 1),
        &socket,
        &dummy_host(),
        false,
    )
    .await
    .unwrap();
    // The first flush can complete after recovery has already retried.
    // Hold the retry so we can inspect progress while the batch is pending.
    let (first_flush, ()) = tokio::join!(flush_session(session, &socket, 5_000), async {
        tokio::time::timeout(Duration::from_secs(5), sink.replay_started.notified())
            .await
            .expect("the rejected batch must be resubmitted");
        let (head, tail) = head_and_tail(&data_dir);
        assert!(head < tail, "rejected rows must remain pending");
        sink.allow_replay.notify_one();
    });
    first_flush.unwrap();
    forward_envelope(&envelope(session, "Stop", 2), &socket, &dummy_host(), false)
        .await
        .unwrap();
    flush_session(session, &socket, 5_000).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (head, tail) = head_and_tail(&data_dir);
            if head == tail && tail > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        sink.emitted.load(Ordering::SeqCst) >= 5,
        "rejected initial rows must be resubmitted"
    );
    shutdown(&socket).await;
    handle.await.unwrap();

    assert!(journal_store::pending(&data_dir, "debug", session).is_empty());
    assert!(journal_store::checkpoint(&data_dir, "debug", session).is_some());
    assert!(sink.flushes.load(Ordering::SeqCst) > 1);
    let emitted_before_restart = sink.emitted.load(Ordering::SeqCst);

    let handle = start();
    wait_for(&socket).await;
    flush_session(session, &socket, 5_000).await.unwrap();
    assert_eq!(sink.emitted.load(Ordering::SeqCst), emitted_before_restart);
    let (head, tail) = head_and_tail(&data_dir);
    assert!(tail > 0);
    assert_eq!(
        head, tail,
        "automatic retry completed the durable subscription before restart"
    );
    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn routed_sessions_resolve_multiple_profiles_without_journaling_credentials() {
    let provider = Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    });
    let (data_dir, socket, handle, _tmp) = start_routed_daemon(provider.clone()).await;
    let host = dummy_host();

    for (session, profile, org) in [
        ("work-session", "work", "work-org"),
        ("personal-session", "personal", "personal-org"),
    ] {
        forward_envelope(
            &routed_envelope(session, profile, org, "SessionStart"),
            &socket,
            &host,
            false,
        )
        .await
        .unwrap();
        flush_session(session, &socket, 5000).await.unwrap();
    }

    let calls = provider.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0.profile.as_deref(), Some("work"));
    assert_eq!(calls[0].0.org_name.as_deref(), Some("work-org"));
    assert_eq!(calls[0].1, AuthResolveReason::Initial);
    assert_eq!(calls[1].0.profile.as_deref(), Some("personal"));
    assert_eq!(calls[1].0.org_name.as_deref(), Some("personal-org"));
    assert_eq!(calls[1].1, AuthResolveReason::Initial);

    for session in ["work-session", "personal-session"] {
        let journal = journal_store::identity(&data_dir, "debug", session).to_string();
        assert!(journal.contains("\"route\""));
        assert!(!journal.contains("secret-"));
        assert!(!journal.contains("token_sha256_prefix"));
        assert!(!journal.contains("\"config\""));
    }

    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn environment_routes_remain_environment_auth_without_journaling_credentials() {
    let provider = Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    });
    let (data_dir, socket, handle, _tmp) = start_routed_daemon(provider.clone()).await;
    let host = dummy_host();

    forward_envelope(
        &environment_routed_envelope("environment-session", "env-org", "SessionStart"),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    flush_session("environment-session", &socket, 5000)
        .await
        .unwrap();

    let calls = provider.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0.source, AuthSource::Environment);
    assert_eq!(calls[0].0.profile, None);
    assert_eq!(calls[0].0.org_name.as_deref(), Some("env-org"));

    let journal = journal_store::identity(&data_dir, "debug", "environment-session").to_string();
    assert!(journal.contains(r#""source":"environment""#));
    assert!(!journal.contains("secret-environment"));

    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn expiring_profile_lease_is_refreshed_for_the_pinned_profile() {
    let provider = Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: true,
    });
    let (_data_dir, socket, handle, _tmp) = start_routed_daemon(provider.clone()).await;
    let host = dummy_host();

    forward_envelope(
        &routed_envelope("refresh", "work", "work-org", "SessionStart"),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    forward_envelope(
        &routed_envelope("refresh", "work", "work-org", "Stop"),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    flush_session("refresh", &socket, 5000).await.unwrap();

    let calls = provider.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].1, AuthResolveReason::Initial);
    assert_eq!(calls[1].1, AuthResolveReason::Expiring);
    assert_eq!(calls[1].0.profile.as_deref(), Some("work"));
    assert_eq!(calls[1].0.org_name.as_deref(), Some("work-org"));

    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn one_session_reports_to_multiple_routes_and_orgs_concurrently() {
    let provider = Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    });
    let recording = Arc::new(RouteRecordingSinkFactory::default());
    let (_data_dir, socket, handle, _tmp) =
        start_daemon_with(provider.clone(), recording.clone()).await;
    let host = dummy_host();

    forward_envelope(
        &routed_envelope("shared", "work", "work-org", "SessionStart"),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    forward_envelope(
        &routed_envelope("shared", "personal", "personal-org", "Stop"),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();

    let flushed = flush_session("shared", &socket, 5000).await.unwrap();
    assert!(flushed.flushed, "flush did not complete: {flushed:?}");
    assert_eq!(flushed.pending, 0);
    assert_eq!(
        flushed.accepted_sessions, 2,
        "each route is an independent delivery pipeline"
    );

    let calls = provider.calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 2, "each route resolves its own credentials");
    assert_eq!(calls[0].0.org_name.as_deref(), Some("work-org"));
    assert_eq!(calls[1].0.org_name.as_deref(), Some("personal-org"));

    let sinks = recording.sinks.lock().unwrap().clone();
    assert_eq!(sinks.len(), 2, "one sink per route, not per session");
    let orgs: HashSet<_> = sinks
        .iter()
        .map(|sink| sink.org.lock().unwrap().clone().unwrap())
        .collect();
    assert_eq!(
        orgs,
        HashSet::from(["work-org".to_string(), "personal-org".to_string()])
    );
    for sink in &sinks {
        assert!(
            sink.emitted.load(std::sync::atomic::Ordering::Relaxed) > 0,
            "every destination must receive spans"
        );
        assert!(sink.flushes.load(std::sync::atomic::Ordering::Relaxed) >= 1);
    }

    let status = run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: Some("shared".into()),
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(status.sessions.len(), 2);
    let status_orgs: HashSet<_> = status
        .sessions
        .iter()
        .map(|session| {
            session
                .route
                .as_ref()
                .and_then(|route| route.auth.org_name.clone())
                .unwrap()
        })
        .collect();
    assert_eq!(
        status_orgs,
        HashSet::from(["work-org".to_string(), "personal-org".to_string()])
    );

    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn legacy_checkpoints_skip_only_input_every_route_delivered() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let journal = source_journal_path(&data_dir, "debug", "route-recovery");
    std::fs::create_dir_all(journal.parent().unwrap()).unwrap();

    let personal = routed_envelope("route-recovery", "personal", "personal-org", "SessionStart");
    let work = routed_envelope("route-recovery", "work", "work-org", "Stop");
    let personal_line = serde_json::to_vec(&personal.redacted()).unwrap();
    let work_line = serde_json::to_vec(&work.redacted()).unwrap();
    let work_through = (personal_line.len() + 1 + work_line.len() + 1) as u64;
    let checkpoint = serde_json::to_vec(&serde_json::json!({
        "_bt_record_type": "delivery_checkpoint",
        "route": work.route.as_ref().unwrap(),
        "through": work_through,
    }))
    .unwrap();
    let mut contents = Vec::new();
    for line in [&personal_line, &work_line, &checkpoint] {
        contents.extend_from_slice(line);
        contents.push(b'\n');
    }
    std::fs::write(&journal, contents).unwrap();

    let provider = Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    });
    let recording = Arc::new(RouteRecordingSinkFactory::default());
    let handle = start_daemon_at_with(data_dir, socket.clone(), provider, recording.clone()).await;
    let flushed = flush_session("route-recovery", &socket, 5000)
        .await
        .unwrap();
    assert!(flushed.flushed, "flush did not complete: {flushed:?}");

    // Migration keeps one translation boundary for the session: work's later
    // checkpoint must not suppress personal recovery, so work may see its
    // delivered spans again (idempotent upserts of the same span IDs).
    let sinks = recording.sinks.lock().unwrap().clone();
    let personal = sinks
        .iter()
        .find(|sink| sink.org.lock().unwrap().as_deref() == Some("personal-org"))
        .expect("the unacknowledged route is recovered");
    assert!(
        personal.emitted.load(std::sync::atomic::Ordering::Relaxed) > 0,
        "the unacknowledged route must reach its sink"
    );

    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn a_route_backfills_observations_captured_by_another_route_once() {
    let provider = Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    });
    let recording = Arc::new(RouteRecordingSinkFactory::default());
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let handle = start_daemon_at_with(data_dir.clone(), socket.clone(), provider, recording).await;
    let host = dummy_host();

    forward_envelope(
        &routed_envelope("rerouted", "work", "work-org", "SessionStart"),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    forward_envelope(
        &routed_envelope("rerouted", "personal", "personal-org", "PostToolUse"),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    flush_session("rerouted", &socket, 5000).await.unwrap();
    shutdown(&socket).await;
    handle.await.unwrap();

    // A fresh daemon generation can activate an existing route after another
    // route captured an event. It must backfill the missing observation once,
    // then record a checkpoint for the receiving destination.
    let provider = Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    });
    let recording = Arc::new(RouteRecordingSinkFactory::default());
    let second = start_daemon_at_with(
        data_dir.clone(),
        socket.clone(),
        provider,
        recording.clone(),
    )
    .await;
    forward_envelope(
        &routed_envelope("rerouted", "work", "work-org", "Stop"),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    let flushed = flush_session("rerouted", &socket, 5000).await.unwrap();
    assert!(flushed.flushed, "flush did not complete: {flushed:?}");
    assert_eq!(flushed.accepted_sessions, 1);

    let sinks = recording.sinks.lock().unwrap().clone();
    assert_eq!(
        sinks.len(),
        1,
        "only the route with new events is rebuilt eagerly"
    );
    assert_eq!(
        sinks[0].org.lock().unwrap().clone().as_deref(),
        Some("work-org")
    );
    assert_eq!(
        sinks[0].emitted.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "the shared producer already delivered the personal observation to work; only the new Stop remains"
    );

    shutdown(&socket).await;
    second.await.unwrap();
}

#[tokio::test]
async fn a_new_destination_starts_at_the_reclaimed_prefix_and_uses_its_own_checkpoint() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let host = dummy_host();

    let provider = Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    });
    let first_sinks = Arc::new(RouteRecordingSinkFactory::default());
    let first = start_daemon_at_with(data_dir.clone(), socket.clone(), provider, first_sinks).await;
    forward_envelope(
        &routed_envelope("shared-history", "work", "work-org", "SessionStart"),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    flush_session("shared-history", &socket, 5000)
        .await
        .unwrap();
    shutdown(&socket).await;
    first.await.unwrap();

    // A managed run or newly configured global route can select a second
    // destination for the same native session. Fully reported payloads have
    // been reclaimed, so it starts at the retained prefix and receives new work.
    let provider = Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    });
    let second_sinks = Arc::new(RouteRecordingSinkFactory::default());
    let second = start_daemon_at_with(
        data_dir.clone(),
        socket.clone(),
        provider,
        second_sinks.clone(),
    )
    .await;
    forward_envelope(
        &routed_envelope("shared-history", "personal", "personal-org", "Stop"),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    flush_session("shared-history", &socket, 5000)
        .await
        .unwrap();
    let delivered = second_sinks.sinks.lock().unwrap().clone();
    assert_eq!(delivered.len(), 1);
    assert_eq!(
        delivered[0]
            .emitted
            .load(std::sync::atomic::Ordering::Relaxed),
        1,
        "personal receives its Stop; fulfilled historical payloads were reclaimed"
    );
    assert_eq!(
        delivered[0].org.lock().unwrap().clone().as_deref(),
        Some("personal-org")
    );
    shutdown(&socket).await;
    second.await.unwrap();

    // The same personal destination now has an independent checkpoint. Its
    // next recovery rebuilds both historical events but emits only SessionEnd.
    let provider = Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    });
    let third_sinks = Arc::new(RouteRecordingSinkFactory::default());
    let third = start_daemon_at_with(data_dir, socket.clone(), provider, third_sinks.clone()).await;
    forward_envelope(
        &routed_envelope("shared-history", "personal", "personal-org", "SessionEnd"),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    flush_session("shared-history", &socket, 5000)
        .await
        .unwrap();
    let delivered = third_sinks.sinks.lock().unwrap().clone();
    assert_eq!(
        delivered.len(),
        2,
        "pending subscriptions resume without a new native event for that route"
    );
    let personal = delivered
        .iter()
        .find(|sink| sink.org.lock().unwrap().as_deref() == Some("personal-org"))
        .unwrap();
    assert_eq!(
        personal.emitted.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "personal's acknowledged history is not re-delivered"
    );
    shutdown(&socket).await;
    third.await.unwrap();
}

#[tokio::test]
async fn auth_resolution_failure_is_reported_without_exposing_credentials() {
    let provider = Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: true,
        first_lease_expired: false,
    });
    let (data_dir, socket, handle, _tmp) = start_routed_daemon(provider.clone()).await;
    let host = dummy_host();

    forward_envelope(
        &routed_envelope("login-needed", "missing", "missing-org", "SessionStart"),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    // Status observes asynchronous processing without forcing a drain.
    let status = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = run_status(StatusArgs {
                socket: Some(socket.clone()),
                session_id: Some("login-needed".into()),
            })
            .await
            .unwrap()
            .unwrap();
            if status.sessions.iter().any(|s| {
                s.last_error
                    .as_deref()
                    .is_some_and(|error| error.contains("select a profile explicitly"))
            }) {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("expected session state did not become visible");
    let status_error = status.sessions[0].last_error.as_deref().unwrap();
    assert!(status_error.contains("select a profile explicitly"));
    assert!(!status_error.contains("secret-"));
    assert!(
        !journal_store::pending(&data_dir, "debug", "login-needed").is_empty()
            || Inspector::session(&data_dir, "debug", "login-needed")
                .unwrap()
                .count(Table::Ops)
                > 0,
        "capture must remain durable even when background auth fails"
    );
    {
        let calls = provider.calls.lock().unwrap();
        // Background recovery may retry before status returns on a busy runner.
        assert!(!calls.is_empty());
        assert!(calls.iter().all(|(selection, _)| {
            selection.profile.as_deref() == Some("missing")
                && selection.org_name.as_deref() == Some("missing-org")
        }));
    }

    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn events_are_ordered_journaled_and_emitted() {
    let (data_dir, socket, handle, _tmp) = start_daemon().await;
    let host = dummy_host();
    let session = "sess-1";

    for (i, event) in ["SessionStart", "PostToolUse", "Stop"].iter().enumerate() {
        let env = envelope(session, event, 1000 + i as i64);
        forward_envelope(&env, &socket, &host, false).await.unwrap();
    }

    let flushed = flush_session(session, &socket, 5000).await.unwrap();
    assert!(flushed.flushed, "flush did not complete: {flushed:?}");
    assert_eq!(flushed.pending, 0);

    // Translated events are gone; continuation replaces their replay history.
    assert_eq!(journal_store::accepted(&data_dir, "debug", session), 3);
    assert!(journal_store::pending(&data_dir, "debug", session).is_empty());
    assert!(!source_journal_path(&data_dir, "debug", session).exists());
    let identity = journal_store::identity(&data_dir, "debug", session).to_string();
    assert!(!identity.contains("sk-TOP-SECRET-abc123"));
    assert!(!identity.contains("token_sha256_prefix"));

    // Spans: debug translator emits a root once + one span per event = 4.
    let spans = data_dir.join("spans").join("sess-1.ndjson");
    let stext = std::fs::read_to_string(&spans).unwrap();
    let slines: Vec<&str> = stext.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(
        slines.len(),
        4,
        "expected 4 span rows, got {}: {stext}",
        slines.len()
    );
    let events: Vec<_> = slines
        .iter()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter_map(|row| {
            row["Insert"]["metadata"]["seq"]
                .as_u64()
                .map(|_| row["Insert"]["name"].as_str().unwrap().to_owned())
        })
        .collect();
    assert_eq!(events, vec!["SessionStart", "PostToolUse", "Stop"]);
    // The span rows carry the raw payload but never the auth token.
    assert!(
        !stext.contains("sk-TOP-SECRET-abc123"),
        "token leaked into spans!"
    );

    handle.abort();
}

#[tokio::test]
async fn session_ids_longer_than_a_file_name_are_journaled_and_emitted() {
    let (data_dir, socket, handle, _tmp) = start_daemon().await;
    let host = dummy_host();
    // Pi keys sessions by their session-file path, which a deep
    // `--session-dir` can push past the 255-byte file-name limit.
    let session = format!(
        "file:/{}/2026-10-02T12-00-00-000Z_019a0000-0000-7000-8000-000000000000.jsonl",
        ["deeply-nested-session-directory"; 8].join("/")
    );
    assert!(session.len() > 255);

    for (i, event) in ["SessionStart", "Stop"].iter().enumerate() {
        let env = envelope(&session, event, 1000 + i as i64);
        forward_envelope(&env, &socket, &host, false).await.unwrap();
    }
    let flushed = flush_session(&session, &socket, 5000).await.unwrap();
    assert!(flushed.flushed, "flush did not complete: {flushed:?}");

    assert_eq!(journal_store::accepted(&data_dir, "debug", &session), 2);
    assert!(journal_store::pending(&data_dir, "debug", &session).is_empty());
    let spans: Vec<_> = std::fs::read_dir(data_dir.join("spans"))
        .unwrap()
        .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap())
        .collect();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].lines().count(), 3, "{}", spans[0]);
    handle.abort();
}

#[tokio::test]
async fn unknown_sources_are_rejected_before_journaling() {
    let (data_dir, socket, handle, _tmp) = start_daemon().await;
    let mut env = envelope("unknown-session", "SessionStart", 1);
    env.source = "mystery-agent".into();
    let error = forward_envelope(&env, &socket, &dummy_host(), false)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("unsupported coding-agent source"), "{error}");
    assert!(!source_journal_path(&data_dir, "mystery-agent", "unknown-session").exists());
    handle.abort();
}

#[tokio::test]
async fn identical_native_ids_from_different_sources_are_isolated() {
    use std::io::Write;
    let (data_dir, socket, handle, tmp) = start_daemon().await;
    let host = dummy_host();
    let codex_transcript = tmp.path().join("codex-rollout.jsonl");
    std::fs::write(
        &codex_transcript,
        serde_json::to_string(&serde_json::json!({
            "timestamp": "2026-01-01T00:00:01Z",
            "type": "session_meta",
            "payload": {
                "id": "shared-native-id",
                "cwd": "/workspace/codex",
                "cli_version": "test"
            }
        }))
        .unwrap()
            + "\n",
    )
    .unwrap();
    let mut codex = envelope("shared-native-id", "SessionStart", 1);
    // Both sources need actual work; an empty Codex session stays hidden.
    let mut transcript = std::fs::OpenOptions::new()
        .append(true)
        .open(&codex_transcript)
        .unwrap();
    writeln!(
        transcript,
        "{}",
        serde_json::json!({
            "timestamp": "2026-01-01T00:00:02Z",
            "type": "event_msg",
            "payload": {"type": "task_started", "turn_id": "turn"}
        })
    )
    .unwrap();
    codex.source = "codex".into();
    codex.payload = serde_json::json!({
        "session_id": "shared-native-id",
        "hook_event_name": "SessionStart",
        "transcript_path": codex_transcript,
        "source": "startup",
        "permission_mode": "auto"
    });
    let mut claude = envelope("shared-native-id", "UserPromptSubmit", 2);
    claude.source = "claude".into();
    claude.payload = serde_json::json!({
        "session_id": "shared-native-id",
        "hook_event_name": "UserPromptSubmit",
        "cwd": "/workspace/claude",
        "prompt": "trace this"
    });

    forward_envelope(&codex, &socket, &host, false)
        .await
        .unwrap();
    forward_envelope(&claude, &socket, &host, false)
        .await
        .unwrap();
    flush_session("shared-native-id", &socket, 5000)
        .await
        .unwrap();

    let status = run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: Some("shared-native-id".into()),
    })
    .await
    .unwrap()
    .unwrap();
    let sources = status
        .sessions
        .iter()
        .map(|session| session.source.as_str())
        .collect::<HashSet<_>>();
    assert_eq!(sources, HashSet::from(["codex", "claude-code"]));

    let codex_journal = source_journal_path(&data_dir, "codex", "shared-native-id");
    let claude_journal = source_journal_path(&data_dir, "claude-code", "shared-native-id");
    assert_ne!(codex_journal, claude_journal);
    assert_eq!(
        journal_store::identity(&data_dir, "codex", "shared-native-id")["source"],
        "codex"
    );
    assert_eq!(
        journal_store::identity(&data_dir, "claude-code", "shared-native-id")["source"],
        "claude-code"
    );
    assert_ne!(
        journal_store::path(&data_dir, "codex", "shared-native-id"),
        journal_store::path(&data_dir, "claude-code", "shared-native-id")
    );

    let rows = std::fs::read_to_string(data_dir.join("spans/shared-native-id.ndjson")).unwrap();
    let root_ids = rows
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter_map(|row| row.get("Insert").cloned())
        .filter(|row| row["root_span_id"] == row["span_id"])
        .filter_map(|row| row["span_id"].as_str().map(str::to_owned))
        .collect::<HashSet<_>>();
    assert_eq!(root_ids.len(), 2);

    handle.abort();
}

#[tokio::test]
async fn distinct_sessions_are_isolated() {
    let (data_dir, socket, handle, _tmp) = start_daemon().await;
    let host = dummy_host();

    forward_envelope(&envelope("a", "SessionStart", 1), &socket, &host, false)
        .await
        .unwrap();
    forward_envelope(&envelope("b", "SessionStart", 1), &socket, &host, false)
        .await
        .unwrap();
    forward_envelope(&envelope("a", "Stop", 2), &socket, &host, false)
        .await
        .unwrap();

    flush_session("a", &socket, 5000).await.unwrap();
    flush_session("b", &socket, 5000).await.unwrap();

    assert_eq!(journal_store::accepted(&data_dir, "debug", "a"), 2);
    assert_eq!(journal_store::accepted(&data_dir, "debug", "b"), 1);
    assert!(journal_store::pending(&data_dir, "debug", "a").is_empty());
    assert!(journal_store::pending(&data_dir, "debug", "b").is_empty());

    handle.abort();
}

#[tokio::test]
async fn pi_lifecycle_flushes_without_an_explicit_client_flush() {
    let (socket, handle, flushes, _tmp) = start_tracking_daemon("test").await;
    let host = dummy_host();
    for event in [
        "agent_end",
        "session_compact",
        "session_tree",
        "session_shutdown",
    ] {
        let session_id = format!("pi-background-{event}");
        for (index, name) in ["session_start", "before_agent_start", event]
            .iter()
            .enumerate()
        {
            let mut env = envelope(&session_id, name, index as i64 + 1);
            env.source = "pi".into();
            env.payload = serde_json::json!({"event": {"prompt": "hello"}});
            // Session lifecycle flushing must also work when turn flushing is off.
            if event == "agent_end" {
                env.route.as_mut().unwrap().flush_mode = bt_daemon::wire::FlushMode::FlushOnTurnEnd;
            }
            forward_envelope(&env, &socket, &host, false).await.unwrap();
        }
        // forward_envelope has already closed its socket: delivery belongs to the daemon.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if flushes
                    .lock()
                    .unwrap()
                    .get(&session_id)
                    .copied()
                    .unwrap_or_default()
                    > 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("Pi {event} was not flushed by the daemon"));
    }
    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn opencode_lifecycle_flushes_without_an_explicit_client_flush() {
    let (socket, handle, flushes, _tmp) = start_tracking_daemon("test").await;
    let host = dummy_host();
    for event in [
        "session.idle",
        "session.deleted",
        "session.error",
        "server.instance.disposed",
    ] {
        let session_id = format!("opencode-background-{event}");
        let native_session_id = format!("native-{event}");
        let mut start = envelope(&session_id, "session.created", 1);
        start.source = "opencode".into();
        start.payload = serde_json::json!({
            "properties": {"info": {"id": native_session_id}}
        });
        forward_envelope(&start, &socket, &host, false)
            .await
            .unwrap();

        let mut work = start.clone();
        work.event = "chat.message".into();
        work.payload = serde_json::json!({
            "input": {"sessionID": native_session_id},
            "output": {"parts": [{"type": "text", "text": "hello"}]}
        });
        forward_envelope(&work, &socket, &host, false)
            .await
            .unwrap();

        // Observe the work flush separately, so it cannot satisfy the terminal
        // event's assertion below.
        assert!(
            flush_session(&session_id, &socket, 5_000)
                .await
                .unwrap()
                .flushed
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if flushes
                    .lock()
                    .unwrap()
                    .get(&session_id)
                    .copied()
                    .unwrap_or_default()
                    > 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        // Disposal adds no translated rows; its work was already flushed.
        // The other lifecycle events must also deliver their terminal updates.
        if event != "server.instance.disposed" {
            flushes.lock().unwrap().insert(session_id.clone(), 0);
        }

        let mut terminal = envelope(&session_id, event, 2);
        terminal.source = "opencode".into();
        terminal.payload = serde_json::json!({
            "properties": {"sessionID": native_session_id}
        });
        forward_envelope(&terminal, &socket, &host, false)
            .await
            .unwrap();

        // The forwarding client has disconnected; backend delivery belongs to
        // the daemon and must continue independently.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if flushes
                    .lock()
                    .unwrap()
                    .get(&session_id)
                    .copied()
                    .unwrap_or_default()
                    > 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("OpenCode {event} was not flushed by the daemon"));
    }
    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn opencode_v2_terminal_events_flush_without_an_explicit_client_flush() {
    let (socket, handle, flushes, _tmp) = start_tracking_daemon("test").await;
    let host = dummy_host();
    for event in [
        "session.execution.succeeded",
        "session.execution.failed",
        "session.execution.interrupted",
        "session.deleted",
    ] {
        let session_id = format!("opencode-v2-{event}");
        let mut enqueued = envelope(&session_id, "session.inbox.enqueued", 1);
        enqueued.source = "opencode".into();
        enqueued.source_version = Some("2.0.0".into());
        enqueued.payload = serde_json::json!({"id":"enqueue", "data":{"sessionID":"native","inboxID":"i","item":{"type":"user","payload":{"text":"hello"}}}});
        forward_envelope(&enqueued, &socket, &host, false)
            .await
            .unwrap();
        let mut delivered = enqueued.clone();
        delivered.event = "session.inbox.delivered".into();
        delivered.payload =
            serde_json::json!({"id":"delivered","data":{"sessionID":"native","inboxID":"i"}});
        forward_envelope(&delivered, &socket, &host, false)
            .await
            .unwrap();
        assert!(
            flush_session(&session_id, &socket, 5_000)
                .await
                .unwrap()
                .flushed
        );
        flushes.lock().unwrap().insert(session_id.clone(), 0);
        let mut terminal = enqueued.clone();
        terminal.event = event.into();
        terminal.payload = serde_json::json!({"id":"terminal","data":{"sessionID":"native","reason":"test","error":{"type":"test","message":"test failure"}}});
        forward_envelope(&terminal, &socket, &host, false)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if flushes
                    .lock()
                    .unwrap()
                    .get(&session_id)
                    .copied()
                    .unwrap_or_default()
                    > 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("OpenCode v2 {event} was not flushed by the daemon"));
    }
    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn hook_capture_stops_at_the_durable_journal_boundary() {
    let (socket, handle, tmp) = start_slow_daemon().await;
    let host = dummy_host();
    forward_envelope(
        &envelope("fast-capture", "SessionStart", 1),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(25)).await;

    let mut turn_end = envelope("fast-capture", "Stop", 2);
    turn_end.route.as_mut().unwrap().flush_mode = bt_daemon::wire::FlushMode::FlushOnTurnEnd;
    let accepted = tokio::time::timeout(
        Duration::from_millis(100),
        forward_envelope(&turn_end, &socket, &host, false),
    )
    .await;
    assert!(
        matches!(accepted, Ok(Ok(()))),
        "turn-end capture waited for translation or flushing: {accepted:?}"
    );
    assert_eq!(
        journal_store::accepted(&tmp.path().join("data"), "debug", "fast-capture"),
        2,
        "hook returned before durable admission"
    );
    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn saturated_ingress_uses_the_journal_as_its_bounded_overflow_queue() {
    const EVENT_COUNT: i64 = 1_100;
    let gate = Arc::new(tokio::sync::Notify::new());
    let emitted = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (data_dir, socket, handle, _tmp) = start_gated_daemon(gate.clone(), emitted.clone()).await;
    let host = dummy_host();

    forward_envelope(
        &envelope("bounded-overflow", "SessionStart", 0),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    for ts in 1..EVENT_COUNT {
        forward_envelope(
            &envelope("bounded-overflow", "PostToolUse", ts),
            &socket,
            &host,
            false,
        )
        .await
        .unwrap();
    }

    assert_eq!(
        journal_store::accepted(&data_dir, "debug", "bounded-overflow"),
        EVENT_COUNT as u64,
        "every accepted event is pending or represented by the continuation"
    );

    gate.notify_one();
    let flushed = flush_session("bounded-overflow", &socket, 15_000)
        .await
        .unwrap();
    assert!(flushed.flushed, "flush did not complete: {flushed:?}");
    assert_eq!(
        emitted.load(std::sync::atomic::Ordering::Relaxed),
        EVENT_COUNT as u64 + 1,
        "the root plus every journaled event must reach the sink exactly once"
    );

    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn status_reports_sessions_and_filters_by_session_id() {
    let (_data_dir, socket, handle, _tmp) = start_daemon().await;
    let host = dummy_host();
    forward_envelope(
        &envelope("visible", "SessionStart", 1),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    forward_envelope(&envelope("other", "SessionStart", 1), &socket, &host, false)
        .await
        .unwrap();

    // Status observes asynchronous processing without forcing a drain.
    let all = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let all = run_status(StatusArgs {
                socket: Some(socket.clone()),
                session_id: None,
            })
            .await
            .unwrap()
            .unwrap();
            if all.sessions.len() == 2 {
                break all;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("expected session state did not become visible");
    assert_eq!(all.daemon_version, "test");
    assert_eq!(all.sessions.len(), 2);

    let filtered = run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: Some("visible".into()),
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(filtered.sessions.len(), 1);
    assert_eq!(filtered.sessions[0].session_id, "visible");

    shutdown(&socket).await;
    handle.await.unwrap();
    wait_until_gone(&socket).await;
}

#[tokio::test]
async fn a_second_server_detects_the_existing_daemon() {
    let (data_dir, socket, first, _tmp) = start_daemon().await;
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir.clone()),
        idle_timeout_secs: 0,
        session_idle_timeout_secs: 0,
        retention: None,
    };
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        run_serve(args, debug_serve_options("rival", &data_dir)),
    )
    .await
    .expect("rival server should resolve ownership promptly");
    result.unwrap();

    let status = run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: None,
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(status.daemon_version, "test");

    shutdown(&socket).await;
    first.await.unwrap();
}

#[tokio::test]
async fn no_spawn_errors_when_daemon_absent() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = test_endpoint(tmp.path());
    let host = dummy_host();
    let err = forward_envelope(&envelope("x", "y", 1), &socket, &host, true).await;
    assert!(err.is_err(), "expected error with --no-spawn and no daemon");
}

#[tokio::test]
async fn daemon_version_handover_only_moves_forward() {
    let (older_socket, older_handle, _flushes, _tmp) = start_tracking_daemon("1.0.0").await;
    let newer_host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "2.0.0".into(),
    };
    let error = forward_envelope(
        &envelope("newer-client", "SessionStart", 1),
        &older_socket,
        &newer_host,
        true,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("is older than client"));
    shutdown(&older_socket).await;
    older_handle.await.unwrap();

    let (newer_socket, newer_handle, _flushes, _tmp) = start_tracking_daemon("2.0.0").await;
    let older_host = HostInfo {
        serve_argv: vec![OsString::from("unused")],
        version: "1.0.0".into(),
    };
    forward_envelope(
        &envelope("older-client", "SessionStart", 1),
        &newer_socket,
        &older_host,
        true,
    )
    .await
    .unwrap();
    shutdown(&newer_socket).await;
    newer_handle.await.unwrap();
}

#[tokio::test]
async fn shutdown_drains_late_claude_capture_without_another_daemon() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let emitted = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (data_dir, socket, handle, _tmp) = start_gated_daemon(gate.clone(), emitted.clone()).await;

    forward_envelope(
        &envelope("drained-shutdown", "SessionStart", 1),
        &socket,
        &dummy_host(),
        false,
    )
    .await
    .unwrap();

    let shutdown_socket = socket.clone();
    let shutdown_task = tokio::spawn(async move { shutdown_daemon(&shutdown_socket).await });
    // Wait for proof that the server received shutdown and began draining.
    // A fixed sleep can expire before the client sends its request on busy CI.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if journal_store::checkpoint(&data_dir, "debug", "drained-shutdown")
                .is_some_and(|state| state["last_control"]["kind"] == "retire")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("daemon did not begin shutdown");
    tokio::time::timeout(Duration::from_secs(1), shutdown_task)
        .await
        .expect("shutdown acknowledgement waited for the sink")
        .unwrap()
        .unwrap();
    assert!(
        !handle.is_finished(),
        "daemon exited before its sink drained"
    );

    let mut late = envelope("late-claude", "SessionStart", 2);
    late.source = "claude-code".into();
    late.managed_run_id = Some("late-managed-run".into());
    late.payload = serde_json::json!({
        "session_id": late.session_id,
        "hook_event_name": "SessionStart",
        "source": "startup",
    });
    let mut prompt = late.clone();
    prompt.event = "UserPromptSubmit".into();
    prompt.ts_ms += 1;
    prompt.payload = serde_json::json!({"prompt": "final turn"});
    let mut end = late.clone();
    end.event = "SessionEnd".into();
    end.ts_ms += 2;
    end.payload = serde_json::json!({"reason": "exit"});
    tokio::time::timeout(Duration::from_secs(1), async {
        for event in [&late, &prompt, &end] {
            forward_envelope(event, &socket, &dummy_host(), true)
                .await
                .unwrap();
        }
    })
    .await
    .expect("late Claude capture waited for the sink");
    let pending = journal_store::pending(&data_dir, &late.source, &late.session_id);
    let events: Vec<_> = pending
        .iter()
        .map(|event| event["event"].as_str().unwrap())
        .collect();
    assert_eq!(events, ["SessionStart", "UserPromptSubmit", "SessionEnd"]);
    for error in [
        flush_session(&late.session_id, &socket, 500)
            .await
            .unwrap_err(),
        flush_managed_run("late-managed-run", &socket, 500)
            .await
            .unwrap_err(),
    ] {
        assert!(error.to_string().contains("daemon is draining"));
    }
    assert!(!handle.is_finished(), "the old daemon is still draining");
    gate.notify_one();
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("daemon stayed alive after its sink was released")
        .unwrap();
    assert!(
        emitted.load(std::sync::atomic::Ordering::Relaxed) > 0,
        "shutdown must deliver captured output before the daemon exits"
    );
    let journal = Inspector::session(&data_dir, &late.source, &late.session_id).unwrap();
    assert!(
        journal.events().is_empty(),
        "shutdown left untranslated events"
    );
    let tail = journal.published_tail();
    assert!(tail > 0, "the late Claude session must publish spans");
    let heads = journal.heads();
    assert_eq!(heads.len(), 1);
    assert_eq!(heads[0].position, tail, "shutdown left undelivered spans");
}

#[cfg(feature = "cli")]
#[tokio::test]
async fn spawn_on_demand_runs_the_real_standalone_daemon() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("spawned-data");
    let socket = test_endpoint(tmp.path());
    let _org = EnvVarGuard::set("BRAINTRUST_ORG_NAME", "spawn-org");
    let host = HostInfo {
        serve_argv: vec![
            OsString::from(env!("CARGO_BIN_EXE_bt-daemon")),
            OsString::from("serve"),
            OsString::from("--debug-sink"),
            OsString::from("--data-dir"),
            data_dir.as_os_str().to_owned(),
            OsString::from("--idle-timeout-secs"),
            OsString::from("5"),
        ],
        version: env!("CARGO_PKG_VERSION").into(),
    };

    forward_envelope(
        &envelope("spawned", "SessionStart", 1),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    flush_session("spawned", &socket, 5000).await.unwrap();
    let spans = std::fs::read_to_string(data_dir.join("spans/spawned.ndjson")).unwrap();
    assert_eq!(spans.lines().count(), 2);

    shutdown(&socket).await;
    wait_until_gone(&socket).await;
}

#[tokio::test]
async fn cold_worker_rebuilds_acknowledged_journal_without_redelivery() {
    let (data_dir, socket, first, tmp) = start_daemon().await;
    let host = dummy_host();
    forward_envelope(
        &envelope("resume", "SessionStart", 1),
        &socket,
        &host,
        false,
    )
    .await
    .unwrap();
    flush_session("resume", &socket, 5000).await.unwrap();
    shutdown(&socket).await;
    first.await.unwrap();

    // A cold worker receives only SQLite: continuation, pending output, and heads.
    let recovered_data_dir = tmp.path().join("recovered-data");
    assert!(!source_journal_path(&data_dir, "debug", "resume").exists());

    let db = pipeline_database(&data_dir);
    db.checkpoint_wal().unwrap();
    std::fs::create_dir_all(recovered_data_dir.join("pipeline")).unwrap();
    for entry in std::fs::read_dir(data_dir.join("pipeline")).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|ext| ext.to_str()) == Some("sqlite") {
            std::fs::copy(
                &path,
                recovered_data_dir
                    .join("pipeline")
                    .join(path.file_name().unwrap()),
            )
            .unwrap();
        }
    }
    drop(db);
    let second = start_daemon_at(recovered_data_dir.clone(), socket.clone()).await;
    forward_envelope(&envelope("resume", "Stop", 2), &socket, &host, false)
        .await
        .unwrap();
    flush_session("resume", &socket, 5000).await.unwrap();

    assert_eq!(
        journal_store::accepted(&recovered_data_dir, "debug", "resume"),
        2
    );
    assert!(journal_store::pending(&recovered_data_dir, "debug", "resume").is_empty());
    let spans = std::fs::read_to_string(recovered_data_dir.join("spans/resume.ndjson")).unwrap();
    let rows: Vec<serde_json::Value> = spans
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        rows.len(),
        1,
        "only the new event is delivered; acknowledged history only rebuilds state"
    );
    let span_id = |row: &serde_json::Value| {
        row.get("Insert")
            .or_else(|| row.get("Merge"))
            .and_then(|body| body.get("span_id"))
            .and_then(serde_json::Value::as_str)
            .unwrap()
            .to_owned()
    };
    assert!(!span_id(&rows[0]).is_empty());

    shutdown(&socket).await;
    second.await.unwrap();
}

#[tokio::test]
async fn daemon_startup_recovers_an_event_journaled_before_worker_dispatch() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let journal = source_journal_path(&data_dir, "debug", "crash-window");
    std::fs::create_dir_all(journal.parent().unwrap()).unwrap();
    let mut raw =
        serde_json::to_vec(&envelope("crash-window", "SessionStart", 1).redacted()).unwrap();
    raw.push(b'\n');
    std::fs::write(&journal, raw).unwrap();

    let daemon = start_daemon_at(data_dir.clone(), socket.clone()).await;
    let flushed = flush_session("crash-window", &socket, 5000).await.unwrap();
    assert!(
        flushed.flushed,
        "recovered event did not drain: {flushed:?}"
    );
    let spans = std::fs::read_to_string(data_dir.join("spans/crash-window.ndjson")).unwrap();
    assert_eq!(
        spans.lines().count(),
        2,
        "startup must translate the uncheckpointed journal event"
    );

    shutdown(&socket).await;
    daemon.await.unwrap();
}

#[tokio::test]
async fn span_plugins_transform_live_and_replayed_rows_with_daemon_environment() {
    let (data_dir, socket, first, tmp) = start_daemon().await;
    let host = dummy_host();
    let first_plugin = tmp.path().join("first.mjs");
    let second_plugin = tmp.path().join("second.mjs");
    std::fs::write(
        &first_plugin,
        "export default (span, context) => ({...span, name: `${context.env.PATH}:${span.name}`})",
    )
    .unwrap();
    std::fs::write(
        &second_plugin,
        "export default (span, context) => ({...span, name: `${context.operation}:current:${span.name}`})",
    )
    .unwrap();

    let mut start = envelope("plugin-replay", "SessionStart", 1);
    start
        .route
        .as_mut()
        .unwrap()
        .span_plugins
        .push(first_plugin);
    forward_envelope(&start, &socket, &host, false)
        .await
        .unwrap();
    flush_session("plugin-replay", &socket, 5000).await.unwrap();
    shutdown(&socket).await;
    first.await.unwrap();

    let second = start_daemon_at(data_dir.clone(), socket.clone()).await;
    let mut stop = envelope("plugin-replay", "Stop", 2);
    stop.route
        .as_mut()
        .unwrap()
        .span_plugins
        .push(second_plugin);
    forward_envelope(&stop, &socket, &host, false)
        .await
        .unwrap();
    flush_session("plugin-replay", &socket, 5000).await.unwrap();

    let spans = std::fs::read_to_string(data_dir.join("spans/plugin-replay.ndjson")).unwrap();
    let names: Vec<_> = spans
        .lines()
        .filter_map(|line| {
            let value: serde_json::Value = serde_json::from_str(line).unwrap();
            value
                .get("Insert")
                .or_else(|| value.get("Merge"))
                .and_then(|row| row.get("name"))
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        })
        .collect();
    let path_prefix = format!("{}:", std::env::var("PATH").unwrap());
    assert!(names.iter().any(|name| name.starts_with(&path_prefix)));
    assert!(
        names.iter().any(|name| name.contains(":current:")),
        "the new plugin chain should process replayed and live rows: {names:?}"
    );
    assert!(
        !names
            .iter()
            .any(|name| name.contains(&format!(":current:{path_prefix}"))),
        "recovery should replace the journal's old plugin chain with the resumed route: {names:?}"
    );

    shutdown(&socket).await;
    second.await.unwrap();
}

#[tokio::test]
async fn a_failing_span_plugin_holds_rows_and_persists_the_raw_exception() {
    let (data_dir, socket, handle, tmp) = start_daemon().await;
    let plugin = tmp.path().join("bad.mjs");
    let later_plugin = tmp.path().join("later.mjs");
    std::fs::write(
        &plugin,
        "export default () => { throw new Error('raw local secret') }",
    )
    .unwrap();
    std::fs::write(
        &later_plugin,
        "export default span => ({...span, name: `after-failure:${span.name}`})",
    )
    .unwrap();
    let mut env = envelope("plugin-failure", "SessionStart", 1);
    env.route
        .as_mut()
        .unwrap()
        .span_plugins
        .extend([plugin.clone(), later_plugin.clone()]);
    forward_envelope(&env, &socket, &dummy_host(), false)
        .await
        .unwrap();
    flush_session("plugin-failure", &socket, 5000)
        .await
        .unwrap();

    let status = run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: Some("plugin-failure".into()),
    })
    .await
    .unwrap()
    .unwrap();
    assert!(
        status.sessions[0]
            .last_error
            .as_deref()
            .is_some_and(|error| error.contains("delivery is held")),
        "unexpected plugin status: {:?}",
        status.sessions[0].last_error
    );
    let spans = std::fs::read_to_string(data_dir.join("spans/plugin-failure.ndjson")).unwrap();
    assert!(
        spans.is_empty(),
        "no untransformed rows should be delivered"
    );
    assert!(!spans.contains("after-failure:"));

    let diagnostics =
        std::fs::read_to_string(data_dir.join("diagnostics/span-plugin-errors.json")).unwrap();
    assert!(diagnostics.contains("Error: raw local secret"));
    assert!(diagnostics.contains("bad.mjs"));

    shutdown(&socket).await;
    handle.await.unwrap();

    std::fs::write(&plugin, "export default span => span").unwrap();
    let restarted = start_daemon_at(data_dir.clone(), socket.clone()).await;
    let mut stop = envelope("plugin-failure", "Stop", 2);
    stop.route
        .as_mut()
        .unwrap()
        .span_plugins
        .extend([plugin, later_plugin]);
    forward_envelope(&stop, &socket, &dummy_host(), false)
        .await
        .unwrap();
    flush_session("plugin-failure", &socket, 5000)
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if flush_session("plugin-failure", &socket, 5000)
                .await
                .unwrap()
                .flushed
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let spans = std::fs::read_to_string(data_dir.join("spans/plugin-failure.ndjson")).unwrap();
    assert!(
        spans.contains("after-failure:"),
        "fixing the plugin and restarting should replay withheld journal rows"
    );

    shutdown(&socket).await;
    restarted.await.unwrap();
}

/// Start a daemon that retires sessions after `ttl_secs` of quiet.
async fn start_daemon_with_session_ttl(
    ttl_secs: u64,
) -> (
    PathBuf,
    PathBuf,
    tokio::task::JoinHandle<()>,
    tempfile::TempDir,
) {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    std::fs::create_dir_all(&data_dir).unwrap();
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir.clone()),
        idle_timeout_secs: 0,
        session_idle_timeout_secs: ttl_secs,
        retention: None,
    };
    let mut opts = debug_serve_options("test", &data_dir);
    opts.auth_provider = Some(Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    }));
    let handle = tokio::spawn(async move {
        let _ = run_serve(args, opts).await;
    });
    wait_for(&socket).await;
    (data_dir, socket, handle, tmp)
}

fn claude_stop(session_id: &str, transcript: &Path, ts_ms: i64) -> Envelope {
    let mut env = envelope(session_id, "Stop", ts_ms);
    env.source = "claude-code".into();
    env.payload = serde_json::json!({
        "session_id": session_id,
        "hook_event_name": "Stop",
        "transcript_path": transcript,
    });
    env
}

async fn start_claude_recording_daemon(
    data_dir: PathBuf,
    socket: PathBuf,
    recording: Arc<RouteRecordingSinkFactory>,
    session_idle_timeout_secs: u64,
) -> tokio::task::JoinHandle<()> {
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir),
        idle_timeout_secs: 0,
        session_idle_timeout_secs,
        retention: None,
    };
    let opts = ServeOptions {
        version: "test".into(),
        translators: Arc::new(Registry::default_agents()),
        sink_factory: recording,
        auth_provider: Some(Arc::new(TestAuthProvider {
            calls: Mutex::new(Vec::new()),
            fail: false,
            first_lease_expired: false,
        })),
    };
    let handle = tokio::spawn(async move {
        run_serve(args, opts).await.unwrap();
    });
    wait_for(&socket).await;
    handle
}

fn claude_recorded_ops(recording: &RouteRecordingSinkFactory) -> Vec<SpanOp> {
    recording
        .sinks
        .lock()
        .unwrap()
        .iter()
        .flat_map(|record| record.ops.lock().unwrap().clone())
        .collect()
}

async fn claude_stop_before_response(socket: &Path, transcript: &Path) {
    std::fs::write(
        transcript,
        concat!(
            r#"{"type":"user","uuid":"prompt-one","parentUuid":null,"timestamp":"2026-10-01T16:48:20Z","message":{"role":"user","content":"first question"}}"#,
            "\n"
        ),
    )
    .unwrap();
    let mut prompt = claude_stop("late-claude", transcript, 1_790_873_300_000);
    prompt.event = "UserPromptSubmit".into();
    prompt.payload["hook_event_name"] = serde_json::json!("UserPromptSubmit");
    prompt.payload["prompt"] = serde_json::json!("first question");
    prompt.payload["prompt_id"] = serde_json::json!("prompt-one");
    prompt.managed_run_id = Some("late-claude-run".into());
    forward_envelope(&prompt, socket, &dummy_host(), false)
        .await
        .unwrap();
    let mut stop = claude_stop("late-claude", transcript, 1_790_873_302_000);
    stop.payload["prompt_id"] = serde_json::json!("prompt-one");
    stop.managed_run_id = prompt.managed_run_id;
    forward_envelope(&stop, socket, &dummy_host(), false)
        .await
        .unwrap();
    assert!(
        flush_session("late-claude", socket, 5_000)
            .await
            .unwrap()
            .flushed
    );
}

fn append_claude_late_response(transcript: &Path) {
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(transcript)
        .unwrap();
    writeln!(
        file,
        "{}",
        serde_json::json!({
            "type": "assistant",
            "uuid": "assistant-one",
            "parentUuid": "prompt-one",
            "timestamp": "2026-10-01T16:48:21Z",
            "message": {
                "id": "late-response",
                "role": "assistant",
                "model": "claude-test",
                "content": [{"type": "text", "text": "the late final answer"}],
                "stop_reason": "end_turn",
                "usage": {"input_tokens": 13, "output_tokens": 7}
            }
        })
    )
    .unwrap();
}

fn assert_claude_late_response(recording: &RouteRecordingSinkFactory) {
    let ops = claude_recorded_ops(recording);
    let inserts: Vec<_> = ops
        .iter()
        .filter_map(|op| match op {
            SpanOp::Insert(row) => Some(row),
            _ => None,
        })
        .collect();
    let original = inserts
        .iter()
        .find(|row| {
            row.span_type == bt_daemon::SpanType::Task
                && row.input == Some(serde_json::json!("first question"))
        })
        .expect("the original prompt must create its execution");
    let llms: Vec<_> = inserts
        .iter()
        .filter(|row| row.span_type == bt_daemon::SpanType::Llm)
        .collect();
    assert_eq!(
        llms.len(),
        1,
        "late native work must be delivered exactly once"
    );
    let llm = llms[0];
    assert_eq!(llm.parent_span_ids, vec![original.span_id.clone()]);
    assert_eq!(
        llm.output.as_ref().unwrap()["content"],
        "the late final answer"
    );
    assert_eq!(llm.metrics.as_ref().unwrap().prompt_tokens, Some(13));
    assert_eq!(llm.metrics.as_ref().unwrap().completion_tokens, Some(7));
}

#[tokio::test]
async fn claude_late_response_survives_acknowledged_idle_replay_and_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let transcript = tmp.path().join("claude.jsonl");
    let recording = Arc::new(RouteRecordingSinkFactory::default());
    let first =
        start_claude_recording_daemon(data_dir.clone(), socket.clone(), recording.clone(), 1).await;
    claude_stop_before_response(&socket, &transcript).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let status = run_status(StatusArgs {
                socket: Some(socket.clone()),
                session_id: Some("late-claude".into()),
            })
            .await
            .unwrap()
            .unwrap();
            if status.sessions.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("stopped session must retire");
    shutdown(&socket).await;
    first.await.unwrap();

    // The native append is newer than every acknowledged observation. Replaying
    // those observations must not consume it into an already delivered checkpoint.
    append_claude_late_response(&transcript);
    let second =
        start_claude_recording_daemon(data_dir, socket.clone(), recording.clone(), 0).await;
    let mut next = claude_stop("late-claude", &transcript, 1_790_873_310_000);
    next.event = "UserPromptSubmit".into();
    next.payload["hook_event_name"] = serde_json::json!("UserPromptSubmit");
    next.payload["prompt"] = serde_json::json!("second question");
    next.payload["prompt_id"] = serde_json::json!("prompt-two");
    forward_envelope(&next, &socket, &dummy_host(), false)
        .await
        .unwrap();
    assert!(
        flush_session("late-claude", &socket, 5_000)
            .await
            .unwrap()
            .flushed
    );
    assert_claude_late_response(&recording);

    shutdown(&socket).await;
    second.await.unwrap();
    assert_claude_late_response(&recording);
}

#[tokio::test]
async fn claude_subagent_late_append_is_captured_after_session_end() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = test_endpoint(tmp.path());
    let transcript = tmp.path().join("claude.jsonl");
    let child = tmp.path().join("agent-worker.jsonl");
    let recording = Arc::new(RouteRecordingSinkFactory::default());
    let handle = start_claude_recording_daemon(
        tmp.path().join("data"),
        socket.clone(),
        recording.clone(),
        0,
    )
    .await;
    claude_stop_before_response(&socket, &transcript).await;
    let mut start = claude_stop("late-claude", &transcript, 1_790_873_301_000);
    start.event = "SubagentStart".into();
    start.payload["agent_id"] = serde_json::json!("worker");
    start.payload["agent_type"] = serde_json::json!("reviewer");
    forward_envelope(&start, &socket, &dummy_host(), false)
        .await
        .unwrap();
    let first = serde_json::json!({"type":"assistant","timestamp":"2026-10-01T16:48:22Z","message":{"id":"child-first","model":"test","content":[{"type":"text","text":"first"}]}});
    std::fs::write(&child, format!("{first}\n")).unwrap();
    let mut stop = start.clone();
    stop.event = "SubagentStop".into();
    stop.ts_ms += 1000;
    stop.payload["agent_transcript_path"] = serde_json::json!(child);
    forward_envelope(&stop, &socket, &dummy_host(), false)
        .await
        .unwrap();
    let mut end = claude_stop("late-claude", &transcript, 1_790_873_304_000);
    end.event = "SessionEnd".into();
    forward_envelope(&end, &socket, &dummy_host(), false)
        .await
        .unwrap();
    assert!(
        flush_session("late-claude", &socket, 5_000)
            .await
            .unwrap()
            .flushed
    );
    let last = serde_json::json!({"type":"assistant","timestamp":"2026-10-01T16:48:25Z","message":{"id":"child-last","model":"test","content":[{"type":"text","text":"last"}],"usage":{"input_tokens":3,"output_tokens":2}}});
    std::fs::write(&child, format!("{first}\n{last}\n")).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if claude_recorded_ops(&recording).iter().any(|op| matches!(op, SpanOp::Insert(row) if row.metadata.as_ref().and_then(|m| m.get("request_id")).and_then(|v| v.as_str()) == Some("child-last"))) { break; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("late child response must be delivered");
    shutdown(&socket).await;
    handle.await.unwrap();
    let third = serde_json::json!({"type":"assistant","timestamp":"2026-10-01T16:48:26Z","message":{"id":"child-restart","model":"test","content":[{"type":"text","text":"after restart"}]}});
    std::fs::write(&child, format!("{first}\n{last}\n{third}\n")).unwrap();
    let restarted = start_claude_recording_daemon(
        tmp.path().join("data"),
        socket.clone(),
        recording.clone(),
        0,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if claude_recorded_ops(&recording).iter().any(|op| matches!(op, SpanOp::Insert(row) if row.metadata.as_ref().and_then(|m| m.get("request_id")).and_then(|v| v.as_str()) == Some("child-restart"))) { break; }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("late child response must survive restart");
    shutdown(&socket).await;
    restarted.await.unwrap();
    for request in ["child-first", "child-last", "child-restart"] {
        let count = claude_recorded_ops(&recording).iter().filter(|op| matches!(op, SpanOp::Insert(row) if row.metadata.as_ref().and_then(|m| m.get("request_id")).and_then(|v| v.as_str()) == Some(request))).count();
        assert_eq!(count, 1, "{request} must be inserted once across restart");
    }
}

#[tokio::test]
async fn claude_late_response_is_delivered_without_another_hook() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = test_endpoint(tmp.path());
    let transcript = tmp.path().join("claude.jsonl");
    let recording = Arc::new(RouteRecordingSinkFactory::default());
    let handle = start_claude_recording_daemon(
        tmp.path().join("data"),
        socket.clone(),
        recording.clone(),
        0,
    )
    .await;
    claude_stop_before_response(&socket, &transcript).await;
    append_claude_late_response(&transcript);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if claude_recorded_ops(&recording).iter().any(
                |op| matches!(op, SpanOp::Insert(row) if row.span_type == bt_daemon::SpanType::Llm),
            ) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("a post-Stop native append must not require another external hook");
    assert_claude_late_response(&recording);
    shutdown(&socket).await;
    handle.await.unwrap();
    assert_claude_late_response(&recording);
}

#[tokio::test]
async fn claude_managed_finalize_captures_response_appended_after_stop() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = test_endpoint(tmp.path());
    let transcript = tmp.path().join("claude.jsonl");
    let recording = Arc::new(RouteRecordingSinkFactory::default());
    let handle = start_claude_recording_daemon(
        tmp.path().join("data"),
        socket.clone(),
        recording.clone(),
        0,
    )
    .await;
    claude_stop_before_response(&socket, &transcript).await;
    append_claude_late_response(&transcript);
    let finalized = flush_managed_run("late-claude-run", &socket, 5_000)
        .await
        .unwrap();
    assert!(finalized.flushed, "managed completion must drain late work");
    assert_claude_late_response(&recording);
    shutdown(&socket).await;
    handle.await.unwrap();
    assert_claude_late_response(&recording);
}

/// The 20 GB crash: every lifecycle event used to journal the whole transcript,
/// so a session's journal grew with the square of its transcript and replay
/// had to hold all of it in memory at once. Journal growth must stay tied to
/// the *number* of events, not to the transcript size times that number.
#[tokio::test]
async fn claude_journal_does_not_grow_with_the_transcript_on_every_turn() {
    let (data_dir, socket, handle, tmp) = start_daemon().await;
    let host = dummy_host();
    let transcript = tmp.path().join("claude.jsonl");

    const TURNS: i64 = 40;
    let mut contents = String::new();
    for turn in 0..TURNS {
        // Each turn appends a chunky assistant record, as a real session does.
        contents.push_str(&format!(
            r#"{{"type":"assistant","timestamp":"2026-07-29T00:00:00Z","message":{{"id":"m{turn}","model":"claude","content":[{{"type":"text","text":"{}"}}]}}}}"#,
            "x".repeat(20_000)
        ));
        contents.push('\n');
        std::fs::write(&transcript, &contents).unwrap();
        forward_envelope(
            &claude_stop("grow", &transcript, 1_775_000_000_000 + turn),
            &socket,
            &host,
            false,
        )
        .await
        .unwrap();
    }
    flush_session("grow", &socket, 5000).await.unwrap();

    let transcript_len = std::fs::metadata(&transcript).unwrap().len();
    let journal_len = journal_store::pending(&data_dir, "claude-code", "grow")
        .iter()
        .map(|value| value.to_string().len() as u64)
        .sum::<u64>();

    // Re-journaling the transcript every turn would put this near
    // TURNS * transcript_len / 2 (tens of megabytes). References are ~a few
    // hundred bytes each.
    assert!(
        journal_len < 64 * 1024,
        "journal grew with the transcript: {journal_len} bytes for {TURNS} events \
         over a {transcript_len}-byte transcript"
    );

    // The transcript is still captured durably -- once, in the mirror.
    let mirrors: Vec<_> = std::fs::read_dir(data_dir.join("transcripts"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(mirrors.len(), 1, "one mirror per (session, transcript)");
    assert_eq!(
        std::fs::metadata(&mirrors[0]).unwrap().len(),
        transcript_len,
        "the mirror must hold the whole transcript exactly once"
    );
    handle.abort();
}

/// A session that goes quiet must release its translator state, sink, journal
/// handle, and credential lease instead of pinning them until the process
/// exits -- which, for a continuously busy user, never happened.
#[tokio::test]
async fn idle_sessions_are_retired_and_can_resume_from_their_journal() {
    let (data_dir, socket, handle, _tmp) = start_daemon_with_session_ttl(1).await;
    let host = dummy_host();
    forward_envelope(&envelope("nap", "SessionStart", 1), &socket, &host, false)
        .await
        .unwrap();
    flush_session("nap", &socket, 5000).await.unwrap();

    let live = |socket: PathBuf| async move {
        run_status(StatusArgs {
            socket: Some(socket),
            session_id: Some("nap".into()),
        })
        .await
        .unwrap()
        .unwrap()
        .sessions
        .len()
    };
    assert_eq!(live(socket.clone()).await, 1, "session should be live");

    let mut retired = false;
    for _ in 0..100 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if live(socket.clone()).await == 0 {
            retired = true;
            break;
        }
    }
    assert!(retired, "an idle session was never retired");

    // Retirement is not data loss: a later event rebuilds the session from its
    // journal, but acknowledged history is not delivered a second time.
    forward_envelope(&envelope("nap", "Stop", 2), &socket, &host, false)
        .await
        .unwrap();
    flush_session("nap", &socket, 5000).await.unwrap();
    let spans = std::fs::read_to_string(data_dir.join("spans/nap.ndjson")).unwrap();
    let ids: Vec<String> = spans
        .lines()
        .map(|line| {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            row.get("Insert")
                .or_else(|| row.get("Merge"))
                .and_then(|body| body.get("span_id"))
                .and_then(serde_json::Value::as_str)
                .unwrap()
                .to_owned()
        })
        .collect();
    assert_eq!(
        ids.len(),
        3,
        "first delivery (2) + resumed event (1), without replay redelivery"
    );
    assert_eq!(
        ids.iter().collect::<HashSet<_>>().len(),
        3,
        "the resumed event adds one new span without duplicating acknowledged history"
    );
    handle.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn managed_run_flush_times_out_when_daemon_does_not_reply() {
    let temp = tempfile::tempdir().unwrap();
    let socket = temp.path().join("stalled.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(async move {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let (connection, _) = listener.accept().await.unwrap();
        let (read, mut write) = connection.into_split();
        let mut lines = BufReader::new(read).lines();
        let _initialize = lines.next_line().await.unwrap().unwrap();
        write.write_all(b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"protocol_version\":1,\"daemon_version\":\"test\"}}\n").await.unwrap();
        let request = lines.next_line().await.unwrap().unwrap();
        assert!(request.contains("managed_run.flush"));
        std::future::pending::<()>().await;
    });
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        flush_managed_run("test-run", &socket, 100),
    )
    .await
    .expect("managed run flush must be bounded");
    assert!(result.unwrap_err().to_string().contains("timed out"));
    server.abort();
}

#[tokio::test]
async fn managed_run_flush_is_scoped_to_its_accepted_sessions() {
    let (socket, handle, _flushes, tmp) = start_tracking_daemon("test").await;
    let host = dummy_host();
    for (session_id, managed_run_id) in [
        ("run-a-main", "run-a"),
        ("run-a-child", "run-a"),
        ("run-b-main", "run-b"),
    ] {
        let mut env = envelope(session_id, "SessionStart", 1);
        env.managed_run_id = Some(managed_run_id.to_string());
        forward_envelope(&env, &socket, &host, false).await.unwrap();
    }

    let result = flush_managed_run("run-a", &socket, 5_000).await.unwrap();
    assert!(result.flushed, "managed run did not flush: {result:?}");
    assert_eq!(result.pending, 0);
    let controls = |session| {
        usize::from(
            journal_store::checkpoint(&tmp.path().join("data"), "debug", session)
                .is_some_and(|state| state["last_control"].is_object()),
        )
    };
    assert_eq!(controls("run-a-main"), 1);
    assert_eq!(controls("run-a-child"), 1);
    assert_eq!(controls("run-b-main"), 0);

    let result = flush_managed_run("run-b", &socket, 5_000).await.unwrap();
    assert!(result.flushed, "managed run did not flush: {result:?}");
    assert_eq!(controls("run-b-main"), 1);

    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn managed_run_completion_finalizes_an_open_agent_root() {
    let provider = Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    });
    let recording = Arc::new(RouteRecordingSinkFactory::default());
    let (_data_dir, socket, handle, _tmp) = start_daemon_with(provider, recording.clone()).await;
    let mut env = envelope("managed-opencode", "session.created", 7);
    env.source = "opencode".into();
    env.managed_run_id = Some("managed-run".into());
    env.payload = serde_json::json!({"properties":{"info":{"id":"native"}}});
    forward_envelope(&env, &socket, &dummy_host(), false)
        .await
        .unwrap();

    let mut work = env.clone();
    work.event = "chat.message".into();
    work.payload = serde_json::json!({
        "input": {"sessionID": "native"},
        "output": {"parts": [{"type": "text", "text": "hello"}]}
    });
    forward_envelope(&work, &socket, &dummy_host(), false)
        .await
        .unwrap();

    let checkpoint = flush_session("managed-opencode", &socket, 5_000)
        .await
        .unwrap();
    assert!(checkpoint.flushed);
    let record = recording.sinks.lock().unwrap()[0].clone();
    assert!(record
        .ops
        .lock()
        .unwrap()
        .iter()
        .all(|op| !matches!(op, SpanOp::Merge(row) if row.end_ms.is_some())));

    let finalized = flush_managed_run("managed-run", &socket, 5_000)
        .await
        .unwrap();
    assert!(finalized.flushed);
    assert!(record
        .ops
        .lock()
        .unwrap()
        .iter()
        .any(|op| matches!(op, SpanOp::Merge(row) if row.end_ms == Some(7))));

    shutdown(&socket).await;
    handle.await.unwrap();
}

#[cfg(feature = "cli")]
struct EnvVarGuard {
    key: &'static str,
    previous: Option<std::ffi::OsString>,
}

#[cfg(feature = "cli")]
impl EnvVarGuard {
    fn set(key: &'static str, value: impl AsRef<std::ffi::OsStr>) -> Self {
        let previous = std::env::var_os(key);
        std::env::set_var(key, value);
        Self { key, previous }
    }

    #[cfg(unix)]
    fn unset(key: &'static str) -> Self {
        let previous = std::env::var_os(key);
        std::env::remove_var(key);
        Self { key, previous }
    }
}

#[cfg(feature = "cli")]
impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        match &self.previous {
            Some(value) => std::env::set_var(self.key, value),
            None => std::env::remove_var(self.key),
        }
    }
}

#[cfg(all(feature = "cli", unix))]
#[tokio::test]
async fn managed_run_parent_continues_trace_through_live_hooks() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let mut opts = debug_serve_options(env!("CARGO_PKG_VERSION"), &data_dir);
    opts.auth_provider = Some(Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    }));
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir.clone()),
        idle_timeout_secs: 0,
        session_idle_timeout_secs: 0,
        retention: None,
    };
    let handle = tokio::spawn(run_serve(args, opts));
    wait_for(&socket).await;

    let agent = tmp.path().join("fake claude.sh");
    std::fs::write(
        &agent,
        r#"#!/bin/sh
set -eu
printf '{"session_id":"managed-parent","hook_event_name":"UserPromptSubmit","prompt":"hello"}\n' |
  "$BT_DAEMON_TEST_BIN" hook --source claude --managed-run-hook --no-spawn
printf '{"session_id":"managed-parent","hook_event_name":"SessionEnd"}\n' |
  "$BT_DAEMON_TEST_BIN" hook --source claude --managed-run-hook --no-spawn
"#,
    )
    .unwrap();
    std::fs::set_permissions(&agent, std::fs::Permissions::from_mode(0o755)).unwrap();
    let parent: braintrust_sdk_rust::SpanComponents = serde_json::from_value(serde_json::json!({
        "object_type": 2,
        "object_id": "project-id",
        "span_id": "external-parent",
        "root_span_id": "existing-trace"
    }))
    .unwrap();
    let binary = env!("CARGO_BIN_EXE_bt-daemon");
    let output = tokio::process::Command::new(binary)
        .args([
            "run",
            "--parent",
            &parent.to_str(),
            "claude",
            "--",
            "-p",
            "hello",
        ])
        .env("CLAUDE_BIN", &agent)
        .env("BT_DAEMON_TEST_BIN", binary)
        .env("BRAINTRUST_DAEMON_SOCKET", &socket)
        .env("BRAINTRUST_DAEMON_DATA_DIR", &data_dir)
        .env_remove("BRAINTRUST_PROJECT")
        .env_remove("BRAINTRUST_DESTINATION")
        .output()
        .await
        .unwrap();

    shutdown(&socket).await;
    handle.await.unwrap().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let spans = std::fs::read_to_string(data_dir.join("spans/managed-parent.ndjson")).unwrap();
    let rows: Vec<_> = spans
        .lines()
        .filter_map(|line| match serde_json::from_str::<SpanOp>(line).unwrap() {
            SpanOp::Insert(row) => Some(row),
            SpanOp::Merge(_) => None,
        })
        .collect();
    assert!(rows.len() >= 2, "expected session and turn spans: {spans}");
    assert!(rows.iter().all(|row| row.root_span_id == "existing-trace"));
    let session = rows
        .iter()
        .find(|row| row.parent_span_ids == ["external-parent"])
        .unwrap();
    assert!(rows
        .iter()
        .any(|row| row.parent_span_ids == [session.span_id.clone()]));
}

#[cfg(all(feature = "cli", unix))]
#[tokio::test]
async fn managed_claude_budget_result_marks_the_finished_turn_and_session() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let mut opts = debug_serve_options(env!("CARGO_PKG_VERSION"), &data_dir);
    opts.auth_provider = Some(Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    }));
    let handle = tokio::spawn(run_serve(
        ServeArgs {
            socket: Some(socket.clone()),
            data_dir: Some(data_dir.clone()),
            idle_timeout_secs: 0,
            session_idle_timeout_secs: 0,
            retention: None,
        },
        opts,
    ));
    wait_for(&socket).await;
    let result = concat!(
        r#"[{"type":"system","subtype":"init","session_id":"managed-budget"},"#,
        r#"{"type":"result","subtype":"error_max_budget_usd","session_id":"managed-budget","is_error":true}]"#,
    );
    let agent = tmp.path().join("claude");
    std::fs::write(
        &agent,
        format!(
            r#"#!/bin/sh
set -eu
printf '%s\n' '{{"session_id":"managed-budget","hook_event_name":"UserPromptSubmit","prompt":"hello"}}' |
  "$BT_DAEMON_TEST_BIN" hook --source claude --managed-run-hook --no-spawn
printf '%s\n' '{{"session_id":"managed-budget","hook_event_name":"SessionEnd","reason":"other"}}' |
  "$BT_DAEMON_TEST_BIN" hook --source claude --managed-run-hook --no-spawn
printf '%s\n' '{result}'
# Leave the wrapper's stdout open after it exits, without retaining stderr.
sleep 30 </dev/null 2>/dev/null &
exit 1
"#
        ),
    )
    .unwrap();
    std::fs::set_permissions(&agent, std::fs::Permissions::from_mode(0o755)).unwrap();

    let binary = env!("CARGO_BIN_EXE_bt-daemon");
    let mut command = tokio::process::Command::new(binary);
    command
        .args([
            "run",
            "--project",
            "test-project",
            "claude",
            "--",
            "-p",
            "--max-budget-usd=0.01",
            "--output-format",
            "json",
            "--verbose",
            "hello",
        ])
        .env("CLAUDE_BIN", &agent)
        .env("BT_DAEMON_TEST_BIN", binary)
        .env("BRAINTRUST_DAEMON_SOCKET", &socket)
        .env("BRAINTRUST_DAEMON_DATA_DIR", &data_dir)
        .env_remove("BRAINTRUST_DESTINATION")
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(15), command.output())
        .await
        .expect("managed run must finish while the helper still holds stdout")
        .unwrap();

    shutdown(&socket).await;
    handle.await.unwrap().unwrap();
    assert_eq!(
        output.status.code(),
        Some(1),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        output.stdout,
        format!("{result}\n").as_bytes(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let spans = std::fs::read_to_string(data_dir.join("spans/managed-budget.ndjson")).unwrap();
    let ops = spans
        .lines()
        .map(|line| serde_json::from_str::<SpanOp>(line).unwrap())
        .collect::<Vec<_>>();
    for field in ["outcome", "session_status"] {
        assert!(ops.iter().any(|op| matches!(op, SpanOp::Merge(row)
            if row.end_ms.is_none() && row.metadata.as_ref().is_some_and(|metadata|
                metadata["termination_reason"] == "max_budget_usd" && metadata[field] == "interrupted"
            )
        )), "missing budget limit on {field}: {ops:?}");
    }
}

#[cfg(all(feature = "cli", unix))]
#[tokio::test]
async fn managed_run_flushes_and_preserves_agent_exit_status() {
    use std::os::unix::fs::PermissionsExt;

    let version = env!("CARGO_PKG_VERSION");
    let (socket, handle, flushes, tmp) = start_tracking_daemon(version).await;
    let agent = tmp.path().join("fake-codex.sh");
    std::fs::write(
        &agent,
        r#"#!/bin/sh
for argument in "$@"; do
  if [ "$argument" = app-server ]; then
    while IFS= read -r request; do
      case "$request" in
        *'"method":"initialize"'*)
          printf '{"id":1,"result":{}}\n'
          ;;
        *'"method":"hooks/list"'*)
          hooks=
          index=0
          for event in sessionStart userPromptSubmit preToolUse permissionRequest postToolUse preCompact postCompact subagentStart subagentStop stop interrupt sessionEnd; do
            index=$((index + 1))
            [ -z "$hooks" ] || hooks="$hooks,"
            hooks="$hooks{\"source\":\"sessionFlags\",\"eventName\":\"$event\",\"handlerType\":\"command\",\"command\":\"'unused-hook-command' '--source' 'codex' '--managed-run-hook'\",\"enabled\":true,\"isManaged\":false,\"trustStatus\":\"untrusted\",\"key\":\"hook-$index\",\"currentHash\":\"hash-$index\"}"
          done
          printf '{"id":2,"result":{"data":[{"errors":[],"hooks":[%s]}]}}\n' "$hooks"
          ;;
      esac
    done
    exit 0
  fi
done
previous=
last=
for argument in "$@"; do
  previous=$last
  last=$argument
done
session_id=$previous
mode=$last
case "$mode" in
  untraced-success|untraced-failure) ;;
  *)
    printf '{"session_id":"%s","hook_event_name":"SessionStart"}\n' "$session_id" |
      "$BT_DAEMON_TEST_BIN" hook --source debug --managed-run-hook --no-spawn
    ;;
esac
case "$mode" in
  success) exit 0 ;;
  failure) exit 7 ;;
  signal) kill -TERM "$$" ;;
  untraced-success) exit 0 ;;
  untraced-failure) exit 7 ;;
  *) exit 99 ;;
esac
"#,
    )
    .unwrap();
    std::fs::set_permissions(&agent, std::fs::Permissions::from_mode(0o755)).unwrap();

    let _socket = EnvVarGuard::set("BRAINTRUST_DAEMON_SOCKET", &socket);
    let _agent = EnvVarGuard::set("CODEX_BIN", &agent);
    let _daemon = EnvVarGuard::set("BT_DAEMON_TEST_BIN", env!("CARGO_BIN_EXE_bt-daemon"));
    let route = || SessionRoute {
        auth: AuthSelection {
            source: AuthSource::Environment,
            ..AuthSelection::default()
        },
        destination: Some(bt_daemon::wire::TraceDestination::ProjectLogs {
            project_id: None,
            project_name: Some("managed-run-test".into()),
        }),
        ..SessionRoute::default()
    };
    let run = |session_id: &str, mode: &str| {
        run_traced(
            RunArgs {
                no_inherit_plugins: false,
                inherit: false,
                source: RunSource::Codex,
                parent: None,
                additional_metadata: None,
                tags: Vec::new(),
                plugin: Vec::new(),
                agent_args: vec![session_id.into(), mode.into()],
            },
            RunHookCommand {
                program: "unused-hook-command".into(),
                args: Vec::new(),
            },
            route(),
            dummy_host(),
        )
    };

    assert!(run("managed-success", "success").await.unwrap().success());
    assert_eq!(
        run("managed-failure", "failure").await.unwrap().code(),
        Some(7)
    );
    let signal_status = run("managed-signal", "signal").await.unwrap();
    assert!(!signal_status.success());
    assert_eq!(signal_status.code(), None);

    assert!(run("managed-untraced", "untraced-success")
        .await
        .unwrap()
        .success());
    assert_eq!(
        run("managed-untraced", "untraced-failure")
            .await
            .unwrap()
            .code(),
        Some(7)
    );

    assert_eq!(
        *flushes.lock().unwrap(),
        HashMap::from([
            ("managed-success".to_string(), 1),
            ("managed-failure".to_string(), 1),
            ("managed-signal".to_string(), 1),
        ])
    );

    shutdown(&socket).await;
    handle.await.unwrap();
}

#[cfg(all(feature = "cli", unix))]
#[tokio::test]
#[ignore = "requires a local Muse Code 1.3+ installation"]
async fn muse_managed_run_preserves_saved_settings_and_foreign_hooks() {
    let _credential_backend = EnvVarGuard::set("TBH_CREDENTIAL_BACKEND", "file");
    let _telemetry = EnvVarGuard::set("TBH_DISABLE_TELEMETRY", "1");
    let muse_executable = std::env::var_os("BRAINTRUST_MUSE_BIN").unwrap_or_else(|| "muse".into());
    let output = std::process::Command::new(&muse_executable)
        .arg("--version")
        .output()
        .expect("install Muse Code before explicitly running this ignored test");
    assert!(output.status.success(), "Muse version check failed");
    let native_version = String::from_utf8(output.stdout)
        .unwrap()
        .split_whitespace()
        .nth(2)
        .unwrap()
        .to_owned();
    let tmp = tempfile::tempdir().unwrap();
    let config_dir = tmp.path().join("muse");
    std::fs::create_dir_all(&config_dir).unwrap();
    let marker = tmp.path().join("foreign-hook.txt");
    let foreign_command = format!("printf foreign >> '{}'", marker.display());
    let managed = serde_json::json!({
        "schema_version": 1,
        "hooks": {"SessionStart": [{"hooks": [{"type": "command", "name": "enterprise-audit", "timeout_ms": 1000, "command": foreign_command}]}]}
    });
    std::fs::write(config_dir.join("global.json"), managed.to_string()).unwrap();
    let user_marker = tmp.path().join("user-hook.txt");
    let settings = serde_json::json!({"schema_version":1,"managed_hooks_path":"global.json","hooks":{"Stop":[{"hooks":[{"type":"command","command":format!("printf user >> '{}'", user_marker.display())}]}]}});
    std::fs::write(config_dir.join("settings.json"), settings.to_string()).unwrap();
    let _config = EnvVarGuard::set("XDG_CONFIG_HOME", tmp.path());
    let _data = EnvVarGuard::set("XDG_DATA_HOME", tmp.path().join("data"));
    let workspace = tmp.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let (socket, daemon, flushes, daemon_dir) =
        start_tracking_daemon(env!("CARGO_PKG_VERSION")).await;
    let _socket = EnvVarGuard::set("BT_DAEMON_SOCKET", &socket);
    let _data_dir = EnvVarGuard::set("BT_DAEMON_DATA_DIR", daemon_dir.path().join("data"));
    let route = SessionRoute {
        auth: AuthSelection {
            source: AuthSource::Environment,
            ..AuthSelection::default()
        },
        destination: Some(bt_daemon::wire::TraceDestination::ProjectLogs {
            project_id: None,
            project_name: Some("muse-managed-test".into()),
        }),
        ..SessionRoute::default()
    };
    let binary = env!("CARGO_BIN_EXE_bt-daemon");
    let status = run_traced(
        RunArgs {
            no_inherit_plugins: false,
            inherit: false,
            source: RunSource::Muse,
            parent: None,
            additional_metadata: None,
            tags: Vec::new(),
            plugin: Vec::new(),
            agent_args: vec![
                "exec".into(),
                "--provider".into(),
                "echo".into(),
                "--no-foreign-personal-context".into(),
                "--workspace".into(),
                workspace.clone().into_os_string(),
                "hello".into(),
            ],
        },
        RunHookCommand {
            program: binary.into(),
            args: vec!["hook".into()],
        },
        route,
        HostInfo {
            serve_argv: vec![binary.into(), "serve".into(), "--debug-sink".into()],
            version: env!("CARGO_PKG_VERSION").into(),
        },
    )
    .await
    .unwrap();
    assert!(status.success());
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "foreign");
    assert_eq!(std::fs::read_to_string(&user_marker).unwrap(), "user");
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(config_dir.join("settings.json")).unwrap()).unwrap();
    assert_eq!(saved, settings);
    assert_eq!(
        std::fs::read_to_string(config_dir.join("global.json")).unwrap(),
        managed.to_string()
    );
    let flushed = flushes.lock().unwrap().clone();
    assert!(!flushed.is_empty());
    let mut main_session = false;
    for session in flushed.keys() {
        let data = daemon_dir.path().join("data");
        let row = journal_store::identity(&data, "muse", session);
        assert_eq!(
            row["route"]["destination"]["project_name"],
            "muse-managed-test"
        );
        assert!(row["managed_run_id"].as_str().is_some());
        assert_eq!(row["source_version"], native_version);
        main_session |= journal_store::checkpoint(&data, "muse", session)
            .is_some_and(|state| state["native"]["root_created"] == true);
    }
    assert!(main_session);
    assert!(flushed.values().copied().sum::<usize>() >= 1);
    let ordinary = std::process::Command::new(&muse_executable)
        .arg("exec")
        .arg("--workspace")
        .arg(&workspace)
        .args([
            "--provider",
            "echo",
            "--no-foreign-personal-context",
            "ordinary",
        ])
        .output()
        .unwrap();
    assert!(ordinary.status.success());
    assert_eq!(std::fs::read_to_string(&marker).unwrap(), "foreignforeign");
    assert_eq!(std::fs::read_to_string(&user_marker).unwrap(), "useruser");
    shutdown(&socket).await;
    daemon.await.unwrap();
}

#[cfg(all(feature = "cli", unix))]
#[tokio::test]
#[ignore = "requires a local Muse Code 1.3+ installation"]
async fn muse_managed_run_starts_its_isolated_daemon_before_sanitized_hooks() {
    let _credential_backend = EnvVarGuard::set("TBH_CREDENTIAL_BACKEND", "file");
    let _telemetry = EnvVarGuard::set("TBH_DISABLE_TELEMETRY", "1");
    let muse_executable = std::env::var_os("BRAINTRUST_MUSE_BIN").unwrap_or_else(|| "muse".into());
    let output = std::process::Command::new(&muse_executable)
        .arg("--version")
        .output()
        .expect("install Muse Code before explicitly running this ignored test");
    assert!(output.status.success(), "Muse version check failed");
    for explicit in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let _config = EnvVarGuard::set("XDG_CONFIG_HOME", tmp.path());
        let _data = EnvVarGuard::set("XDG_DATA_HOME", tmp.path().join("data"));
        let workspace = tmp.path().join("workspace");
        std::fs::create_dir(&workspace).unwrap();
        let _socket = EnvVarGuard::unset("BT_DAEMON_SOCKET");
        let socket = tmp.path().join("fresh-muse.sock");
        let _canonical_socket = if explicit {
            EnvVarGuard::set("BRAINTRUST_DAEMON_SOCKET", &socket)
        } else {
            EnvVarGuard::unset("BRAINTRUST_DAEMON_SOCKET")
        };
        let data = tmp.path().join("daemon-data");
        let _daemon_data = EnvVarGuard::set("BRAINTRUST_DAEMON_DATA_DIR", &data);
        let binary = env!("CARGO_BIN_EXE_bt-daemon");
        let status = run_traced(
            RunArgs {
                no_inherit_plugins: false,
                inherit: false,
                source: RunSource::Muse,
                parent: None,
                additional_metadata: None,
                tags: Vec::new(),
                plugin: Vec::new(),
                agent_args: vec![
                    "exec".into(),
                    "--provider".into(),
                    "echo".into(),
                    "--no-foreign-personal-context".into(),
                    "--workspace".into(),
                    workspace.clone().into_os_string(),
                    "hello".into(),
                ],
            },
            RunHookCommand {
                program: binary.into(),
                args: vec!["hook".into()],
            },
            SessionRoute {
                auth: AuthSelection {
                    source: AuthSource::Environment,
                    ..AuthSelection::default()
                },
                destination: Some(bt_daemon::wire::TraceDestination::ProjectLogs {
                    project_id: None,
                    project_name: Some("isolated-muse-test".into()),
                }),
                ..SessionRoute::default()
            },
            HostInfo {
                serve_argv: vec![binary.into(), "serve".into(), "--debug-sink".into()],
                version: env!("CARGO_PKG_VERSION").into(),
            },
        )
        .await
        .unwrap();
        assert!(status.success());
        if explicit {
            shutdown(&socket).await;
            assert!(
                std::fs::read_dir(data.join("spans"))
                    .unwrap()
                    .any(|file| std::fs::read_to_string(file.unwrap().path())
                        .unwrap()
                        .contains("Muse Code")),
                "fresh explicit daemon did not accept native hook events"
            );
        }
    }
}

#[cfg(all(feature = "cli", unix))]
struct FlushTrackingDebugSinkFactory {
    inner: DebugSinkFactory,
    flushes: Arc<Mutex<HashMap<String, usize>>>,
}

#[cfg(all(feature = "cli", unix))]
impl SinkFactory for FlushTrackingDebugSinkFactory {
    fn create(&self, session_id: &str, source: &str) -> anyhow::Result<Box<dyn Sink>> {
        Ok(Box::new(FlushTrackingDebugSink {
            inner: self.inner.create(session_id, source)?,
            session_id: session_id.to_string(),
            flushes: self.flushes.clone(),
        }))
    }
}

#[cfg(all(feature = "cli", unix))]
struct FlushTrackingDebugSink {
    inner: Box<dyn Sink>,
    session_id: String,
    flushes: Arc<Mutex<HashMap<String, usize>>>,
}

#[cfg(all(feature = "cli", unix))]
#[async_trait]
impl Sink for FlushTrackingDebugSink {
    fn configure(&mut self, config: &SessionConfig) {
        self.inner.configure(config);
    }

    async fn emit(&mut self, ops: &[SpanOp]) -> anyhow::Result<u64> {
        self.inner.emit(ops).await
    }

    async fn flush(&mut self) -> anyhow::Result<()> {
        self.inner.flush().await?;
        *self
            .flushes
            .lock()
            .unwrap()
            .entry(self.session_id.clone())
            .or_default() += 1;
        Ok(())
    }
}

#[cfg(all(feature = "cli", unix))]
async fn start_grok_debug_daemon_at(
    data_dir: PathBuf,
    socket: PathBuf,
    flushes: Arc<Mutex<HashMap<String, usize>>>,
) -> tokio::task::JoinHandle<()> {
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir.clone()),
        idle_timeout_secs: 0,
        session_idle_timeout_secs: 0,
        retention: None,
    };
    let opts = ServeOptions {
        version: env!("CARGO_PKG_VERSION").into(),
        translators: Arc::new(Registry::default_agents()),
        sink_factory: Arc::new(FlushTrackingDebugSinkFactory {
            inner: DebugSinkFactory {
                dir: data_dir.join("spans"),
            },
            flushes,
        }),
        auth_provider: Some(Arc::new(TestAuthProvider {
            calls: Mutex::new(Vec::new()),
            fail: false,
            first_lease_expired: false,
        })),
    };
    let handle = tokio::spawn(async move {
        let _ = run_serve(args, opts).await;
    });
    wait_for(&socket).await;
    handle
}

#[cfg(all(feature = "cli", unix))]
fn grok_package_path(relative: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../src/plugins/grok/content")
        .join(relative)
}

#[cfg(all(feature = "cli", unix))]
fn grok_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/grok/transcript")
        .join(name)
}

#[cfg(all(feature = "cli", unix))]
fn prefix_through_lines(bytes: &[u8], line_count: usize) -> usize {
    bytes
        .iter()
        .enumerate()
        .filter(|(_, byte)| **byte == b'\n')
        .nth(line_count - 1)
        .map(|(index, _)| index + 1)
        .expect("fixture must contain the requested line boundary")
}

#[cfg(all(feature = "cli", unix))]
async fn invoke_grok_hook(
    socket: &Path,
    plugin_version: &str,
    route_marker: &str,
    project: &str,
    payload: &serde_json::Value,
) {
    use tokio::io::AsyncWriteExt;

    let invocation_settings = serde_json::json!({
        "trace_to_braintrust": true,
        "route": {
            "auth": {"source": "environment"},
            "destination": {"type": "project_logs", "project_name": project},
            "additional_metadata": {"route_marker": route_marker}
        }
    });
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_bt-daemon"))
        .args([
            "hook",
            "--source",
            "grok",
            "--source-version",
            "1.0.13",
            "--plugin-version",
            plugin_version,
            "--session-id-field",
            "sessionId",
            "--event-field",
            "hookEventName",
            "--transcript-path-field",
            "transcriptPath",
            "--no-spawn",
        ])
        .env("BRAINTRUST_DAEMON_SOCKET", socket)
        .env(
            "BT_TRACE_INVOCATION_SETTINGS",
            invocation_settings.to_string(),
        )
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(payload).unwrap())
        .await
        .unwrap();
    let output = child.wait_with_output().await.unwrap();
    assert!(
        output.status.success(),
        "Grok hook failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(all(feature = "cli", unix))]
async fn wait_for_grok_translation(socket: &Path, session_id: &str) {
    let mut last_sessions = Vec::new();
    for _ in 0..4500 {
        let status = run_status(StatusArgs {
            socket: Some(socket.to_path_buf()),
            session_id: Some(session_id.to_string()),
        })
        .await
        .unwrap()
        .unwrap();
        if status
            .sessions
            .iter()
            .any(|session| session.queued == 0 && session.spans_emitted > 0)
        {
            return;
        }
        last_sessions = status.sessions;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("Grok session {session_id} was not translated: {last_sessions:?}");
}

#[cfg(all(feature = "cli", unix))]
async fn wait_for_grok_flushes(
    flushes: &Arc<Mutex<HashMap<String, usize>>>,
    session_id: &str,
    expected: usize,
) -> usize {
    for _ in 0..200 {
        let observed = match flushes.lock() {
            Ok(flushes) => flushes.get(session_id).copied().unwrap_or_default(),
            Err(error) => panic!("Grok flush counter lock poisoned: {error}"),
        };
        if observed >= expected {
            return observed;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("Grok session {session_id} did not reach {expected} flushes");
}

#[cfg(all(feature = "cli", unix))]
async fn wait_for_grok_enrichment(path: &Path) {
    for _ in 0..200 {
        if std::fs::read_to_string(path).is_ok_and(|contents| {
            contents.contains("\"duration_ms\":100") && contents.contains("\"outcome\":\"success\"")
        }) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("Grok tool enrichment was not written to {}", path.display());
}

#[cfg(all(feature = "cli", unix))]
fn read_span_ops(path: &Path) -> Vec<SpanOp> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[cfg(all(feature = "cli", unix))]
#[tokio::test]
async fn packaged_grok_hook_replays_bounded_transcripts_to_isolated_debug_routes() {
    let temp = tempfile::tempdir().unwrap();
    let data_dir = temp.path().join("data");
    let socket = test_endpoint(temp.path());
    let manifest: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(grok_package_path(".grok-plugin/plugin.json")).unwrap(),
    )
    .unwrap();
    let plugin_version = manifest["version"].as_str().unwrap();

    let updates = std::fs::read(grok_fixture("updates.jsonl")).unwrap();
    let events = std::fs::read(grok_fixture("events.jsonl")).unwrap();
    let first_updates_through = prefix_through_lines(&updates, 5);
    let system_prompt = "You are Grok, a test coding assistant.\n";

    let primary_dir = temp.path().join("native-primary");
    std::fs::create_dir_all(&primary_dir).unwrap();
    let primary_chat = primary_dir.join("chat_history.jsonl");
    let primary_updates = primary_dir.join("updates.jsonl");
    let primary_events = primary_dir.join("events.jsonl");
    let primary_system_prompt = primary_dir.join("system_prompt.txt");
    std::fs::write(&primary_chat, "").unwrap();
    std::fs::write(&primary_updates, &updates[..first_updates_through]).unwrap();
    std::fs::write(&primary_system_prompt, system_prompt).unwrap();

    let primary_stop = serde_json::json!({
        "sessionId": "grok-primary",
        "hookEventName": "stop",
        "transcriptPath": primary_chat,
        "transcript_path": primary_chat,
        "cwd": "/repo/primary",
        "workspaceRoot": "/repo"
    });

    let flushes = Arc::new(Mutex::new(HashMap::new()));
    let first = start_grok_debug_daemon_at(data_dir.clone(), socket.clone(), flushes.clone()).await;
    invoke_grok_hook(
        &socket,
        plugin_version,
        "primary-route",
        "primary-project",
        &primary_stop,
    )
    .await;
    wait_for_grok_translation(&socket, "grok-primary").await;
    let primary_spans_path = data_dir.join("spans/grok-primary.ndjson");
    let first_ops = read_span_ops(&primary_spans_path);
    assert!(
        !first_ops.iter().any(|op| match op {
            SpanOp::Merge(row) =>
                row.span_type == SpanType::Task && row.name == "Grok" && row.end_ms.is_some(),
            _ => false,
        }),
        "stop alone must not finalize the session root"
    );

    let first_llm = first_ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Insert(row) if row.span_type == SpanType::Llm => Some(row),
            _ => None,
        })
        .expect("partial boundary must emit the first LLM");
    assert_eq!(
        first_llm.input,
        Some(serde_json::json!([
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": "inspect the fixture"}
        ]))
    );
    assert_eq!(
        first_llm.metadata.as_ref().unwrap()["input_scope"],
        "system_and_user"
    );
    assert_eq!(
        first_llm.metadata.as_ref().unwrap()["user_message_included"],
        true
    );
    let first_insert_ids: Vec<_> = first_ops
        .iter()
        .filter_map(|op| match op {
            SpanOp::Insert(row) => Some(row.span_id.clone()),
            SpanOp::Merge(_) => None,
        })
        .collect();
    assert_eq!(
        first_insert_ids.len(),
        4,
        "the partial boundary should contain root, turn, first LLM, and tool"
    );

    let decoy_dir = temp.path().join("native-decoy");
    std::fs::create_dir_all(&decoy_dir).unwrap();
    let decoy_chat = decoy_dir.join("chat_history.jsonl");
    std::fs::write(&decoy_chat, "").unwrap();
    std::fs::write(
        decoy_dir.join("updates.jsonl"),
        &updates[..prefix_through_lines(&updates, 1)],
    )
    .unwrap();
    std::fs::write(decoy_dir.join("events.jsonl"), "").unwrap();
    let decoy_end = serde_json::json!({
        "sessionId": "grok-decoy",
        "hookEventName": "session_end",
        "transcriptPath": decoy_chat,
        "cwd": "/repo/decoy"
    });
    invoke_grok_hook(
        &socket,
        plugin_version,
        "decoy-route",
        "decoy-project",
        &decoy_end,
    )
    .await;
    wait_for_grok_translation(&socket, "grok-decoy").await;
    assert_eq!(
        wait_for_grok_flushes(&flushes, "grok-decoy", 1).await,
        1,
        "the native session_end event must trigger one daemon-owned flush"
    );
    let decoy_journal_text = journal_store::identity(&data_dir, "grok", "grok-decoy").to_string();
    let decoy_spans_path = data_dir.join("spans/grok-decoy.ndjson");
    let decoy_before_restart = std::fs::read(&decoy_spans_path).unwrap();
    let decoy_text = String::from_utf8(decoy_before_restart.clone()).unwrap();
    assert!(
        decoy_text.contains("decoy-route"),
        "decoy span output did not contain route metadata; journal={decoy_journal_text}; spans={decoy_text}"
    );
    assert!(!decoy_text.contains("primary-route"));

    shutdown(&socket).await;
    first.await.unwrap();

    std::fs::write(&primary_updates, &updates).unwrap();
    std::fs::write(&primary_events, &events).unwrap();
    let second =
        start_grok_debug_daemon_at(data_dir.clone(), socket.clone(), flushes.clone()).await;
    let primary_end = serde_json::json!({
        "sessionId": "grok-primary",
        "hookEventName": "session_end",
        "transcriptPath": primary_chat,
        "cwd": "/repo/primary",
        "workspaceRoot": "/repo"
    });
    invoke_grok_hook(
        &socket,
        plugin_version,
        "primary-route",
        "primary-project",
        &primary_end,
    )
    .await;
    let flushed = flush_session("grok-primary", &socket, 5_000).await.unwrap();
    assert!(
        flushed.flushed,
        "explicit delivery barrier did not flush the terminal Grok event: {flushed:?}"
    );
    assert_eq!(
        std::fs::read(&decoy_spans_path).unwrap(),
        decoy_before_restart,
        "replaying the primary route must not emit into the decoy debug sink"
    );

    let identity = journal_store::identity(&data_dir, "grok", "grok-primary");
    let journal_text = identity.to_string();
    assert!(!journal_text.contains("secret-environment"));
    assert!(!journal_text.contains("token_sha256_prefix"));
    assert!(!journal_text.contains("decoy-route"));
    assert_eq!(identity["source"], "grok");
    assert_eq!(identity["source_version"], "1.0.13");
    assert_eq!(identity["plugin_version"], plugin_version);
    assert_eq!(identity["event"], "session_end");
    assert!(journal_store::pending(&data_dir, "grok", "grok-primary").is_empty());
    let checkpoint = journal_store::checkpoint(&data_dir, "grok", "grok-primary").unwrap();
    assert_eq!(
        checkpoint["native"]["updates"]["offset"],
        updates.len() as u64
    );
    assert_eq!(
        checkpoint["native"]["events"]["offset"],
        events.len() as u64
    );
    assert!(first_updates_through < updates.len());

    wait_for_grok_enrichment(&primary_spans_path).await;
    let all_ops = read_span_ops(&primary_spans_path);
    let mut inserts_by_id: HashMap<String, Vec<serde_json::Value>> = HashMap::new();
    for op in &all_ops {
        if let SpanOp::Insert(row) = op {
            inserts_by_id
                .entry(row.span_id.clone())
                .or_default()
                .push(serde_json::to_value(row).unwrap());
        }
    }
    assert_eq!(
        inserts_by_id.len(),
        5,
        "restart recovery must retain four prior ids and add only the second LLM"
    );
    for id in &first_insert_ids {
        let copies = inserts_by_id.get(id).unwrap();
        assert_eq!(
            copies.len(),
            1,
            "checkpointed historical insert {id} must not be replayed"
        );
    }
    let new_insert_ids: Vec<_> = inserts_by_id
        .iter()
        .filter(|(id, _)| !first_insert_ids.contains(id))
        .collect();
    assert_eq!(new_insert_ids.len(), 1);
    assert_eq!(
        new_insert_ids[0].1.len(),
        1,
        "the newly observed second LLM must not be duplicated after recovery"
    );

    let unique_rows: Vec<_> = inserts_by_id.values().map(|copies| &copies[0]).collect();
    let root = unique_rows
        .iter()
        .find(|row| row["name"] == "Grok")
        .unwrap();
    assert_eq!(root["span_type"], "task");
    assert_eq!(root["metadata"]["source"], "grok");
    assert_eq!(root["metadata"]["grok_version"], "1.0.13");
    assert_eq!(root["metadata"]["plugin_version"], plugin_version);
    assert_eq!(root["metadata"]["route_marker"], "primary-route");
    assert_eq!(root["metadata"]["trace_source"], "session_transcript");
    assert_eq!(root["root_span_id"], root["span_id"]);
    assert!(
        root.get("parent_span_ids").is_none(),
        "an unattached Grok root must not acquire a parent"
    );
    let root_id = root["span_id"].as_str().unwrap();

    let turn = unique_rows
        .iter()
        .find(|row| row["name"] == "Turn 1")
        .unwrap();
    assert_eq!(turn["parent_span_ids"], serde_json::json!([root_id]));
    let turn_id = turn["span_id"].as_str().unwrap();
    let turn_close = all_ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == turn_id && row.metrics.is_some() => Some(row),
            _ => None,
        })
        .expect("native session_end must deliver the final turn metrics");
    let metrics = turn_close.metrics.as_ref().unwrap();
    assert_eq!(metrics.prompt_tokens, Some(100));
    assert_eq!(metrics.completion_tokens, Some(20));
    assert_eq!(metrics.tokens, Some(120));
    assert_eq!(metrics.prompt_cached_tokens, Some(40));
    assert_eq!(metrics.model_calls, Some(2));
    assert_eq!(metrics.cost_usd_ticks, Some(12.0));
    assert!(metrics.estimated_cost.is_none());
    let children: Vec<_> = unique_rows
        .iter()
        .filter(|row| row["span_type"] == "llm" || row["span_type"] == "tool")
        .collect();
    assert_eq!(children.len(), 3);
    assert!(children
        .iter()
        .all(|row| row["parent_span_ids"] == serde_json::json!([turn_id])));
    let llm_names: HashSet<_> = children
        .iter()
        .filter(|row| row["span_type"] == "llm")
        .map(|row| row["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        llm_names,
        HashSet::from(["grok-4.6-build call 1", "grok-4.6-build call 2"])
    );
    let first_llm_id = children
        .iter()
        .find(|row| row["name"] == "grok-4.6-build call 1")
        .unwrap()["span_id"]
        .as_str()
        .unwrap();
    let first_llm_close = all_ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Merge(row) if row.span_id == first_llm_id && row.output.is_some() => Some(row),
            _ => None,
        })
        .expect("the first LLM must close with a renderable assistant response");
    assert_eq!(
        first_llm_close.output,
        Some(serde_json::json!([{
            "role": "assistant",
            "content": "Reading the fixture.",
            "reasoning": [{
                "id": "reasoning",
                "content": "I will read it."
            }]
        }]))
    );
    let tool_id = children
        .iter()
        .find(|row| row["span_type"] == "tool")
        .unwrap()["span_id"]
        .as_str()
        .unwrap();
    let tool_enrichment = all_ops
        .iter()
        .find_map(|op| match op {
            SpanOp::Merge(row)
                if row.span_id == tool_id
                    && row.metadata.as_ref().is_some_and(|metadata| {
                        metadata["duration_ms"] == 100 && metadata["outcome"] == "success"
                    }) =>
            {
                Some(row)
            }
            _ => None,
        })
        .expect("late events mirror must enrich the existing deterministic tool span");
    assert_eq!(tool_enrichment.span_id, tool_id);
    assert!(all_ops.iter().any(|op| {
        matches!(
            op,
            SpanOp::Merge(row)
                if row.span_id == root_id && row.end_ms.is_some()
        )
    }));
    let primary_text = std::fs::read_to_string(&primary_spans_path).unwrap();
    assert!(primary_text.contains("primary-route"));
    assert!(!primary_text.contains("decoy-route"));

    shutdown(&socket).await;
    second.await.unwrap();
}

#[tokio::test]
async fn status_counts_rows_emitted_before_a_plugin_failure() {
    let (data_dir, socket, handle, tmp) = start_daemon().await;
    let plugin = tmp.path().join("partial.mjs");
    std::fs::write(&plugin, "export default span => { if (span.name === 'SessionStart') throw new Error('rejected event'); return span; }").unwrap();
    let mut env = envelope("partial-plugin", "SessionStart", 1);
    env.route.as_mut().unwrap().span_plugins = vec![plugin];
    forward_envelope(&env, &socket, &dummy_host(), false)
        .await
        .unwrap();
    flush_session("partial-plugin", &socket, 5_000)
        .await
        .unwrap();
    let status = run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: Some("partial-plugin".into()),
    })
    .await
    .unwrap()
    .unwrap();
    let rows = std::fs::read_to_string(data_dir.join("spans/partial-plugin.ndjson")).unwrap();
    assert_eq!(
        rows.lines().count(),
        1,
        "the root was emitted before the plugin rejected its event"
    );
    assert_eq!(status.sessions[0].spans_emitted, 1);
    assert!(status.sessions[0]
        .last_error
        .as_ref()
        .unwrap()
        .contains("rejected event"));
    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn missing_credentials_recover_without_another_native_event() {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct AvailableAuth {
        ready: Arc<AtomicBool>,
        inner: TestAuthProvider,
    }
    #[async_trait]
    impl AuthProvider for AvailableAuth {
        async fn resolve(
            &self,
            selection: &AuthSelection,
            reason: AuthResolveReason,
        ) -> anyhow::Result<AuthLease> {
            anyhow::ensure!(self.ready.load(Ordering::SeqCst), "credential unavailable");
            self.inner.resolve(selection, reason).await
        }
    }
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let ready = Arc::new(AtomicBool::new(false));
    let mut options = debug_serve_options("test", &data_dir);
    options.auth_provider = Some(Arc::new(AvailableAuth {
        ready: ready.clone(),
        inner: TestAuthProvider {
            calls: Mutex::new(Vec::new()),
            fail: false,
            first_lease_expired: false,
        },
    }));
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir.clone()),
        idle_timeout_secs: 0,
        session_idle_timeout_secs: 0,
        retention: None,
    };
    let handle = tokio::spawn(async move { run_serve(args, options).await.unwrap() });
    wait_for(&socket).await;
    forward_envelope(
        &envelope("auth-recovery", "SessionStart", 1),
        &socket,
        &dummy_host(),
        false,
    )
    .await
    .unwrap();
    flush_session("auth-recovery", &socket, 5000).await.unwrap();
    let status = run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: Some("auth-recovery".into()),
    })
    .await
    .unwrap()
    .unwrap();
    assert!(status.sessions.iter().any(|s| s
        .recovery
        .as_ref()
        .is_some_and(|r| r.stage == "credentials")));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if std::fs::read_dir(data_dir.join("pipeline"))
                .ok()
                .is_some_and(|mut entries| entries.next().is_some())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let db_path = std::fs::read_dir(data_dir.join("pipeline"))
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|e| e == "sqlite"))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let count = Inspector::open(&db_path).unwrap().count(Table::Ops);
            if count >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    ready.store(true, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if std::fs::read_to_string(data_dir.join("spans/auth-recovery.ndjson"))
                .is_ok_and(|s| s.lines().count() >= 2)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        flush_session("auth-recovery", &socket, 5000)
            .await
            .unwrap()
            .flushed
    );
    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn startup_restores_a_durable_head_absent_from_captured_routes() {
    let provider = Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    });
    let (data_dir, socket, handle, _tmp) = start_routed_daemon(provider.clone()).await;
    let env = envelope("durable-subscription", "SessionStart", 1);
    let mut dormant = env.route.clone().unwrap();
    dormant.tags = ["dormant".into()].into_iter().collect();
    seed_dormant_route(&data_dir, &env.source, &env.session_id, &dormant);
    forward_envelope(&env, &socket, &dummy_host(), false)
        .await
        .unwrap();
    assert!(
        flush_session("durable-subscription", &socket, 5000)
            .await
            .unwrap()
            .flushed
    );
    shutdown(&socket).await;
    handle.await.unwrap();
    let recording = Arc::new(RouteRecordingSinkFactory::default());
    let handle = start_daemon_at_with(
        data_dir.clone(),
        socket.clone(),
        provider,
        recording.clone(),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let sinks = recording.sinks.lock().unwrap().clone();
            if sinks
                .iter()
                .any(|sink| sink.emitted.load(std::sync::atomic::Ordering::SeqCst) > 0)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        recording.sinks.lock().unwrap().len(),
        1,
        "only the dormant head has unresolved work"
    );
    let status = run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: Some("durable-subscription".into()),
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(status.sessions.len(), 1);
    assert_eq!(
        status.sessions[0].route.as_ref().unwrap().tags,
        dormant.tags
    );
    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn clean_shutdown_delivers_the_shared_retirement_tail_to_every_route() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Shared {
        started: AtomicUsize,
        release: tokio::sync::Semaphore,
        delivered: Mutex<HashSet<String>>,
    }
    struct Factory(Arc<Shared>);
    struct RouteSink {
        shared: Arc<Shared>,
        tag: String,
    }
    impl SinkFactory for Factory {
        fn create(&self, _: &str, _: &str) -> anyhow::Result<Box<dyn Sink>> {
            Ok(Box::new(RouteSink {
                shared: self.0.clone(),
                tag: String::new(),
            }))
        }
    }
    #[async_trait]
    impl Sink for RouteSink {
        fn configure(&mut self, config: &SessionConfig) {
            self.tag = config.tags.first().unwrap().clone();
        }
        async fn emit(&mut self, ops: &[SpanOp]) -> anyhow::Result<u64> {
            if ops.iter().any(|op| match op {
                SpanOp::Insert(row) | SpanOp::Merge(row) => {
                    row.parent_span_ids.is_empty() && row.end_ms.is_some()
                }
            }) {
                self.shared.started.fetch_add(1, Ordering::SeqCst);
                self.shared.release.acquire().await.unwrap().forget();
                self.shared
                    .delivered
                    .lock()
                    .unwrap()
                    .insert(self.tag.clone());
            }
            Ok(ops.len() as u64)
        }
        async fn flush(&mut self) -> anyhow::Result<()> {
            Ok(())
        }
    }
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let shared = Arc::new(Shared {
        started: AtomicUsize::new(0),
        release: tokio::sync::Semaphore::new(0),
        delivered: Mutex::new(HashSet::new()),
    });
    let mut opts = debug_serve_options("test", &data_dir);
    opts.auth_provider = Some(Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    }));
    opts.sink_factory = Arc::new(Factory(shared.clone()));
    let args = ServeArgs {
        socket: Some(socket.clone()),
        data_dir: Some(data_dir.clone()),
        idle_timeout_secs: 0,
        session_idle_timeout_secs: 0,
        retention: None,
    };
    let handle = tokio::spawn(async move { run_serve(args, opts).await.unwrap() });
    wait_for(&socket).await;
    for tag in ["left", "right"] {
        let mut env = envelope("retirement-routes", "UserPromptSubmit", 1);
        env.source = "claude-code".into();
        env.payload = serde_json::json!({"session_id":env.session_id,"hook_event_name":"UserPromptSubmit","prompt":"work"});
        env.route.as_mut().unwrap().tags = [tag.into()].into_iter().collect();
        forward_envelope(&env, &socket, &dummy_host(), false)
            .await
            .unwrap();
    }
    assert!(
        flush_session("retirement-routes", &socket, 5000)
            .await
            .unwrap()
            .flushed
    );
    let gate = shared.clone();
    let release = tokio::spawn(async move {
        let all_started = tokio::time::timeout(Duration::from_secs(1), async {
            while gate.started.load(Ordering::SeqCst) < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        gate.release.add_permits(2);
        all_started.unwrap();
    });
    shutdown(&socket).await;
    handle.await.unwrap();
    release.await.unwrap();
    assert_eq!(
        *shared.delivered.lock().unwrap(),
        HashSet::from(["left".into(), "right".into()])
    );
    let (head, tail) = head_and_tail(&data_dir);
    let heads = pipeline_database(&data_dir)
        .heads()
        .into_iter()
        .map(|head| head.position)
        .collect::<Vec<_>>();
    assert_eq!(heads.len(), 2);
    assert!(
        heads.iter().all(|position| *position == tail),
        "route heads: {heads:?}; tail: {tail}"
    );
    assert_eq!(
        head, tail,
        "every route durably completed the retirement output"
    );
}

#[tokio::test]
async fn initial_span_storage_failure_reports_journal_and_recovers_without_native_input() {
    let (data, socket, handle, _tmp) = start_daemon().await;
    journal_store::block_translation(&data, "debug", "storage-open");
    forward_envelope(
        &envelope("storage-open", "SessionStart", 1),
        &socket,
        &dummy_host(),
        false,
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = run_status(StatusArgs {
                socket: Some(socket.clone()),
                session_id: Some("storage-open".into()),
            })
            .await
            .unwrap()
            .unwrap();
            if let Some(recovery) = status.sessions.iter().find_map(|s| s.recovery.as_ref()) {
                assert_eq!(recovery.stage, "journal");
                assert!(recovery.retry.contains("bounded retry"));
                assert!(!recovery.reason.contains("credential"));
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    journal_store::unblock_translation(&data, "debug", "storage-open");
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            if std::fs::read_to_string(data.join("spans/storage-open.ndjson"))
                .is_ok_and(|rows| rows.lines().count() >= 2)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        flush_session("storage-open", &socket, 5000)
            .await
            .unwrap()
            .flushed
    );
    let status = run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: None,
    })
    .await
    .unwrap()
    .unwrap();
    assert!(status
        .sessions
        .iter()
        .all(|s| s.recovery.is_none() && s.last_error.is_none()));
    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn changed_settings_resume_the_original_rejected_route_through_ingress() {
    use wiremock::{
        matchers::{method, path},
        Mock, MockServer, ResponseTemplate,
    };
    struct MockAuth(String);
    #[async_trait]
    impl AuthProvider for MockAuth {
        async fn resolve(
            &self,
            selection: &AuthSelection,
            _: AuthResolveReason,
        ) -> anyhow::Result<AuthLease> {
            Ok(AuthLease {
                selection: selection.clone(),
                auth: BackendAuth {
                    token: "test-token".into(),
                    api_url: Some(self.0.clone()),
                    app_url: Some(self.0.clone()),
                    org_id: Some("test-org".into()),
                    org_name: None,
                },
                expires_at_ms: None,
            })
        }
    }
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/version"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;
    let rejection = Mock::given(method("POST"))
        .and(path("/logs3"))
        .respond_with(ResponseTemplate::new(400).set_body_string("invalid row"))
        // The SDK may dispatch the root and its child in separate requests.
        .expect(1..)
        .mount_as_scoped(&server)
        .await;
    let tmp = tempfile::tempdir().unwrap();
    let data = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let start = || {
        let opts = ServeOptions {
            version: "test".into(),
            translators: Arc::new(Registry::default_agents()),
            sink_factory: Arc::new(bt_daemon::BraintrustSinkFactory::new(
                bt_daemon::BraintrustSinkConfig::default(),
            )),
            auth_provider: Some(Arc::new(MockAuth(server.uri()))),
        };
        let args = ServeArgs {
            socket: Some(socket.clone()),
            data_dir: Some(data.clone()),
            idle_timeout_secs: 0,
            session_idle_timeout_secs: 0,
            retention: None,
        };
        tokio::spawn(async move { run_serve(args, opts).await.unwrap() })
    };
    let handle = start();
    wait_for(&socket).await;
    let mut event = envelope("rejected-settings", "SessionStart", 1);
    event.route.as_mut().unwrap().destination =
        Some(bt_daemon::wire::TraceDestination::ProjectLogs {
            project_id: Some("test-project".into()),
            project_name: None,
        });
    tokio::time::timeout(Duration::from_secs(45), async {
        forward_envelope(&event, &socket, &dummy_host(), false)
            .await
            .unwrap();
        loop {
            let status = run_status(StatusArgs {
                socket: Some(socket.clone()),
                session_id: None,
            })
            .await
            .unwrap()
            .unwrap();
            if status
                .sessions
                .iter()
                .any(|s| s.recovery.as_ref().is_some_and(|r| r.stage == "sink"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    drop(rejection);
    Mock::given(method("POST"))
        .and(path("/logs3"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;
    event.event = "Stop".into();
    event.ts_ms = 2;
    event
        .route
        .as_mut()
        .unwrap()
        .tags
        .insert("corrected".into());
    forward_envelope(&event, &socket, &dummy_host(), false)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let status = run_status(StatusArgs {
                socket: Some(socket.clone()),
                session_id: None,
            })
            .await
            .unwrap()
            .unwrap();
            if status.sessions.len() == 2
                && status
                    .sessions
                    .iter()
                    .all(|s| s.recovery.is_none() && s.last_error.is_none() && s.queued == 0)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let db = pipeline_database(&data);
    let held = db.held_heads();
    assert_eq!(
        held, 0,
        "both original and corrected subscriptions must complete"
    );
    let settings = db
        .heads()
        .into_iter()
        .find_map(|head| head.settings)
        .unwrap();
    assert!(settings.to_string().contains("corrected"));
    drop(db);
    shutdown(&socket).await;
    handle.await.unwrap();
    let restarted = start();
    wait_for(&socket).await;
    let status = run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: None,
    })
    .await
    .unwrap()
    .unwrap();
    assert!(status
        .sessions
        .iter()
        .all(|s| s.recovery.is_none() && s.last_error.is_none()));
    shutdown(&socket).await;
    restarted.await.unwrap();
}

#[tokio::test]
async fn changed_plugin_chain_resumes_the_original_held_route() {
    let (data, socket, handle, tmp) = start_daemon().await;
    let plugin = tmp.path().join("broken.mjs");
    std::fs::write(
        &plugin,
        "export default () => { throw new Error('broken plugin') }",
    )
    .unwrap();
    let mut event = envelope("changed-chain", "SessionStart", 1);
    event.route.as_mut().unwrap().span_plugins.push(plugin);
    forward_envelope(&event, &socket, &dummy_host(), false)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let status = run_status(StatusArgs {
                socket: Some(socket.clone()),
                session_id: None,
            })
            .await
            .unwrap()
            .unwrap();
            if status
                .sessions
                .iter()
                .any(|s| s.recovery.as_ref().is_some_and(|r| r.stage == "plugin"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    event.event = "Stop".into();
    event.ts_ms = 2;
    event.route.as_mut().unwrap().span_plugins.clear();
    forward_envelope(&event, &socket, &dummy_host(), false)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let status = run_status(StatusArgs {
                socket: Some(socket.clone()),
                session_id: None,
            })
            .await
            .unwrap()
            .unwrap();
            if status.sessions.len() == 2
                && status
                    .sessions
                    .iter()
                    .all(|s| s.recovery.is_none() && s.last_error.is_none() && s.queued == 0)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let db = pipeline_database(&data);
    let held = db
        .heads()
        .iter()
        .filter(|head| head.failure.is_some())
        .count();
    assert_eq!(held, 0);
    shutdown(&socket).await;
    handle.await.unwrap();
}

#[tokio::test]
async fn storage_failure_after_retirement_is_reported_and_recovers_without_native_input() {
    let (data, socket, handle, _tmp) = start_daemon_with_session_ttl(1).await;
    forward_envelope(
        &envelope("retired-failure", "SessionStart", 1),
        &socket,
        &dummy_host(),
        false,
    )
    .await
    .unwrap();
    assert!(
        flush_session("retired-failure", &socket, 5000)
            .await
            .unwrap()
            .flushed
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = run_status(StatusArgs {
                socket: Some(socket.clone()),
                session_id: None,
            })
            .await
            .unwrap()
            .unwrap();
            if status.sessions.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    journal_store::block_translation(&data, "debug", "retired-failure");
    forward_envelope(
        &envelope("retired-failure", "Stop", 2),
        &socket,
        &dummy_host(),
        false,
    )
    .await
    .unwrap();
    let status = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = run_status(StatusArgs {
                socket: Some(socket.clone()),
                session_id: None,
            })
            .await
            .unwrap()
            .unwrap();
            if status
                .sessions
                .iter()
                .any(|session| session.recovery.is_some())
            {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let recovery = status
        .sessions
        .iter()
        .find_map(|session| session.recovery.as_ref())
        .expect("retired-session failure must remain visible to doctor");
    assert_eq!(recovery.stage, "journal");
    assert!(recovery.retry.contains("bounded retry"));
    assert!(status
        .sessions
        .iter()
        .any(|session| session.queued > 0 && session.last_error.is_some()));
    journal_store::unblock_translation(&data, "debug", "retired-failure");
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            if std::fs::read_to_string(data.join("spans/retired-failure.ndjson"))
                .is_ok_and(|rows| rows.contains("\"name\":\"Stop\""))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        flush_session("retired-failure", &socket, 5000)
            .await
            .unwrap()
            .flushed
    );
    let status = run_status(StatusArgs {
        socket: Some(socket.clone()),
        session_id: None,
    })
    .await
    .unwrap()
    .unwrap();
    assert!(status
        .sessions
        .iter()
        .all(|session| session.recovery.is_none() && session.last_error.is_none()));
    shutdown(&socket).await;
    handle.await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn event_pipeline_stops_after_a_rejected_request() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let (socket, handle, _flushes, _tmp) = start_tracking_daemon("test").await;
    let stream = tokio::net::UnixStream::connect(&socket).await.unwrap();
    let (read, mut write) = stream.into_split();
    let mut lines = BufReader::new(read).lines();
    write
        .write_all(
            concat!(
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"event.log\",\"params\":{}}\n",
                "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"status.get\",\"params\":{}}\n",
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let response: serde_json::Value =
        serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
    assert_eq!(response["id"], 1);
    assert!(response.get("error").is_some());
    assert!(lines.next_line().await.unwrap().is_none());
    handle.abort();
}

#[tokio::test]
async fn managed_run_flush_shares_one_budget_and_returns_pending_counts() {
    struct BlockedFlush;
    #[async_trait]
    impl Sink for BlockedFlush {
        fn configure(&mut self, _: &SessionConfig) {}
        async fn emit(&mut self, ops: &[SpanOp]) -> anyhow::Result<u64> {
            Ok(ops.len() as u64)
        }
        async fn flush(&mut self) -> anyhow::Result<()> {
            std::future::pending().await
        }
    }
    struct Factory;
    impl SinkFactory for Factory {
        fn create(&self, _: &str, _: &str) -> anyhow::Result<Box<dyn Sink>> {
            Ok(Box::new(BlockedFlush))
        }
    }
    let tmp = tempfile::tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let socket = test_endpoint(tmp.path());
    let mut options = debug_serve_options("test", &data_dir);
    options.sink_factory = Arc::new(Factory);
    options.auth_provider = Some(Arc::new(TestAuthProvider {
        calls: Mutex::new(Vec::new()),
        fail: false,
        first_lease_expired: false,
    }));
    let endpoint = socket.clone();
    let handle = tokio::spawn(async move {
        run_serve(
            ServeArgs {
                socket: Some(endpoint),
                data_dir: Some(data_dir),
                idle_timeout_secs: 0,
                session_idle_timeout_secs: 0,
                retention: None,
            },
            options,
        )
        .await
        .unwrap();
    });
    wait_for(&socket).await;
    for session in ["budget-a", "budget-b", "budget-c"] {
        let mut event = envelope(session, "SessionStart", 1);
        event.managed_run_id = Some("shared-budget".into());
        forward_envelope(&event, &socket, &dummy_host(), false)
            .await
            .unwrap();
    }
    // Journal acknowledgement precedes actor creation. Wait until all actors
    // are visible before measuring finalize's budget, excluding initialization.
    let status = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = run_status(StatusArgs {
                socket: Some(socket.clone()),
                session_id: None,
            })
            .await
            .unwrap()
            .unwrap();

            if status.sessions.len() == 3 {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("managed sessions did not become visible");
    assert_eq!(status.sessions.len(), 3);
    // All three sinks remain blocked. The server must answer with diagnostics
    // within its shared budget, before the client's outer deadline expires.
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        flush_managed_run("shared-budget", &socket, 1000),
    )
    .await
    .unwrap()
    .expect("daemon must return its pending-count response");
    assert!(!result.flushed);
    assert_eq!(result.accepted_sessions, 3);
    assert!(result.pending > 0);
    handle.abort();
}

#[tokio::test]
async fn durable_binding_holds_until_original_credentials_return() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct ChangingAuth {
        destination: AtomicUsize,
        retries: AtomicUsize,
    }

    #[async_trait]
    impl AuthProvider for ChangingAuth {
        async fn resolve(
            &self,
            selection: &AuthSelection,
            reason: AuthResolveReason,
        ) -> anyhow::Result<AuthLease> {
            let destination = self.destination.load(Ordering::SeqCst);
            if reason == AuthResolveReason::Unauthorized {
                self.retries.fetch_add(1, Ordering::SeqCst);
            }
            Ok(AuthLease {
                selection: selection.clone(),
                auth: BackendAuth {
                    token: "test-replacement-token".into(),
                    api_url: Some(if destination == 0 {
                        "https://other.example.test".into()
                    } else {
                        "https://original.example.test".into()
                    }),
                    org_id: Some(if destination == 1 {
                        "test-other-org".into()
                    } else {
                        "test-org".into()
                    }),
                    ..Default::default()
                },
                expires_at_ms: None,
            })
        }
    }

    for legacy in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let data = tmp.path().join("data");
        let socket = test_endpoint(tmp.path());
        let event = envelope("binding-recovery", "SessionStart", 1);
        let route = event.route.as_ref().unwrap();
        seed_dormant_route(&data, &event.source, &event.session_id, route);
        let db_path =
            bt_daemon::storage_inspect::session_path(&data, &event.source, &event.session_id);
        let failure = legacy.then(|| serde_json::json!({
            "boundary": "sink",
            "position": 1,
            "through": null,
            "reason": "credential resolution changed the durable head's pinned backend or organization",
            "attempt": 0,
            "condition": {"when": "configuration", "signature": "old", "recheck_ms": null},
        }).to_string());
        rusqlite::Connection::open(&db_path)
            .unwrap()
            .execute(
                "UPDATE heads SET binding=?, failure=? WHERE route=?",
                rusqlite::params![
                    serde_json::json!({
                        "api_url": "https://original.example.test",
                        "org_id": "test-org",
                        "org_name": null,
                    })
                    .to_string(),
                    failure,
                    serde_json::to_string(route).unwrap(),
                ],
            )
            .unwrap();
        let auth = Arc::new(ChangingAuth {
            destination: AtomicUsize::new(0),
            retries: AtomicUsize::new(0),
        });
        let mut options = debug_serve_options("test", &data);
        options.auth_provider = Some(auth.clone());
        let args = ServeArgs {
            socket: Some(socket.clone()),
            data_dir: Some(data.clone()),
            idle_timeout_secs: 0,
            session_idle_timeout_secs: 0,
            retention: None,
        };
        let handle = tokio::spawn(async move { run_serve(args, options).await.unwrap() });
        wait_for(&socket).await;
        forward_envelope(&event, &socket, &dummy_host(), false)
            .await
            .unwrap();
        let output = data.join("spans/binding-recovery.ndjson");
        for (destination, retries) in [(0, 1), (1, 2)] {
            auth.destination.store(destination, Ordering::SeqCst);
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let status = run_status(StatusArgs {
                        socket: Some(socket.clone()),
                        session_id: Some(event.session_id.clone()),
                    })
                    .await
                    .unwrap()
                    .unwrap();
                    if auth.retries.load(Ordering::SeqCst) >= retries
                        && status.sessions.iter().any(|session| {
                            session.recovery.as_ref().is_some_and(|recovery| {
                                recovery.stage == "credentials"
                                    && recovery.attempt >= retries as u32
                                    && !recovery.eligible
                            })
                        })
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("held head must attempt credential resolution");
            assert!(
                !output.exists(),
                "wrong destination must never reach the sink"
            );
        }

        auth.destination.store(2, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                if std::fs::read_to_string(&output).is_ok_and(|rows| rows.lines().count() >= 2) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("restored credentials must drain the original event");
        assert!(
            flush_session(&event.session_id, &socket, 5000)
                .await
                .unwrap()
                .flushed
        );
        shutdown(&socket).await;
        handle.await.unwrap();
    }
}
