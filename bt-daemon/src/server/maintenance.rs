//! Background maintenance: retention GC, idle-session retirement, the idle
//! watchdog, and draining on shutdown.

use super::*;
use futures::TryStreamExt;

/// The retention `serve` uses unless told otherwise.
#[cfg(test)]
pub(super) const RETENTION: Duration = crate::args::DEFAULT_RETENTION;

/// How often that retention is enforced while the daemon keeps running.
pub(super) const GC_INTERVAL: Duration = Duration::from_secs(60 * 60);

pub(super) async fn collect_garbage(daemon: &Daemon) {
    collect_sessions(daemon).await;
    // Delivery is acknowledged by SpanOp heads; ledgers from earlier daemons
    // hold nothing a current pipeline reads.
    match tokio::fs::remove_dir_all(daemon.data_dir.join("delivery-ledger")).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => tracing::warn!(%error, "legacy delivery ledger cleanup failed"),
    }
    journal::gc_old_managed_runs(&daemon.data_dir, daemon.retention).await;
    // Protect references held by every retained session, including sessions
    // still inside retention and sessions with no registered heads.
    let Ok(protected) = retained_references(&daemon.data_dir).await else {
        return;
    };
    crate::transcript_mirror::gc_old_mirrors(&daemon.data_dir, daemon.retention, &protected).await;
    gc_old_correlation_dir(
        &daemon.data_dir.join("correlation"),
        daemon.retention,
        &protected,
    )
    .await;
    gc_old_correlation_dir(
        &daemon.data_dir.join("correlation/parents"),
        daemon.retention,
        &protected,
    )
    .await;
}

async fn old(path: &std::path::Path, age: Duration) -> bool {
    tokio::fs::metadata(path)
        .await
        .ok()
        .and_then(|m| m.modified().ok())
        .and_then(|modified| SystemTime::now().duration_since(modified).ok())
        .is_some_and(|elapsed| elapsed > age)
}

async fn collect_sessions(daemon: &Daemon) {
    let Ok(sessions) = crate::collections::SessionStorage::all(&daemon.data_dir).await else {
        return;
    };
    for path in sessions {
        if let Err(error) = collect_session(daemon, &path).await {
            tracing::warn!(%error, path = %path.display(), "session storage cleanup failed");
        }
    }
}

/// Remove the storage of a cold source session that owes nothing: every
/// captured event is translated and every route has delivered every SpanOp.
/// A session with live actors, queued captures or active tools is retained.
pub(super) async fn collect_session(daemon: &Daemon, path: &std::path::Path) -> anyhow::Result<()> {
    // Inspection must never create storage for a session that has none.
    if !tokio::fs::try_exists(path).await? {
        return Ok(());
    }
    let session = crate::collections::SessionStorage::at(path).await?;
    let Some((source, session_id)) = session.status().await?.owner() else {
        // Output storage that no captured input ever claimed has no owner to
        // complete it. Keep it only while it may still be in use.
        drop(session);
        if old(path, daemon.retention).await {
            crate::collections::SessionStorage::remove(path).await?;
        }
        return Ok(());
    };
    // A route that has delivered nothing for the whole retention period, such
    // as one whose spans its destination keeps rejecting, is expired below.
    // Stop its delivery first; retirement takes the session lock itself.
    for route in session.stalled(daemon.retention).await? {
        let Ok(key) = DeliveryKey::new(&source, &session_id, &route) else {
            continue;
        };
        if daemon.sessions.lock().contains_key(&key) {
            daemon.retire_session(&key).await;
        }
    }
    let namespace = crate::ids::session_namespace(&source, &session_id);
    let lock = daemon.session_lock(&source, &session_id);
    let _guard = lock.lock().await;
    let queued = daemon.pending_sessions.lock().values().any(|state| {
        state
            .events
            .iter()
            .any(|event| event.env.source == source && event.env.session_id == session_id)
    });
    if queued {
        return Ok(());
    }
    // A session that never ends keeps only what it still uses: expire stale
    // capture identities, finished span metadata and stuck routes, even
    // while the session is live.
    let live: Vec<String> = daemon
        .sessions
        .lock()
        .keys()
        .filter(|key| key.source == source && key.session_id == session_id)
        .map(|key| key.route.clone())
        .collect();
    session.expire(daemon.retention, live).await?;
    session.compact().await?;
    if daemon.open_storage.lock().contains_key(&namespace)
        || daemon.translations.lock().contains_key(&namespace)
    {
        return Ok(());
    }
    let routes = session.routes().await?;
    if routes.iter().any(|route| {
        DeliveryKey::new(&source, &session_id, route)
            .is_ok_and(|key| daemon.correlation.has_active_tools(&key.correlation_key()))
    }) {
        return Ok(());
    }
    // Delivered payloads are already gone. What remains is the translator
    // continuation and span metadata a resumed session needs to extend its
    // trace instead of re-creating it, so keep it until the session goes cold.
    // Output that no destination ever subscribed to can never be delivered.
    let complete = routes.is_empty() || session.complete().await?;
    if !complete || session.status().await?.idle_for <= daemon.retention {
        return Ok(());
    }
    drop(session);
    if crate::collections::SessionStorage::remove(path).await? {
        tracing::debug!(session_id = %session_id, "completed session storage removed");
    }
    Ok(())
}

async fn retained_references(data_dir: &std::path::Path) -> anyhow::Result<HashSet<PathBuf>> {
    fn mirrors(value: &Value, protected: &mut HashSet<PathBuf>) {
        match value {
            Value::Object(fields) => {
                for (key, value) in fields {
                    if key == "mirror" {
                        if let Some(path) = value.as_str() {
                            protected.insert(path.into());
                        }
                    }
                    mirrors(value, protected);
                }
            }
            Value::Array(values) => {
                for value in values {
                    mirrors(value, protected);
                }
            }
            _ => {}
        }
    }
    // Consumed event records no longer own transcript or correlation references.
    // Their durable continuation and source identity take over that ownership.
    fn checkpoint_paths(value: &Value, root: &std::path::Path, protected: &mut HashSet<PathBuf>) {
        match value {
            Value::String(value) if std::path::Path::new(value).starts_with(root) => {
                protected.insert(value.into());
            }
            Value::Object(fields) => {
                for (key, value) in fields {
                    if std::path::Path::new(key).starts_with(root) {
                        protected.insert(key.into());
                    }
                    checkpoint_paths(value, root, protected);
                }
            }
            Value::Array(values) => {
                for value in values {
                    checkpoint_paths(value, root, protected);
                }
            }
            _ => {}
        }
    }
    let mut protected = HashSet::new();
    for path in crate::collections::SessionStorage::all(data_dir).await? {
        let session = crate::collections::SessionStorage::at(&path).await?;
        let Some(identity) = session.identity().await? else {
            continue;
        };
        mirrors(&identity.payload, &mut protected);
        let tail = session.status().await?.event_tail;
        let mut events = std::pin::pin!(session.read(0, tail).events());
        while let Some(event) = events.try_next().await? {
            mirrors(&event.payload, &mut protected);
        }
        let env = identity.into_envelope();
        let key = automatic_link_key(&env);
        protected.insert(correlation_state_path(data_dir, &key));
        protected.insert(active_parent_snapshot_path(data_dir, &key));
        if let Some(bytes) = session.continuation().await? {
            checkpoint_paths(
                &serde_json::from_slice(&bytes)?,
                &data_dir.join("transcripts"),
                &mut protected,
            );
        }
        for route in session.routes().await? {
            let key = DeliveryKey::new(&env.source, &env.session_id, &route)?.correlation_key();
            protected.insert(correlation_state_path(data_dir, &key));
            protected.insert(active_parent_snapshot_path(data_dir, &key));
        }
    }
    Ok(protected)
}

async fn gc_old_correlation_dir(
    dir: &std::path::Path,
    age: Duration,
    protected: &HashSet<PathBuf>,
) {
    let Ok(mut entries) = tokio::fs::read_dir(dir).await else {
        return;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        if !protected.contains(&entry.path())
            && entry.file_type().await.is_ok_and(|kind| kind.is_file())
            && old(&entry.path(), age).await
        {
            let _ = tokio::fs::remove_file(entry.path()).await;
        }
    }
}

/// Retire delivery pipelines that have gone quiet. Without this, every session
/// the daemon ever saw keeps its translator state, sink handles, and journal
/// file handle alive until the process exits — which for a continuously busy
/// user is never, since the idle watchdog needs *all* sessions quiet.
pub(super) fn spawn_session_reaper(daemon: Arc<Daemon>, idle_timeout: Duration) {
    if idle_timeout.is_zero() {
        return; // 0 disables retirement (useful in tests)
    }
    tokio::spawn(async move {
        let tick = (idle_timeout / 4).max(Duration::from_secs(1));
        loop {
            tokio::select! {
                _ = daemon.shutdown.notified() => return,
                _ = tokio::time::sleep(tick) => {}
            }
            for key in daemon.idle_sessions(idle_timeout) {
                daemon.retire_session(&key).await;
            }
        }
    });
}

pub(super) fn spawn_gc(daemon: Arc<Daemon>) {
    tokio::spawn(async move {
        // Retention may scan old transcripts. Start it after recovery releases
        // live ingress, so it cannot delay resuming an active source session.
        collect_garbage(&daemon).await;
        loop {
            tokio::select! {
                _ = daemon.shutdown.notified() => return,
                _ = tokio::time::sleep(GC_INTERVAL) => {}
            }
            collect_garbage(&daemon).await;
            daemon
                .correlation
                .prune_retired(crate::process::process_is_alive);
        }
    });
}

pub(super) fn spawn_idle_watchdog(daemon: Arc<Daemon>, idle_timeout: Duration) {
    if idle_timeout.is_zero() {
        return; // 0 disables the watchdog (useful in tests)
    }
    tokio::spawn(async move {
        let tick = (idle_timeout / 4).max(Duration::from_secs(1));
        loop {
            tokio::select! {
                _ = daemon.shutdown.notified() => return,
                _ = tokio::time::sleep(tick) => {}
            }
            let idle_for = daemon.last_activity.lock().elapsed();
            if idle_for >= idle_timeout
                && daemon.total_queued() == 0
                && !daemon.correlation.has_any_active_tools()
                && daemon.begin_quiesce()
            {
                tracing::info!("idle for {:?}; shutting down", idle_for);
                daemon.trigger_shutdown();
                return;
            }
        }
    });
}

pub(super) async fn drain_all(daemon: &Arc<Daemon>) {
    let mut drained = daemon.drained.lock().await;
    if *drained {
        return;
    }
    daemon.begin_quiesce();
    // Wait for captures that could still enqueue, then let later hooks
    // append directly to their journals while the old pipeline drains.
    drop(daemon.capture_gate.write().await);
    loop {
        drain_pipelines(daemon).await;
        let late_captures = {
            let _capture_guard = daemon.capture_gate.write().await;
            let mut buffer = daemon.capture_buffer.lock();
            if buffer.deferred.is_empty() {
                // Seal capture and stop accepting connections at the same
                // boundary as the last empty check.
                daemon.trigger_shutdown();
                break;
            }
            std::mem::take(&mut buffer.deferred)
        };
        if let Err(error) = replay_capture_ranges(daemon, &late_captures).await {
            tracing::warn!(%error, "late captures retained for recovery during shutdown");
            daemon.trigger_shutdown();
            break;
        }
    }
    let (reply, done) = oneshot::channel();
    if daemon
        .ingress_tx
        .send(super::ingress::IngressMsg::Stop(reply))
        .await
        .is_ok()
    {
        let _ = done.await;
    }
    *drained = true;
}

async fn drain_pipelines(daemon: &Arc<Daemon>) {
    // Captures already acknowledged may still be waiting to register their
    // transcript paths in ingress. Observe only after those have dispatched.
    daemon.settle_ingress().await;
    daemon.observe_claude_transcripts(None, true).await;
    daemon.settle_ingress().await;
    if let Err(error) = resolve_pending_sessions(daemon, |_| true).await {
        tracing::warn!(%error, "pending correlation events retained for recovery during shutdown");
    }
    // Publish each source's retirement boundary once, then give every route
    // a chance to consume it before its actor stops.
    let sources: Vec<_> = daemon
        .translations
        .lock()
        .iter()
        .map(|(key, source)| (key.clone(), source.clone()))
        .collect();
    let mut targets = HashMap::new();
    for (key, source) in sources {
        if let Ok(tail) = source
            .control(crate::pipeline::input::ControlKind::Retire)
            .await
        {
            targets.insert(key, tail);
        }
    }
    let sessions: Vec<_> = daemon
        .sessions
        .lock()
        .iter()
        .map(|(key, session)| (key.clone(), session.clone()))
        .collect();
    let mut draining = tokio::task::JoinSet::new();
    for (key, session) in sessions {
        let target = targets
            .get(&crate::ids::session_namespace(&key.source, &key.session_id))
            .copied();
        draining.spawn(async move { session.shutdown_through(target).await });
    }
    while let Some(result) = draining.join_next().await {
        if let Err(error) = result {
            tracing::warn!(%error, "route shutdown failed");
        }
    }
    let sources: Vec<_> = daemon.translations.lock().values().cloned().collect();
    for source in sources {
        source.shutdown().await;
    }
    daemon.sessions.lock().clear();
    daemon.translations.lock().clear();
    daemon.source_inputs.lock().clear();
}

/// Is a live daemon answering at the endpoint? Connect and expect any line
/// back from a well-formed `initialize`.
pub(super) async fn probe_alive(endpoint: &std::path::Path) -> bool {
    let Ok(stream) = transport::connect(endpoint).await else {
        return false;
    };
    let (read_half, mut write_half) = tokio::io::split(stream);
    let init = Request::new(
        crate::wire::RequestId::Int(0),
        method::INITIALIZE,
        serde_json::json!({
            "protocol_version": PROTOCOL_VERSION,
            "client": { "source": "probe" }
        }),
    );
    let Ok(mut line) = Message::Request(init).to_line() else {
        return false;
    };
    line.push('\n');
    if write_half.write_all(line.as_bytes()).await.is_err() {
        return false;
    }
    let mut lines = BufReader::new(read_half).lines();
    matches!(
        tokio::time::timeout(Duration::from_secs(1), lines.next_line()).await,
        Ok(Ok(Some(_)))
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::cursor::Cursor;
    use crate::{
        translate::{SpanOp, SpanRow},
        wire::Envelope,
    };

    #[allow(dead_code)]
    mod distributed_fixture {
        use crate as bt_daemon;
        include!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/support/distributed.rs"
        ));
    }

    use super::super::recovery::tests::TestAuth;

    fn event(session: &str, route: SessionRoute) -> Envelope {
        Envelope {
            source: "debug".into(),
            session_id: session.into(),
            event: "event".into(),
            ts_ms: 1,
            payload: serde_json::json!({}),
            route: Some(route),
            config: None,
            capture: None,
            managed_run_id: None,
            plugin_version: None,
            source_version: None,
        }
    }

    fn paused_ingress(root: &std::path::Path) -> (Arc<Daemon>, oneshot::Sender<()>) {
        let (ready, startup) = oneshot::channel();
        (
            Daemon::new_with_startup(
                debug_serve_options("test", root),
                root.into(),
                Some(startup),
                RETENTION,
                crate::system_trace_config::fixed(Vec::new()),
            ),
            ready,
        )
    }

    #[tokio::test]
    async fn hook_acknowledges_capture_and_reports_only_its_own_auth_failure() {
        let tmp = tempfile::tempdir().unwrap();
        let (daemon, ready) = paused_ingress(tmp.path());
        let mut hook = event("session", SessionRoute::default());
        hook.source = "claude-code".into();
        hook.event = "Stop".into();
        let key =
            DeliveryKey::new(&hook.source, &hook.session_id, hook.route.as_ref().unwrap()).unwrap();
        daemon.record_auth_error(&key, &hook.source, "private auth error".into());

        async fn send(daemon: &Arc<Daemon>, env: &Envelope) -> crate::wire::EventLogResult {
            let request = crate::wire::Request::new(
                crate::wire::RequestId::Int(1),
                crate::wire::method::EVENT_LOG,
                serde_json::to_value(env).unwrap(),
            );
            let response = super::super::rpc::handle_request(daemon, request, &mut None).await;
            serde_json::from_value(response.result.unwrap()).unwrap()
        }

        let result = send(&daemon, &hook).await;
        assert!(result.accepted);
        assert_eq!(result.warning, Some(crate::wire::HookWarning::Credentials));

        let mut other = hook.clone();
        other.session_id = "other".into();
        assert_eq!(send(&daemon, &other).await.warning, None);
        other = hook.clone();
        for event in ["SessionStart", "UserPromptSubmit", "PreToolUse"] {
            other.event = event.into();
            let result = send(&daemon, &other).await;
            assert!(result.accepted);
            assert_eq!(result.warning, None, "{event}");
        }

        daemon.auth_errors.lock().remove(&key);
        assert_eq!(send(&daemon, &hook).await.warning, None);

        let linked_route = SessionRoute {
            destination: Some(crate::wire::TraceDestination::ProjectLogs {
                project_id: Some("parent-project".into()),
                project_name: None,
            }),
            ..Default::default()
        };
        let correlation_key = key.correlation_key();
        daemon
            .automatic_links
            .lock()
            .insert(correlation_key.clone(), linked_route.clone());
        let linked_key = DeliveryKey::new(&hook.source, &hook.session_id, &linked_route).unwrap();
        daemon.record_auth_error(&linked_key, &hook.source, "linked auth error".into());
        assert_eq!(
            send(&daemon, &hook).await.warning,
            Some(crate::wire::HookWarning::Credentials)
        );
        daemon.auth_errors.lock().remove(&linked_key);

        use crate::pipeline::recovery::{Boundary, Failure};
        daemon.pending_sessions.lock().insert(
            correlation_key.clone(),
            super::super::correlation_store::PendingSession {
                linked_route: Some(linked_route),
                recovery: Some(Failure::delay(
                    Boundary::Journal,
                    1,
                    "correlation save failed".into(),
                    0,
                )),
                ..Default::default()
            },
        );
        assert_eq!(
            send(&daemon, &hook).await.warning,
            Some(crate::wire::HookWarning::Delivery)
        );
        daemon.pending_sessions.lock().remove(&correlation_key);

        ready.send(()).unwrap();
        drain_all(&daemon).await;
    }

    /// Exercise startup with a persisted Claude backlog and live control RPCs.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "manual recovery responsiveness diagnostic"]
    async fn sdk897_actual_recovery() {
        let tmp = tempfile::tempdir().unwrap();
        let turns = std::env::var("SDK897_TURNS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(1200);
        let (events, transcript_bytes) =
            crate::pipeline::translation::tests::sdk897_backlog_events(tmp.path(), turns, 2048);
        let storage =
            crate::collections::SessionStorage::open(tmp.path(), "claude-code", "checkpoint")
                .await
                .unwrap();
        let route = SessionRoute {
            destination: Some(crate::wire::TraceDestination::ProjectLogs {
                project_id: Some("project".into()),
                project_name: None,
            }),
            ..Default::default()
        };
        for mut event in events {
            event.route = Some(route.clone());
            storage.append(&event, None).await.unwrap().unwrap();
        }
        let initial = storage.status().await.unwrap();
        assert!(initial.event_tail > initial.translated_through);
        let socket = tmp.path().join("daemon.sock");
        let args = crate::args::ServeArgs {
            socket: Some(socket.clone()),
            data_dir: Some(tmp.path().into()),
            idle_timeout_secs: 0,
            session_idle_timeout_secs: 0,
            retention: None,
        };
        let mut options = debug_serve_options("test", tmp.path());
        options.auth_provider = Some(Arc::new(TestAuth));
        let started = Instant::now();
        let server = tokio::spawn(super::super::run_serve(args, options));
        tokio::time::timeout(Duration::from_secs(20), async {
            while !socket.exists() {
                tokio::task::yield_now().await;
            }
            while storage.status().await.unwrap().translated_through == initial.translated_through {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("recovery did not start");
        let before = storage.status().await.unwrap();
        let status = tokio::time::timeout(
            Duration::from_secs(2),
            crate::run_status(crate::args::StatusArgs {
                socket: Some(socket.clone()),
                session_id: None,
            }),
        )
        .await;
        let after = storage.status().await.unwrap();
        println!("actual_recovery turns={turns} transcript_bytes={transcript_bytes} event_tail={} before={} after={} status_returned={} elapsed_ms={}", initial.event_tail, before.translated_through, after.translated_through, status.is_ok(), started.elapsed().as_millis());
        if status.is_err() {
            assert!(
                after.translated_through > before.translated_through,
                "recovery made no progress during status request"
            );
        }
        let shutdown =
            tokio::time::timeout(Duration::from_secs(2), crate::shutdown_daemon(&socket)).await;
        println!(
            "shutdown_returned={} elapsed_ms={}",
            shutdown.is_ok(),
            started.elapsed().as_millis()
        );
        let result = tokio::time::timeout(Duration::from_secs(300), server)
            .await
            .expect("daemon did not finish")
            .unwrap();
        result.unwrap();
        println!("daemon_finished_ms={}", started.elapsed().as_millis());
    }

    /// Run with `cargo test --lib sdk897_control_plane -- --ignored --nocapture`.
    /// Holding the recovery gate makes the control RPC behavior deterministic.
    #[tokio::test]
    #[ignore = "manual recovery responsiveness diagnostic"]
    async fn sdk897_control_plane() {
        let mut timely = Vec::new();
        for method_name in [
            crate::wire::method::STATUS_GET,
            crate::wire::method::DAEMON_SHUTDOWN,
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let (daemon, ready) = paused_ingress(tmp.path());
            let request = crate::wire::Request::new(
                crate::wire::RequestId::Int(1),
                method_name,
                serde_json::json!({}),
            );
            let mut client = None;
            let response = tokio::time::timeout(
                Duration::from_millis(250),
                super::super::rpc::handle_request(&daemon, request, &mut client),
            )
            .await;
            let returned = response.is_ok_and(|response| response.error.is_none());
            println!("{method_name}: returned_before_recovery={returned}");
            timely.push(returned);
            ready.send(()).unwrap();
            drain_all(&daemon).await;
        }
        #[cfg(unix)]
        {
            let tmp = tempfile::tempdir().unwrap();
            let (daemon, ready) = paused_ingress(tmp.path());
            let socket = tmp.path().join("daemon.sock");
            let listener = tokio::net::UnixListener::bind(&socket).unwrap();
            let server_daemon = daemon.clone();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let _ = super::super::rpc::serve_connection(server_daemon, stream).await;
            });
            let host = crate::HostInfo {
                serve_argv: Vec::new(),
                version: "newer-test-version".into(),
            };
            let capture = event("handover", SessionRoute::default());
            let result = tokio::time::timeout(
                Duration::from_millis(250),
                crate::forward_envelope(&capture, &socket, &host, false),
            )
            .await;
            assert!(
                matches!(result, Ok(Ok(()))),
                "hook must capture before handover"
            );
            let storage = crate::collections::SessionStorage::open(tmp.path(), "debug", "handover")
                .await
                .unwrap();
            assert!(
                storage.status().await.unwrap().event_tail > 0,
                "capture must be durable before recovery finishes"
            );
            let returned = result.is_ok();
            println!("hook.handover: returned_before_recovery={returned}");
            timely.push(returned);
            ready.send(()).unwrap();
            server.await.unwrap();
            drain_all(&daemon).await;
        }
        if std::env::var_os("SDK897_EXPECT_RESPONSIVE").is_some() {
            assert!(
                timely.into_iter().all(|returned| returned),
                "control RPC blocked behind recovery"
            );
        }
    }

    #[tokio::test]
    async fn concurrent_recovery_and_dispatch_share_one_source_producer() {
        let f = crate::pipeline::translation::tests::SourceFixture::new("debug").await;
        f.source.shutdown().await;
        let (daemon, ready) = paused_ingress(&f.options.data_dir);
        let start = Arc::new(tokio::sync::Barrier::new(8));
        let mut opening = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let daemon = daemon.clone();
            let start = start.clone();
            opening.spawn(async move {
                start.wait().await;
                daemon
                    .translation_for(&event("checkpoint", SessionRoute::default()))
                    .await
                    .unwrap()
            });
        }
        let first = opening.join_next().await.unwrap().unwrap();
        while let Some(source) = opening.join_next().await {
            assert!(
                Arc::ptr_eq(&first, &source.unwrap()),
                "source initialization must have one owner"
            );
        }
        ready.send(()).unwrap();
        drain_all(&daemon).await;
    }

    #[tokio::test]
    async fn capture_is_durable_during_startup_and_recovery_stops_before_it() {
        let tmp = tempfile::tempdir().unwrap();
        let mut env = event("resuming", SessionRoute::default());
        let events =
            crate::collections::SessionStorage::open(tmp.path(), &env.source, &env.session_id)
                .await
                .unwrap();
        let old_end = events.append(&env, None).await.unwrap().unwrap().through;
        let (daemon, ready) = paused_ingress(tmp.path());
        env.ts_ms = 2;
        env.event = "next".into();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), daemon.capture_event(env))
                .await
                .unwrap()
                .unwrap()
        );
        let tail = events.status().await.unwrap().event_tail;
        let captured: Vec<_> = events
            .read(0, tail)
            .events()
            .map_ok(|event| event.event)
            .try_collect()
            .await
            .unwrap();
        assert!(captured.iter().any(|event| event == "next"));
        assert!(daemon.translations.lock().is_empty());
        assert!(
            daemon.source_inputs.lock().is_empty(),
            "capture must retain live payloads only in the bounded ingress queue"
        );
        let recovered = discover_unprocessed_journals(&daemon).await;
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].journal_through, old_end);
        for event in recovered {
            dispatch_ingress_event(&daemon, event).await;
        }
        drain_capture_buffer(&daemon).await.unwrap();
        ready.send(()).unwrap();
        daemon.settle_ingress().await;
        let source = daemon.translations.lock().values().next().unwrap().clone();
        assert!(source.barrier().await.unwrap() > 0);
        assert_eq!(
            events.status().await.unwrap().translated_through,
            events.status().await.unwrap().event_tail
        );
        drain_all(&daemon).await;
    }

    #[tokio::test]
    async fn repeated_overflow_preserves_each_session_and_event_order() {
        let tmp = tempfile::tempdir().unwrap();
        let (daemon, ready) = paused_ingress(tmp.path());
        // Four journals interleave through two eviction ranges and a live tail.
        let mut envs = Vec::new();
        for source in ["debug", "pi"] {
            for session in ["first", "second"] {
                let mut env = event(session, SessionRoute::default());
                env.source = source.into();
                env.event = "context".into();
                envs.push(env);
            }
        }
        let mut first = None;
        let total = 2 * INGRESS_QUEUE_CAPACITY + 12;
        for index in 0..total {
            let mut env = envs[index % envs.len()].clone();
            env.ts_ms = index as i64;
            env.payload = serde_json::json!({"index":index,"event":{"messages":[{"role":"user","content":"history".repeat(1024)},{"role":"assistant","content":index}]}});
            daemon.capture_event(env).await.unwrap();
            if index + 1 == 2 * INGRESS_QUEUE_CAPACITY {
                let CaptureWork::Evicted(bounds) = daemon.next_capture_work() else {
                    panic!("missing first eviction");
                };
                assert_eq!(bounds.len(), envs.len());
                first = Some(bounds);
            }
        }
        {
            let buffer = daemon.capture_buffer.lock();
            assert_eq!(buffer.events.len(), INGRESS_QUEUE_CAPACITY);
            assert_eq!(
                buffer.events.front().unwrap().env.payload["index"],
                total - INGRESS_QUEUE_CAPACITY
            );
        }
        replay_capture_ranges(&daemon, &first.unwrap())
            .await
            .unwrap();
        let CaptureWork::Evicted(second) = daemon.next_capture_work() else {
            panic!("new captures must extend recovery");
        };
        replay_capture_ranges(&daemon, &second).await.unwrap();
        drain_capture_buffer(&daemon).await.unwrap();
        ready.send(()).unwrap();
        daemon.settle_ingress().await;
        for (slot, env) in envs.iter().enumerate() {
            // These sources may have no authenticated delivery actor. Wait for
            // translation itself before inspecting its durable head.
            daemon
                .translation_for(env)
                .await
                .unwrap()
                .barrier()
                .await
                .unwrap();
            let events = daemon
                .storage_for(&env.source, &env.session_id)
                .await
                .unwrap();
            assert_eq!(
                events.status().await.unwrap().translated_through,
                events.status().await.unwrap().event_tail
            );
            let expected: Vec<_> = (slot..total).step_by(envs.len()).collect();
            let state = events.continuation().await.unwrap().unwrap();
            let state: Value = serde_json::from_slice(&state).unwrap();
            if env.source == "debug" {
                assert_eq!(state["native"]["event_seq"], expected.len() as u64);
                let actual: Vec<_> = events
                    .stored()
                    .await
                    .into_iter()
                    .filter_map(|op| {
                        let (SpanOp::Insert(row) | SpanOp::Merge(row)) = op;
                        row.input?.get("index")?.as_u64()
                    })
                    .collect();
                assert_eq!(
                    actual,
                    expected.into_iter().map(|i| i as u64).collect::<Vec<_>>()
                );
            }
        }
        drain_all(&daemon).await;
    }

    #[tokio::test]
    async fn shutdown_observes_transcript_registered_by_queued_capture() {
        shutdown_observes_queued_transcript(false).await;
    }

    #[tokio::test]
    async fn shutdown_translates_late_hook_and_final_transcript_poll() {
        shutdown_observes_queued_transcript(true).await;
    }

    async fn shutdown_observes_queued_transcript(late_hook: bool) {
        let tmp = tempfile::tempdir().unwrap();
        let transcript = tmp.path().join("transcript.jsonl");
        tokio::fs::write(&transcript, b"{}\n").await.unwrap();
        let (daemon, ready) = paused_ingress(tmp.path());
        let mut env = event("late-transcript", SessionRoute::default());
        env.source = "claude-code".into();
        env.event = "Stop".into();
        env.payload = serde_json::json!({"transcript_path": transcript});
        daemon.capture_event(env.clone()).await.unwrap();
        tokio::fs::write(&transcript, b"{}\n{}\n").await.unwrap();

        let shutdown_daemon = daemon.clone();
        let shutdown = tokio::spawn(async move { drain_all(&shutdown_daemon).await });
        while !daemon.quiescing.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        tokio::task::yield_now().await;
        if late_hook {
            let mut resumed = env.clone();
            resumed.event = "SessionStart".into();
            resumed.payload = serde_json::json!({"source": "resume"});
            assert!(daemon.capture_event(resumed).await.unwrap());
        }
        drain_capture_buffer(&daemon).await.unwrap();
        ready.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), shutdown)
            .await
            .unwrap()
            .unwrap();
        let storage = daemon
            .storage_for(&env.source, &env.session_id)
            .await
            .unwrap();
        let identity = storage.identity().await.unwrap().unwrap();
        assert!(
            identity.event == "TranscriptUpdate",
            "late transcript must be journaled before shutdown"
        );
        if late_hook {
            let status = storage.status().await.unwrap();
            assert_eq!(status.translated_through, status.event_tail);
        }
    }

    #[tokio::test]
    async fn startup_overflow_preserves_parent_child_tool_order() {
        use distributed_fixture::{AgentKind, DistributedFixtures, ProcessTree};
        let tmp = tempfile::tempdir().unwrap();
        let (ready, startup) = oneshot::channel();
        let mut opts = debug_serve_options("test", tmp.path());
        opts.auth_provider = Some(Arc::new(TestAuth));
        let daemon = Daemon::new_with_startup(
            opts,
            tmp.path().into(),
            Some(startup),
            RETENTION,
            crate::system_trace_config::fixed(Vec::new()),
        );
        let mut fixtures = DistributedFixtures::new();
        let parent = ProcessTree::root(1000);
        let child = ProcessTree::child(1002, 1001, &parent);
        let mut events =
            fixtures.start_turn(AgentKind::OpenCode, "parent", &parent, "delegate", 100);
        events.push(fixtures.open_tool(
            AgentKind::OpenCode,
            "parent",
            &parent,
            "tool",
            "do work",
            102,
        ));
        let child_events =
            fixtures.start_turn(AgentKind::OpenCode, "child", &child, "do work", 103);
        let child_key = automatic_link_key(&child_events[0]);
        events.extend(child_events);
        events.push(fixtures.close_tool(
            AgentKind::OpenCode,
            "parent",
            &parent,
            "tool",
            "do work",
            "done",
            105,
        ));
        for env in events {
            daemon.capture_event(env).await.unwrap();
        }
        for i in 0..INGRESS_QUEUE_CAPACITY {
            let mut filler = event("filler", SessionRoute::default());
            filler.ts_ms = i as i64;
            daemon.capture_event(filler).await.unwrap();
        }
        drain_capture_buffer(&daemon).await.unwrap();
        ready.send(()).unwrap();
        daemon.settle_ingress().await;
        let route = daemon
            .automatic_links
            .lock()
            .get(&child_key)
            .cloned()
            .expect("child must be linked");
        let Some(crate::wire::TraceDestination::ParentSpan { components }) = route.destination
        else {
            panic!("child was not attached to the parent tool");
        };
        let tool_id = crate::ids::span_id(
            &crate::ids::session_namespace("opencode", "parent"),
            "tool:parent:tool",
        );
        assert_eq!(
            components.span_id.as_ref().map(|id| id.as_str()),
            Some(tool_id.as_str())
        );
        drain_all(&daemon).await;
    }

    #[tokio::test]
    async fn completed_inactive_sessions_are_removed_and_every_current_obligation_retains_one() {
        for scenario in [
            "no_heads",
            "unresolved",
            "second_unresolved",
            "held",
            "rejected",
            "source_held",
            "untranslated",
            "active",
            "within_retention",
            "complete",
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let env = event(scenario, SessionRoute::default());
            let events =
                crate::collections::SessionStorage::open(tmp.path(), &env.source, &env.session_id)
                    .await
                    .unwrap();
            let through = events.append(&env, None).await.unwrap().unwrap().through;
            events
                .commit_translation(crate::collections::Translated {
                    input: through,
                    observation: true,
                    ops: vec![SpanOp::Insert(SpanRow {
                        span_id: "stored".into(),
                        ..Default::default()
                    })],
                    roots: Default::default(),
                    state: Some(b"null".to_vec()),
                })
                .await
                .unwrap();
            if scenario == "untranslated" {
                let mut later = env.clone();
                later.ts_ms += 1;
                events.append(&later, None).await.unwrap().unwrap();
            }
            if scenario != "no_heads" {
                let mut head = Cursor::open(&events, env.route.as_ref().unwrap())
                    .await
                    .unwrap();
                if scenario == "second_unresolved" {
                    let mut second = env.route.clone().unwrap();
                    second.tags.insert("second".into());
                    Cursor::open(&events, &second).await.unwrap();
                }
                if !matches!(scenario, "unresolved" | "rejected") {
                    head.next_batch(8)
                        .await
                        .unwrap()
                        .unwrap()
                        .into_completed()
                        .await
                        .ok()
                        .unwrap();
                }
                if matches!(scenario, "held" | "rejected") {
                    events
                        .set_failure(&head.route, Some("held".into()))
                        .await
                        .unwrap();
                }
            }
            if scenario == "source_held" {
                events
                    .set_source_failure(Some("held".into()))
                    .await
                    .unwrap();
            }
            drop(events);
            let daemon = Daemon::new(
                super::super::debug_serve_options("test", tmp.path()),
                tmp.path().into(),
            );
            if scenario == "active" {
                daemon
                    .storage_for(&env.source, &env.session_id)
                    .await
                    .unwrap();
            }
            let storage =
                crate::collections::inspect::session_path(tmp.path(), &env.source, &env.session_id);
            if scenario != "within_retention" {
                crate::collections::inspect::Inspector::open(&storage)
                    .unwrap()
                    .age(RETENTION + Duration::from_secs(3600))
                    .unwrap();
            }
            collect_sessions(&daemon).await;
            // Output that no destination has accepted for the whole retention
            // period is expired with the route that owed it.
            let complete = matches!(
                scenario,
                "complete" | "no_heads" | "unresolved" | "second_unresolved" | "rejected"
            );
            assert_eq!(storage.exists(), !complete, "{scenario}");
            for sidecar in ["sqlite-wal", "sqlite-shm"] {
                assert!(
                    !complete || !storage.with_extension(sidecar).exists(),
                    "{scenario}: {sidecar}"
                );
            }
            drain_all(&daemon).await;
        }
    }

    #[tokio::test]
    async fn a_live_route_held_by_a_failure_expires_after_retention() {
        use crate::pipeline::recovery::Failure;
        let tmp = tempfile::tempdir().unwrap();
        let route = SessionRoute {
            destination: Some(crate::wire::TraceDestination::ProjectLogs {
                project_id: Some("test-project".into()),
                project_name: None,
            }),
            ..Default::default()
        };
        let env = event("rejected", route.clone());
        let spans =
            crate::collections::SessionStorage::open(tmp.path(), &env.source, &env.session_id)
                .await
                .unwrap();
        let through = spans.append(&env, None).await.unwrap().unwrap().through;
        spans
            .translated(
                through,
                vec![SpanOp::Insert(SpanRow {
                    span_id: "rejected".into(),
                    root_span_id: "rejected".into(),
                    end_ms: Some(1),
                    ..Default::default()
                })],
            )
            .await
            .unwrap();
        Cursor::open(&spans, &route).await.unwrap();
        let lease = TestAuth
            .resolve(&route.auth, AuthResolveReason::Initial)
            .await
            .unwrap();
        // A rejection that no new settings correct, such as a span too large
        // for its destination.
        let failure = Failure::legacy(
            "413 Request Too Long".into(),
            1,
            &route.with_auth(lease.auth),
        );
        let key = serde_json::to_string(&route).unwrap();
        spans
            .set_failure(&key, Some(serde_json::to_string(&failure).unwrap()))
            .await
            .unwrap();

        let mut options = debug_serve_options("test", tmp.path());
        options.auth_provider = Some(Arc::new(TestAuth));
        let daemon = Daemon::new(options, tmp.path().into());
        super::super::recovery::recover_unprocessed_journals(&daemon).await;
        daemon.ingress_barrier().await;
        let delivery = DeliveryKey::new(&env.source, &env.session_id, &route).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !daemon.sessions.lock().contains_key(&delivery) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let path =
            crate::collections::inspect::session_path(tmp.path(), &env.source, &env.session_id);
        let db = crate::collections::inspect::Inspector::open(&path).unwrap();
        collect_sessions(&daemon).await;
        assert!(daemon.sessions.lock().contains_key(&delivery));
        assert_eq!(db.heads().len(), 1, "a recent failure is kept for recovery");

        db.age(RETENTION + Duration::from_secs(3600)).unwrap();
        collect_sessions(&daemon).await;
        assert!(
            !daemon.sessions.lock().contains_key(&delivery),
            "the held delivery is stopped"
        );
        assert!(db.heads().is_empty());
        assert_eq!(db.count(crate::collections::inspect::Table::Ops), 0);
        drain_all(&daemon).await;
    }

    #[tokio::test]
    async fn retained_inputs_protect_only_their_reconstruction_references() {
        for routed in [true, false] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = crate::transcript_mirror::mirror_dir(tmp.path());
            std::fs::create_dir_all(&dir).unwrap();
            let retained = dir.join("retained.jsonl");
            let obsolete = dir.join("obsolete.jsonl");
            std::fs::write(&retained, "retained").unwrap();
            std::fs::write(&obsolete, "obsolete").unwrap();
            let mut env = event("test", SessionRoute::default());
            if !routed {
                env.route = None;
            }
            env.payload =
                serde_json::json!({"_bt_transcript_mirror":{"mirror": retained,"through":8}});
            crate::collections::SessionStorage::open(tmp.path(), "debug", "test")
                .await
                .unwrap()
                .append(&env, None)
                .await
                .unwrap()
                .unwrap();
            let key = automatic_link_key(&env);
            let state = PendingSession {
                events: vec![PendingEvent {
                    env,
                    replay_through: 0,
                    journal_through: 1,
                    settings_through: None,
                }],
                ..Default::default()
            };
            write_correlation_state(tmp.path(), &key, &state)
                .await
                .unwrap();
            let parent = active_parent_snapshot_path(tmp.path(), &key);
            std::fs::create_dir_all(parent.parent().unwrap()).unwrap();
            std::fs::write(&parent, "retained parent").unwrap();
            let protected = retained_references(tmp.path()).await.unwrap();
            crate::transcript_mirror::gc_old_mirrors(tmp.path(), Duration::ZERO, &protected).await;
            gc_old_correlation_dir(&tmp.path().join("correlation"), Duration::ZERO, &protected)
                .await;
            gc_old_correlation_dir(parent.parent().unwrap(), Duration::ZERO, &protected).await;
            assert!(retained.exists());
            assert!(parent.exists());
            assert!(read_correlation_state(tmp.path(), &key).await.is_some());
            assert!(!obsolete.exists());
        }
    }
}
