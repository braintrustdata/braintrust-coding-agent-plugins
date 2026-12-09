//! Session facade over ordered source publication and independent route delivery.
//!
//! Hook acknowledgement happens before this layer, immediately after the raw
//! event is durably journaled. Translation, correlation, and delivery here are
//! entirely out-of-band from hook execution.

use crate::pipeline::{
    consumer::{Consumer, ConsumerOptions},
    translation::Translation,
};
use crate::sink::SinkFactory;
use crate::transcript_mirror::{GrokReferences, Reference, TranscriptPayload};
use crate::wire::Envelope;
use parking_lot::Mutex;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};

/// Bound on a session's in-flight queue. Enqueue awaits a slot rather than
/// letting a stalled sink accumulate events without limit; the daemon has
/// already journaled anything waiting here, so backpressure costs latency,
/// never data.
const QUEUE_CAPACITY: usize = 1024;

#[derive(Default)]
pub struct Counters {
    pub spans_emitted: AtomicU64,
    delivered: Mutex<Delivered>,
}

/// Identity of what a route has delivered since its actor started.
#[derive(Default)]
struct Delivered {
    root_span_id: Option<String>,
    spans: std::collections::HashSet<String>,
}

impl Counters {
    pub(crate) fn record<'a>(&self, ops: impl Iterator<Item = &'a crate::translate::SpanOp>) {
        let mut delivered = self.delivered.lock();
        for op in ops {
            let (crate::translate::SpanOp::Insert(row) | crate::translate::SpanOp::Merge(row)) = op;
            if delivered.root_span_id.is_none() && !row.root_span_id.is_empty() {
                delivered.root_span_id = Some(row.root_span_id.clone());
            }
            if !delivered.spans.contains(&row.span_id) {
                delivered.spans.insert(row.span_id.clone());
            }
        }
    }

    /// The first delivered root span and the number of distinct delivered spans.
    pub(crate) fn delivered(&self) -> (Option<String>, u64) {
        let delivered = self.delivered.lock();
        (delivered.root_span_id.clone(), delivered.spans.len() as u64)
    }
}

enum SessionMsg {
    Event(Box<Envelope>, u64),
    Configure(Box<crate::wire::SessionConfig>, oneshot::Sender<()>),
    Barrier(oneshot::Sender<()>),
    Flush(oneshot::Sender<u64>),
    Finalize(oneshot::Sender<u64>),
    Shutdown(Option<u64>, oneshot::Sender<()>),
}

/// Where to rebuild a session's translator state from, streamed at startup.
pub(crate) struct SessionOptions {
    pub observer_key: String,
    pub session_id: String,
    pub source: String,
    pub bt_version: String,
    pub config: crate::wire::SessionConfig,
    pub route: crate::wire::SessionRoute,
    pub data_dir: PathBuf,
    pub system_policy: tokio::sync::watch::Receiver<crate::system_trace_config::Policy>,
    pub translation: Arc<Translation>,
    pub input: crate::pipeline::cursor::Cursor,
    pub auth_provider: Option<Arc<dyn crate::AuthProvider>>,
}

/// Handle to one live session: its queue plus observable counters/state.
pub struct Session {
    pub source: String,
    tx: mpsc::Sender<SessionMsg>,
    pub counters: Arc<Counters>,
    pub last_error: Arc<Mutex<Option<String>>>,
    source_progress: Arc<crate::pipeline::translation::Progress>,
    route_progress: crate::pipeline::cursor::Progress,
    pub recovery: Arc<Mutex<Option<crate::wire::RecoveryInfo>>>,
    pub source_recovery: Arc<Mutex<Option<crate::wire::RecoveryInfo>>>,
    pub source_error: Arc<Mutex<Option<String>>>,
    pub permalink: Arc<Mutex<Option<String>>>,
    last_activity: Mutex<Instant>,
}

impl Session {
    /// Spawn a session's actor task and return its handle.
    pub fn spawn(options: SessionOptions, sink_factory: Arc<dyn SinkFactory>) -> Arc<Session> {
        let (tx, mut rx) = mpsc::channel(QUEUE_CAPACITY);
        let counters = Arc::new(Counters::default());
        let recovery = Arc::new(Mutex::new(None));
        let last_error = Arc::new(Mutex::new(None));
        let permalink = Arc::new(Mutex::new(None));
        let source = options.source.clone();
        let (config, settings) = tokio::sync::watch::channel(options.config);
        let subscription = options.input.into_input(
            settings,
            options.bt_version.clone(),
            last_error.clone(),
            recovery.clone(),
        );
        let observer_key = options.observer_key;
        let route = Consumer::spawn(
            subscription.input,
            ConsumerOptions {
                source: options.source.clone(),
                session_id: crate::ids::native_session_id(&options.session_id).to_owned(),
                version: options.bt_version,
                data_dir: options.data_dir,
                system_policy: options.system_policy,
                config,
                route: options.route,
                counters: counters.clone(),
                error: last_error.clone(),
                permalink: permalink.clone(),
                factory: sink_factory,
                auth_provider: options.auth_provider,
                recovery: recovery.clone(),
            },
        );
        let producer = options.translation;
        let source_error = producer.error.clone();
        let source_recovery = producer.recovery.clone();
        let source_progress = producer.progress.clone();
        let errors = last_error.clone();
        let source_errors = source_error.clone();
        let route_progress = subscription.progress;
        let progress = route_progress.clone();
        tokio::spawn(async move {
            while let Some(message) = rx.recv().await {
                let finalize = matches!(&message, SessionMsg::Finalize(_));
                match message {
                    SessionMsg::Event(env, through) => {
                        if let Some(config) = env.config {
                            route.configure(config);
                        }
                        if let Err(error) = producer.advance(through).await {
                            *source_errors.lock() = Some(error.to_string());
                        }
                    }
                    SessionMsg::Configure(config, reply) => {
                        route.configure(*config);
                        let _ = reply.send(());
                    }
                    SessionMsg::Barrier(reply) => {
                        let _ = producer.barrier().await;
                        let _ = reply.send(());
                    }
                    SessionMsg::Flush(reply) | SessionMsg::Finalize(reply) => {
                        let kind = if finalize {
                            crate::pipeline::input::ControlKind::Finalize
                        } else {
                            crate::pipeline::input::ControlKind::Checkpoint
                        };
                        let target = producer.control(kind).await;
                        let progress = progress.clone();
                        let errors = errors.clone();
                        let source_errors = source_errors.clone();
                        tokio::spawn(async move {
                            let mut reply = reply;
                            let waiting = async {
                                match target {
                                    Ok(tail) => match progress.through(tail, &errors).await {
                                        Ok(()) => 0,
                                        Err(error) => {
                                            *errors.lock() = Some(error);
                                            progress.pending().max(1)
                                        }
                                    },
                                    Err(error) => {
                                        *source_errors.lock() = Some(error);
                                        progress.pending().max(1)
                                    }
                                }
                            };
                            tokio::select! { _=reply.closed()=>{}, pending=waiting=> { let _=reply.send(pending); } }
                        });
                    }
                    SessionMsg::Shutdown(target, reply) => {
                        let last = producer.begin_route_shutdown();
                        let target = match target {
                            Some(tail) => Some(tail),
                            None if last => producer
                                .control(crate::pipeline::input::ControlKind::Retire)
                                .await
                                .ok(),
                            None => None,
                        };
                        if let Some(tail) = target {
                            let _ = tokio::time::timeout(
                                std::time::Duration::from_secs(2),
                                progress.through(tail, &errors),
                            )
                            .await;
                        }
                        producer.unobserve(observer_key.clone()).await;
                        route.shutdown().await;
                        producer.finish_route_shutdown().await;
                        let _ = reply.send(());
                        break;
                    }
                }
            }
        });

        Arc::new(Session {
            source,
            tx,
            counters,
            last_error,
            source_error,
            source_progress,
            route_progress,
            recovery,
            source_recovery,
            permalink,
            last_activity: Mutex::new(Instant::now()),
        })
    }

    pub(crate) fn pending(&self) -> u64 {
        self.route_progress
            .pending()
            .saturating_add(self.source_progress.pending())
    }

    pub(crate) fn pending_span_ops(&self) -> u64 {
        self.route_progress.pending()
    }

    /// Queue a journaled event without waiting for translation or delivery.
    pub async fn enqueue(&self, env: Envelope, journal_through: u64) -> anyhow::Result<()> {
        self.touch();

        self.tx
            .send(SessionMsg::Event(Box::new(env), journal_through))
            .await
            .map_err(|_| anyhow::anyhow!("session actor is gone"))
    }

    fn touch(&self) {
        *self.last_activity.lock() = Instant::now();
    }

    /// Wait until events already accepted by this daemon worker have updated
    /// translator and correlation state. Hook capture never calls this.
    pub async fn barrier(&self) {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self.tx.send(SessionMsg::Barrier(reply_tx)).await.is_ok() {
            let _ = reply_rx.await;
        }
    }

    /// How long since this session last saw traffic. Drives idle retirement.
    pub fn idle_for(&self) -> std::time::Duration {
        self.last_activity.lock().elapsed()
    }

    /// Insert a flush in actor order without waiting for backend delivery.
    pub(crate) async fn enqueue_flush(&self) -> anyhow::Result<oneshot::Receiver<u64>> {
        self.touch();
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(SessionMsg::Flush(reply_tx))
            .await
            .map_err(|_| anyhow::anyhow!("session actor is gone"))?;
        Ok(reply_rx)
    }

    /// Ask the actor to drain and flush its sink, bounded by `timeout`.
    /// Returns `(flushed, pending)`.
    pub async fn flush(&self, timeout: std::time::Duration) -> (bool, u64) {
        let Ok(reply_rx) = self.enqueue_flush().await else {
            return (false, self.pending());
        };
        match tokio::time::timeout(timeout, reply_rx).await {
            Ok(Ok(pending)) => (pending == 0, pending),
            _ => (false, self.pending()),
        }
    }

    /// Finalize an invocation-local session and flush its sink. Unlike a
    /// delivery checkpoint, a managed-run completion is a terminal boundary.
    pub async fn finalize(&self, timeout: std::time::Duration) -> (bool, u64) {
        self.touch();
        let (reply_tx, reply_rx) = oneshot::channel();
        if self.tx.send(SessionMsg::Finalize(reply_tx)).await.is_err() {
            return (false, self.pending());
        }
        match tokio::time::timeout(timeout, reply_rx).await {
            Ok(Ok(pending)) => (pending == 0, pending),
            _ => (false, self.pending()),
        }
    }

    /// Reconfigure the sink before a refresh-triggered flush. Queue ordering
    /// guarantees that all earlier events are processed first.
    pub async fn configure(&self, config: crate::wire::SessionConfig) -> anyhow::Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(SessionMsg::Configure(Box::new(config), reply_tx))
            .await
            .map_err(|_| anyhow::anyhow!("session actor is gone"))?;
        reply_rx
            .await
            .map_err(|_| anyhow::anyhow!("session actor dropped configuration reply"))
    }

    /// Drain, flush, and stop the actor (used on daemon shutdown and when an
    /// idle session is retired).
    pub async fn shutdown(&self) {
        self.shutdown_through(None).await;
    }

    pub(crate) async fn shutdown_through(&self, tail: Option<u64>) {
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(SessionMsg::Shutdown(tail, reply_tx))
            .await
            .is_ok()
        {
            let _ = reply_rx.await;
        }
    }
}

/// Agent transcript files are external mutable state. Mirror them into
/// daemon-owned storage at lifecycle boundaries and journal only bounded
/// references, so recovery sees exactly the bytes that live translation
/// observed instead of depending on mutable external paths or copying a full
/// transcript into every event. Capture failures remain fail-open.
pub(crate) async fn hydrate_transcript_reference(data_dir: &std::path::Path, env: &mut Envelope) {
    if env.source == "cursor" {
        hydrate_cursor_transcript_reference(data_dir, env).await;
        return;
    }
    if env.source == "grok" {
        hydrate_grok_transcript_references(data_dir, env).await;
        return;
    }
    if env.source == "claude-code" {
        hydrate_claude_transcript_references(data_dir, env).await;
        return;
    }
    if env.source != "codex" {
        return;
    }
    let Ok(fields) = TranscriptPayload::decode(&env.payload) else {
        return;
    };
    let path = if env.event == "SubagentStop" {
        fields.agent_transcript_path
    } else {
        fields.transcript_path
    };
    let Some(path) = path else {
        return;
    };
    let mirror_session = crate::ids::session_namespace(&env.source, &env.session_id);
    let (mirror, through) =
        match crate::transcript_mirror::capture(data_dir, &mirror_session, &path).await {
            Ok(captured) => captured,
            Err(error) => {
                tracing::debug!(session_id = %env.session_id, %error, "transcript mirror skipped");
                return;
            }
        };
    if let Some(payload) = env.payload.as_object_mut() {
        payload.insert(
            "_bt_transcript_mirror".to_string(),
            serde_json::json!(Reference::captured(&path, &mirror, through)),
        );
    }
}

async fn hydrate_cursor_transcript_reference(data_dir: &std::path::Path, env: &mut Envelope) {
    let Ok(fields) = TranscriptPayload::decode(&env.payload) else {
        return;
    };
    if fields.mirror.is_some() {
        return;
    }
    let mut observation = Reference::default();
    if let Some(path) = fields
        .transcript_path
        .as_deref()
        .filter(|path| !path.is_empty())
    {
        let observed_bytes = fields
            .observation
            .as_ref()
            .filter(|observation| observation.path.as_deref() == Some(path))
            .and_then(|observation| observation.observed_bytes);
        let mirror_session = crate::ids::session_namespace(&env.source, &env.session_id);
        match crate::transcript_mirror::capture_generation(
            data_dir,
            &mirror_session,
            path,
            observed_bytes,
        )
        .await
        {
            Ok((mirror, through)) => {
                observation = Reference::captured(path, &mirror, through);
            }
            Err(error) => {
                tracing::debug!(session_id = %env.session_id, %error, "Cursor transcript mirror skipped");
            }
        }
    }
    if let Some(payload) = env.payload.as_object_mut() {
        // An empty observation is also durable: no transcript was available
        // at this boundary, even if the external path appears during replay.
        payload.insert(
            "_bt_transcript_mirror".to_string(),
            serde_json::json!(observation),
        );
    }
}

async fn hydrate_claude_transcript_references(data_dir: &std::path::Path, env: &mut Envelope) {
    // Historical snapshots and newly captured references are observations,
    // not invitations to reread an external file during journal recovery.
    let Ok(fields) = TranscriptPayload::decode(&env.payload) else {
        return;
    };
    if fields.has_claude_capture() {
        return;
    }
    // Claude writes the subagent's ancestry alongside its transcript by the
    // time SubagentStop fires. Freeze only the parent ID with the hook.
    if env.event == "SubagentStop" {
        if let (Some(agent_id), Some(path)) = (
            env.payload
                .get("agent_id")
                .and_then(serde_json::Value::as_str),
            env.payload
                .get("agent_transcript_path")
                .and_then(serde_json::Value::as_str),
        ) {
            let path = std::path::Path::new(path);
            if path.file_name().and_then(|name| name.to_str())
                == Some(format!("agent-{agent_id}.jsonl").as_str())
            {
                let meta_path = path.with_extension("meta.json");
                if tokio::fs::metadata(&meta_path)
                    .await
                    .is_ok_and(|meta| meta.len() <= 65536)
                {
                    if let Ok(bytes) = tokio::fs::read(&meta_path).await {
                        if let Ok(meta) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                            if let Some(parent) = meta
                                .get("parentAgentId")
                                .and_then(serde_json::Value::as_str)
                                .filter(|parent| !parent.is_empty() && *parent != agent_id)
                            {
                                env.payload["_bt_claude_parent_agent_id"] =
                                    serde_json::json!(parent);
                            }
                        }
                    }
                }
            }
        }
    }
    let mirror_session = crate::ids::session_namespace(&env.source, &env.session_id);
    let mut mirrors = std::collections::BTreeMap::new();
    for path in fields.native_paths() {
        if mirrors.contains_key(path) {
            continue;
        }
        match crate::transcript_mirror::capture(data_dir, &mirror_session, path).await {
            Ok((mirror, through)) => {
                mirrors.insert(
                    path.to_string(),
                    Reference::captured(path, &mirror, through),
                );
            }
            Err(error) => {
                tracing::debug!(session_id = %env.session_id, %error, "Claude transcript mirror skipped");
            }
        }
    }
    if !env.payload.is_object() {
        env.payload = serde_json::json!({});
    }
    if let Some(payload) = env.payload.as_object_mut() {
        payload.insert(
            "_bt_claude_transcript_mirrors".to_string(),
            serde_json::json!(mirrors),
        );
    }
}

const GROK_TERMINAL_SNAPSHOT_ATTEMPTS: usize = 8;
const GROK_TERMINAL_SNAPSHOT_QUIET_PERIOD: std::time::Duration =
    std::time::Duration::from_millis(10);

async fn hydrate_grok_transcript_references(data_dir: &std::path::Path, env: &mut Envelope) {
    let Ok(fields) = crate::agents::grok::HookTranscript::decode(&env.payload) else {
        return;
    };
    if fields.is_agent_host() {
        return;
    }
    let Some(session_dir) = fields.path().and_then(std::path::Path::parent) else {
        return;
    };
    let mirror_session = crate::ids::session_namespace(&env.source, &env.session_id);
    let mut mirrors = GrokReferences::default();
    capture_grok_transcript_pass(
        data_dir,
        session_dir,
        &mirror_session,
        &env.session_id,
        &mut mirrors,
    )
    .await;

    if matches!(env.event.as_str(), "SessionEnd" | "session_end") {
        for _ in 0..GROK_TERMINAL_SNAPSHOT_ATTEMPTS {
            tokio::time::sleep(GROK_TERMINAL_SNAPSHOT_QUIET_PERIOD).await;
            capture_grok_transcript_pass(
                data_dir,
                session_dir,
                &mirror_session,
                &env.session_id,
                &mut mirrors,
            )
            .await;
        }
    }

    // Read after the terminal passes so a SessionEnd freezes the final title.
    let title = capture_grok_session_title(session_dir, &env.session_id).await;
    if let Some(payload) = env.payload.as_object_mut() {
        if !mirrors.is_empty() {
            payload.insert(
                "_bt_grok_transcript_mirrors".to_string(),
                serde_json::json!(mirrors),
            );
        }
        if let Some(title) = title {
            payload.insert(
                "_bt_grok_session_title".to_string(),
                serde_json::Value::String(title),
            );
        }
    }
}

/// Grok sends title changes to its client only and rewrites `summary.json`
/// in place; `updates.jsonl` never records them. Freeze the current title with
/// the hook so replay does not depend on the mutable file. A missing,
/// oversized, or undecodable summary records no title.
async fn capture_grok_session_title(
    session_dir: &std::path::Path,
    session_id: &str,
) -> Option<String> {
    use tokio::io::AsyncReadExt as _;
    let limit = crate::agents::grok::MAX_SESSION_SUMMARY_BYTES;
    let file = tokio::fs::File::open(session_dir.join("summary.json"))
        .await
        .ok()?;
    let mut bytes = Vec::new();
    file.take(limit + 1).read_to_end(&mut bytes).await.ok()?;
    if bytes.len() as u64 > limit {
        tracing::debug!(%session_id, "Grok session summary too large");
        return None;
    }
    match crate::agents::grok::SessionSummary::decode(&bytes) {
        Ok(summary) => summary.title().map(str::to_owned),
        Err(error) => {
            tracing::debug!(%session_id, %error, "Grok session summary unreadable");
            None
        }
    }
}

async fn capture_grok_transcript_pass(
    data_dir: &std::path::Path,
    session_dir: &std::path::Path,
    mirror_session: &str,
    session_id: &str,
    mirrors: &mut GrokReferences,
) {
    for (name, slot) in [
        ("updates.jsonl", &mut mirrors.updates),
        ("events.jsonl", &mut mirrors.events),
        ("system_prompt.txt", &mut mirrors.system_prompt),
    ] {
        let source = session_dir.join(name);
        let Some(source_str) = source.to_str() else {
            continue;
        };
        match crate::transcript_mirror::capture(data_dir, mirror_session, source_str).await {
            Ok((mirror, through)) => {
                *slot = Some(Reference::captured(source_str, &mirror, through));
            }
            Err(error) => {
                tracing::debug!(%session_id, %error, file = name, "Grok transcript mirror skipped");
            }
        }
    }
}

pub(crate) fn is_tool_lifecycle_event(event: &str) -> bool {
    matches!(
        event,
        "PreToolUse"
            | "PostToolUse"
            | "PostToolUseFailure"
            | "preToolUse"
            | "postToolUse"
            | "postToolUseFailure"
            | "tool_execution_start"
            | "tool_execution_end"
            | "tool.execute.before"
            | "tool.execute.after"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cursor_hydration_freezes_hook_bytes_and_missing_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let transcript = tmp.path().join("cursor.jsonl");
        std::fs::write(&transcript, b"first\nfuture\n").unwrap();
        let mut env: Envelope = serde_json::from_value(serde_json::json!({
            "source":"cursor", "session_id":"cursor-boundary", "event":"stop", "ts_ms":1,
            "payload": {
                "transcript_path":transcript,
                "_bt_transcript_observation":{"path":transcript,"observed_bytes":6}
            }
        }))
        .unwrap();
        hydrate_transcript_reference(tmp.path(), &mut env).await;
        let observation = env.payload["_bt_transcript_mirror"].clone();
        assert_eq!(observation["through"], 6);
        assert_eq!(
            std::fs::read(observation["mirror"].as_str().unwrap()).unwrap(),
            b"first\n"
        );
        std::fs::write(&transcript, b"replacement\n").unwrap();
        hydrate_transcript_reference(tmp.path(), &mut env).await;
        assert_eq!(env.payload["_bt_transcript_mirror"], observation);

        env.payload = serde_json::json!({"transcript_path":null});
        hydrate_transcript_reference(tmp.path(), &mut env).await;
        assert_eq!(env.payload["_bt_transcript_mirror"], serde_json::json!({}));
        env.payload["transcript_path"] = serde_json::json!(transcript);
        hydrate_transcript_reference(tmp.path(), &mut env).await;
        assert_eq!(env.payload["_bt_transcript_mirror"], serde_json::json!({}));
    }

    #[tokio::test]
    async fn claude_stop_freezes_subagent_parent_from_matching_metadata() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("agent-child.jsonl");
        tokio::fs::write(&path, b"").await.unwrap();
        tokio::fs::write(
            path.with_extension("meta.json"),
            br#"{"parentAgentId":"outer"}"#,
        )
        .await
        .unwrap();
        let mut env: Envelope = serde_json::from_value(serde_json::json!({
            "source":"claude-code", "session_id":"session", "event":"SubagentStop", "ts_ms":1,
            "payload":{"agent_id":"child","agent_transcript_path":path}
        }))
        .unwrap();
        hydrate_transcript_reference(tmp.path(), &mut env).await;
        assert_eq!(env.payload["_bt_claude_parent_agent_id"], "outer");
        tokio::fs::write(
            path.with_extension("meta.json"),
            br#"{"parentAgentId":"other"}"#,
        )
        .await
        .unwrap();
        hydrate_transcript_reference(tmp.path(), &mut env).await;
        assert_eq!(env.payload["_bt_claude_parent_agent_id"], "outer");
    }

    #[tokio::test]
    async fn enqueue_flush_preserves_boundary_without_waiting_for_delivery() {
        let (tx, mut rx) = mpsc::channel(4);
        let session = Session {
            source: "pi".into(),
            tx,
            counters: Arc::new(Counters::default()),
            last_error: Arc::new(Mutex::new(None)),
            source_error: Arc::new(Mutex::new(None)),
            recovery: Arc::new(Mutex::new(None)),
            source_recovery: Arc::new(Mutex::new(None)),
            source_progress: Arc::new(crate::pipeline::translation::Progress::default()),
            route_progress: crate::pipeline::cursor::Progress::default(),
            permalink: Arc::new(Mutex::new(None)),
            last_activity: Mutex::new(Instant::now()),
        };
        let envelope = |event| {
            serde_json::from_value::<Envelope>(serde_json::json!({
                "source": "pi", "session_id": "ordered-turns", "event": event,
                "ts_ms": 1, "payload": {"event": {}}
            }))
            .unwrap()
        };
        session.enqueue(envelope("agent_end"), 1).await.unwrap();
        // No actor is reading yet: enqueue must complete independently of delivery.
        let mut completion =
            tokio::time::timeout(std::time::Duration::from_secs(1), session.enqueue_flush())
                .await
                .expect("enqueue waited for delivery")
                .unwrap();
        session
            .enqueue(envelope("before_agent_start"), 2)
            .await
            .unwrap();
        assert!(matches!(
            completion.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(
            matches!(rx.recv().await, Some(SessionMsg::Event(env, 1)) if env.event == "agent_end")
        );
        let Some(SessionMsg::Flush(reply)) = rx.recv().await else {
            panic!("next turn overtook the boundary flush");
        };
        assert!(
            matches!(rx.recv().await, Some(SessionMsg::Event(env, 2)) if env.event == "before_agent_start")
        );
        reply.send(1).unwrap();
        assert_eq!(completion.await.unwrap(), 1);
        drop(rx);
        assert!(session.enqueue_flush().await.is_err());
    }

    #[tokio::test]
    async fn grok_hydration_mirrors_transcripts_and_system_prompt_at_one_boundary() {
        let tmp = tempfile::tempdir().unwrap();
        let session = tmp.path().join("native-session");
        tokio::fs::create_dir(&session).await.unwrap();
        tokio::fs::write(session.join("chat_history.jsonl"), b"")
            .await
            .unwrap();
        tokio::fs::write(session.join("updates.jsonl"), b"{\"update\":1}\n")
            .await
            .unwrap();
        tokio::fs::write(session.join("events.jsonl"), b"{\"event\":1}\n")
            .await
            .unwrap();
        tokio::fs::write(session.join("system_prompt.txt"), b"You are Grok.")
            .await
            .unwrap();
        let mut env = Envelope {
            source: "grok".into(),
            source_version: None,
            plugin_version: None,
            session_id: "session-1".into(),
            event: "stop".into(),
            ts_ms: 1,
            managed_run_id: None,
            capture: None,
            payload: serde_json::json!({
                "transcriptPath": session.join("chat_history.jsonl"),
                "transcript_path": session.join("chat_history.jsonl")
            }),
            route: None,
            config: None,
        };

        hydrate_transcript_reference(tmp.path(), &mut env).await;

        let mirrors = &env.payload["_bt_grok_transcript_mirrors"];
        for name in ["updates", "events", "system_prompt"] {
            let path = mirrors[name]["mirror"].as_str().unwrap();
            assert!(std::path::Path::new(path).is_file());
            assert!(mirrors[name]["through"].as_u64().unwrap() > 0);
        }
    }

    fn grok_hook(session: &std::path::Path) -> Envelope {
        Envelope {
            source: "grok".into(),
            source_version: None,
            plugin_version: None,
            session_id: "session-1".into(),
            event: "stop".into(),
            ts_ms: 1,
            managed_run_id: None,
            capture: None,
            payload: serde_json::json!({
                "transcriptPath": session.join("chat_history.jsonl")
            }),
            route: None,
            config: None,
        }
    }

    #[tokio::test]
    async fn grok_hydration_freezes_the_current_session_title() {
        let tmp = tempfile::tempdir().unwrap();
        let session = tmp.path().join("native-session");
        tokio::fs::create_dir(&session).await.unwrap();
        tokio::fs::write(session.join("updates.jsonl"), b"{\"update\":1}\n")
            .await
            .unwrap();
        let summary = session.join("summary.json");
        tokio::fs::write(
            &summary,
            br#"{"session_summary":"first prompt","generated_title":" Fix the parser ","title_is_manual":false}"#,
        )
        .await
        .unwrap();

        let mut env = grok_hook(&session);
        hydrate_transcript_reference(tmp.path(), &mut env).await;
        assert_eq!(env.payload["_bt_grok_session_title"], "Fix the parser");
        assert!(env.payload["_bt_grok_transcript_mirrors"]["updates"].is_object());
        let fields = crate::agents::grok::HookTranscript::decode(&env.payload).unwrap();
        assert_eq!(fields.session_title.as_deref(), Some("Fix the parser"));

        // A later `/rename` is captured by the next hook.
        tokio::fs::write(
            &summary,
            br#"{"generated_title":"Renamed","title_is_manual":true}"#,
        )
        .await
        .unwrap();
        let mut next = grok_hook(&session);
        hydrate_transcript_reference(tmp.path(), &mut next).await;
        assert_eq!(next.payload["_bt_grok_session_title"], "Renamed");
    }

    #[tokio::test]
    async fn grok_hydration_without_a_usable_summary_records_no_title() {
        let tmp = tempfile::tempdir().unwrap();
        let session = tmp.path().join("native-session");
        tokio::fs::create_dir(&session).await.unwrap();
        tokio::fs::write(session.join("updates.jsonl"), b"{\"update\":1}\n")
            .await
            .unwrap();
        let summary = session.join("summary.json");
        let oversized = format!(
            r#"{{"generated_title":"{}"}}"#,
            "x".repeat(crate::agents::grok::MAX_SESSION_SUMMARY_BYTES as usize)
        );
        for contents in [
            None,
            Some(b"{not json".to_vec()),
            Some(br#"{"generated_title":["not","text"]}"#.to_vec()),
            Some(br#"{"generated_title":"  "}"#.to_vec()),
            Some(br#"{"session_summary":"first prompt"}"#.to_vec()),
            Some(oversized.into_bytes()),
        ] {
            if let Some(bytes) = &contents {
                tokio::fs::write(&summary, bytes).await.unwrap();
            }
            let mut env = grok_hook(&session);
            hydrate_transcript_reference(tmp.path(), &mut env).await;
            assert!(
                env.payload.get("_bt_grok_session_title").is_none(),
                "{:?}",
                contents.map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
            );
            // Transcript capture is unaffected.
            assert!(env.payload["_bt_grok_transcript_mirrors"]["updates"].is_object());
        }
    }

    #[tokio::test]
    async fn terminal_grok_hydration_waits_for_a_stable_transcript_boundary() {
        let tmp = tempfile::tempdir().unwrap();
        let session = tmp.path().join("native-session");
        tokio::fs::create_dir(&session).await.unwrap();
        tokio::fs::write(session.join("chat_history.jsonl"), b"")
            .await
            .unwrap();
        let updates = session.join("updates.jsonl");
        let initial = b"{\"update\":1}\n";
        tokio::fs::write(&updates, initial).await.unwrap();
        let mut env = Envelope {
            source: "grok".into(),
            source_version: None,
            plugin_version: None,
            session_id: "session-1".into(),
            event: "session_end".into(),
            ts_ms: 1,
            managed_run_id: None,
            capture: None,
            payload: serde_json::json!({
                "transcriptPath": session.join("chat_history.jsonl")
            }),
            route: None,
            config: None,
        };

        let mirror = crate::transcript_mirror::mirror_path(
            tmp.path(),
            &crate::ids::session_namespace("grok", "session-1"),
            updates.to_str().unwrap(),
        );
        {
            let hydration = hydrate_transcript_reference(tmp.path(), &mut env);
            tokio::pin!(hydration);
            tokio::select! {
                biased;
                () = async {
                    // Append after the first copy, before polling hydration again.
                    // A delayed task can miss the entire capture window on busy CI.
                    while !std::fs::metadata(&mirror).is_ok_and(|meta| meta.len() == initial.len() as u64) {
                        tokio::task::yield_now().await;
                    }
                    std::fs::write(&updates, b"{\"update\":1}\n{\"update\":2}\n").unwrap();
                } => {},
                () = &mut hydration => panic!("terminal hydration did not wait for another capture"),
                _ = tokio::time::sleep(std::time::Duration::from_secs(5)) => {
                    panic!("initial transcript capture did not complete");
                },
            }
            hydration.await;
        }

        let update_mirror = &env.payload["_bt_grok_transcript_mirrors"]["updates"];
        assert_eq!(
            update_mirror["through"],
            std::fs::metadata(&updates).unwrap().len()
        );
        assert_eq!(
            std::fs::read(update_mirror["mirror"].as_str().unwrap()).unwrap(),
            std::fs::read(updates).unwrap()
        );
    }
}
