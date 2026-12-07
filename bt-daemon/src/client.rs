//! Client side: ensure a daemon is running (spawn detached if not) and do
//! JSON-RPC round-trips over the socket. Used by the `hook` and `status`
//! entry points, and by tests.

use crate::args::StatusArgs;
use crate::wire::{
    self, method, Envelope, InitializeResult, ManagedRunFlushParams, Message, Request, RequestId,
    Response, StatusResult, PROTOCOL_VERSION,
};
use crate::{journal, paths};
use std::ffi::OsString;
use std::path::Path;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines, ReadHalf, WriteHalf};

use crate::transport::ClientStream;

/// Host-specific bits the client needs to (re)launch the daemon: the argv that
/// runs `serve` (e.g. `[bt, daemon, serve]` embedded, `[bt-daemon, serve]`
/// standalone) and the host binary's version string.
#[derive(Debug, Clone)]
pub struct HostInfo {
    pub serve_argv: Vec<OsString>,
    pub version: String,
}

/// A JSON-RPC error response from the daemon, kept typed so callers can tell
/// an older daemon's unknown method apart from a failed call.
#[derive(Debug)]
pub struct RpcCallError {
    pub method: String,
    pub code: i32,
    pub message: String,
}

impl std::fmt::Display for RpcCallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "rpc error {} on {}: {}",
            self.code, self.method, self.message
        )
    }
}

impl std::error::Error for RpcCallError {}

/// A framed JSON-RPC connection with request/response correlation.
pub struct Conn {
    reader: Lines<BufReader<ReadHalf<ClientStream>>>,
    writer: WriteHalf<ClientStream>,
    next_id: i64,
}

impl Conn {
    pub fn new(stream: ClientStream) -> Self {
        let (r, w) = tokio::io::split(stream);
        Conn {
            reader: BufReader::new(r).lines(),
            writer: w,
            next_id: 1,
        }
    }

    /// Send a request and await its matching response (ignoring any interleaved
    /// notifications). Returns the `result` value or an error on `error`.
    pub async fn request<T: serde::Serialize>(
        &mut self,
        method: &str,
        params: T,
    ) -> anyhow::Result<serde_json::Value> {
        let id = self.next_id;
        self.next_id += 1;
        let req = Request::new(RequestId::Int(id), method, serde_json::to_value(params)?);
        self.write(&Message::Request(req)).await?;

        loop {
            let line =
                self.reader.next_line().await?.ok_or_else(|| {
                    anyhow::anyhow!("connection closed before response to {method}")
                })?;
            if let Message::Response(Response {
                id: rid,
                result,
                error,
                ..
            }) = Message::from_line(&line)?
            {
                if rid != RequestId::Int(id) {
                    continue;
                }
                if let Some(err) = error {
                    return Err(RpcCallError {
                        method: method.to_string(),
                        code: err.code,
                        message: err.message,
                    }
                    .into());
                }
                return Ok(result.unwrap_or(serde_json::Value::Null));
            }
        }
    }

    /// Send a request and decode its result.
    pub async fn call<R: serde::de::DeserializeOwned>(
        &mut self,
        method: &str,
        params: impl serde::Serialize,
    ) -> anyhow::Result<R> {
        Ok(serde_json::from_value(self.request(method, params).await?)?)
    }

    /// Perform the `initialize` handshake as a named, non-hook client.
    pub async fn initialize(&mut self, source: &str) -> anyhow::Result<InitializeResult> {
        self.call(
            method::INITIALIZE,
            serde_json::json!({
                "protocol_version": PROTOCOL_VERSION,
                "client": { "source": source }
            }),
        )
        .await
    }

    async fn write(&mut self, msg: &Message) -> anyhow::Result<()> {
        let mut line = msg.to_line()?;
        line.push('\n');
        self.writer.write_all(line.as_bytes()).await?;
        self.writer.flush().await?;
        Ok(())
    }
}

/// Whether a connect error means no daemon is listening, as opposed to a
/// daemon endpoint that exists but cannot be opened.
pub(crate) fn daemon_absent(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
    )
}

pub(crate) async fn connect(socket: &Path) -> std::io::Result<ClientStream> {
    crate::transport::connect(socket).await
}

/// Connect to the daemon, spawning it (detached) if it isn't up yet. With
/// `no_spawn`, a missing daemon is a hard error (tests / diagnostics).
pub async fn ensure_daemon(
    socket: &Path,
    host: &HostInfo,
    no_spawn: bool,
) -> anyhow::Result<ClientStream> {
    ensure_daemon_in(socket, host, no_spawn, None).await
}

pub(crate) async fn ensure_daemon_in(
    socket: &Path,
    host: &HostInfo,
    no_spawn: bool,
    data_dir: Option<&Path>,
) -> anyhow::Result<ClientStream> {
    if let Ok(s) = connect(socket).await {
        return Ok(s);
    }
    if no_spawn {
        anyhow::bail!("no daemon at {} and --no-spawn is set", socket.display());
    }
    spawn_daemon(host, socket, data_dir)?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        tokio::time::sleep(Duration::from_millis(20)).await;
        if let Ok(s) = connect(socket).await {
            return Ok(s);
        }
        if tokio::time::Instant::now() >= deadline {
            break;
        }
    }
    anyhow::bail!("daemon did not come up at {}", socket.display())
}

fn spawn_daemon(host: &HostInfo, socket: &Path, data_dir_arg: Option<&Path>) -> anyhow::Result<()> {
    let (exe, rest) = host
        .serve_argv
        .split_first()
        .ok_or_else(|| anyhow::anyhow!("empty serve_argv"))?;

    let data_dir = data_dir_arg
        .map(Path::to_path_buf)
        .unwrap_or_else(|| crate::paths::data_dir(None));
    let _ = crate::paths::ensure_private_dir(&data_dir);
    let log = crate::daemon_log::open_serve_log(&data_dir).ok();

    #[cfg(windows)]
    {
        let mut args = rest.to_vec();
        args.push("--socket".into());
        args.push(socket.as_os_str().to_owned());
        if let Some(data_dir) = data_dir_arg {
            args.push("--data-dir".into());
            args.push(data_dir.as_os_str().to_owned());
        }
        // A hook's stdout/stderr are pipes owned by the agent. Windows normally
        // inherits every inheritable handle, even when the daemon's standard
        // streams are redirected to serve.log. The daemon must not keep those
        // hook pipes open after the short-lived hook process exits.
        crate::subprocess::spawn_detached_daemon(exe, &args, log)?;
    }
    #[cfg(not(windows))]
    {
        use std::process::Stdio;

        let mut cmd = crate::subprocess::detached_daemon_command(exe);
        cmd.args(rest);
        cmd.arg("--socket").arg(socket);
        if let Some(data_dir) = data_dir_arg {
            cmd.arg("--data-dir").arg(data_dir);
        }
        cmd.stdin(Stdio::null());
        match log {
            Some(f) => {
                let f2 = f.try_clone()?;
                cmd.stdout(Stdio::from(f));
                cmd.stderr(Stdio::from(f2));
            }
            None => {
                cmd.stdout(Stdio::null());
                cmd.stderr(Stdio::null());
            }
        }
        cmd.spawn()?;
    }
    Ok(())
}

pub(crate) fn initialize_params(env: &Envelope, daemon_version: &str) -> serde_json::Value {
    serde_json::json!({
        "protocol_version": PROTOCOL_VERSION,
        "client": {
            "source": env.source,
            "daemon_version": daemon_version,
            "plugin_version": env.plugin_version,
            "pid": std::process::id()
        }
    })
}

/// Ensure a daemon is up and forward one already-built [`Envelope`] to it
/// (`initialize` handshake + `event.log`). Also the seam in-process clients and
/// tests use to send events without going through stdin.
pub async fn forward_envelope(
    env: &Envelope,
    socket: &std::path::Path,
    host: &HostInfo,
    no_spawn: bool,
) -> anyhow::Result<()> {
    DaemonClient::new(socket, host, no_spawn)
        .log(env)
        .await
        .map(|_| ())
}

/// One reusable connection to a current daemon. It starts the daemon or hands
/// over to a newer one exactly as hook capture does, then keeps the connection
/// for every later request.
pub(crate) struct DaemonClient {
    socket: std::path::PathBuf,
    host: HostInfo,
    no_spawn: bool,
    conn: Option<Conn>,
    upgrade_after_capture: bool,
}

impl DaemonClient {
    pub(crate) fn new(socket: &Path, host: &HostInfo, no_spawn: bool) -> Self {
        Self {
            socket: socket.to_owned(),
            host: host.clone(),
            no_spawn,
            conn: None,
            upgrade_after_capture: false,
        }
    }

    /// Connect and initialize. `Ok(false)` is a transient failure to retry
    /// while a replacement daemon takes over.
    async fn open(
        &mut self,
        init: &serde_json::Value,
        retrying: bool,
        capture: bool,
    ) -> anyhow::Result<bool> {
        const MAX_HANDOVER_ATTEMPTS: usize = 3;
        let mut handover_attempts = 0;
        loop {
            let stream = match connect(&self.socket).await {
                Ok(stream) => stream,
                Err(_) if retrying && self.no_spawn => return Ok(false),
                Err(_) => ensure_daemon(&self.socket, &self.host, self.no_spawn).await?,
            };
            let mut conn = Conn::new(stream);
            let initialized = match conn.request(method::INITIALIZE, init).await {
                Ok(initialized) => initialized,
                Err(_) if retrying => return Ok(false),
                Err(error) => return Err(error),
            };
            let initialized: wire::InitializeResult = serde_json::from_value(initialized)?;
            if !daemon_needs_upgrade(&initialized.daemon_version, &self.host.version) {
                self.conn = Some(conn);
                return Ok(true);
            }
            // Capture with the running daemon before requesting handover. Its
            // event.log acknowledgement is the durable boundary; an upgrade
            // must never delay or abandon an event that has not reached it.
            if capture && !self.no_spawn {
                self.upgrade_after_capture = true;
                self.conn = Some(conn);
                return Ok(true);
            }
            if self.no_spawn {
                anyhow::bail!(
                    "daemon version {} is older than client {} and --no-spawn is set",
                    initialized.daemon_version,
                    self.host.version
                );
            }
            if handover_attempts == MAX_HANDOVER_ATTEMPTS {
                anyhow::bail!(
                    "daemon version {} is still older than client {} after {MAX_HANDOVER_ATTEMPTS} handover attempts",
                    initialized.daemon_version,
                    self.host.version
                );
            }
            conn.request(method::DAEMON_SHUTDOWN, serde_json::json!({}))
                .await?;
            handover_attempts += 1;
            drop(conn);
            wait_for_daemon_exit(&self.socket).await;
        }
    }

    /// Capture one event. Returns once the daemon has durably accepted it.
    pub(crate) async fn log(
        &mut self,
        env: &Envelope,
    ) -> anyhow::Result<Option<wire::HookWarning>> {
        let init = initialize_params(env, &self.host.version);
        let mut retrying = false;
        loop {
            let reused = self.conn.is_some();
            if !reused && !self.open(&init, retrying, true).await? {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                continue;
            }
            let Some(conn) = self.conn.as_mut() else {
                continue;
            };
            let result = match conn.request(method::EVENT_LOG, env).await {
                Ok(result) => result,
                // A reused connection may belong to a daemon that has since
                // exited; reconnect once before treating this as a failure.
                Err(_) if reused || retrying => {
                    self.conn = None;
                    retrying = true;
                    continue;
                }
                Err(error) => {
                    self.conn = None;
                    return Err(error);
                }
            };
            let result: wire::EventLogResult = serde_json::from_value(result)?;
            if result.accepted {
                if self.upgrade_after_capture {
                    // This timeout only bounds maintenance after durable capture.
                    // Failure leaves the accepted event with the old daemon.
                    let _ = tokio::time::timeout(
                        Duration::from_millis(250),
                        conn.request(method::DAEMON_SHUTDOWN, serde_json::json!({})),
                    )
                    .await;
                    self.upgrade_after_capture = false;
                    self.conn = None;
                }
                return Ok(result.warning);
            }
            // A quiescing daemon is handing over; capture with its replacement.
            self.conn = None;
            retrying = true;
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// A non-capture request over the same connection.
    pub(crate) async fn call<R: serde::de::DeserializeOwned>(
        &mut self,
        method: &str,
        params: impl serde::Serialize,
    ) -> anyhow::Result<R> {
        if self.conn.is_none() {
            let init = serde_json::json!({
                "protocol_version": PROTOCOL_VERSION,
                "client": {
                    "source": "import",
                    "daemon_version": self.host.version,
                    "pid": std::process::id()
                }
            });
            self.open(&init, false, false).await?;
        }
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| anyhow::anyhow!("daemon connection is unavailable"))?;
        let result = conn.call(method, params).await;
        if result.is_err() {
            self.conn = None;
        }
        result
    }
}

async fn wait_for_daemon_exit(socket: &std::path::Path) {
    for _ in 0..100 {
        if connect(socket).await.is_err() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// A shared daemon only moves forward. Released versions use semver; opaque
/// development versions retain the old exact-match handover behavior.
fn daemon_needs_upgrade(daemon_version: &str, client_version: &str) -> bool {
    if daemon_version == client_version {
        return false;
    }
    compare_daemon_versions(daemon_version, client_version).is_none_or(|ordering| ordering.is_lt())
}

pub(crate) fn compare_daemon_versions(left: &str, right: &str) -> Option<std::cmp::Ordering> {
    Some(
        semver::Version::parse(left)
            .ok()?
            .cmp(&semver::Version::parse(right).ok()?),
    )
}

/// Ask the daemon to flush a session, bounded by `timeout_ms`. A reliable
/// barrier: on return, every event enqueued before the call has been processed
/// and its spans emitted to the sink.
pub async fn flush_session(
    session_id: &str,
    socket: &std::path::Path,
    timeout_ms: u64,
) -> anyhow::Result<wire::FlushResult> {
    let stream = connect(socket).await?;
    let mut conn = Conn::new(stream);
    conn.initialize("flush").await?;
    let params = wire::FlushParams {
        session_id: session_id.to_string(),
        timeout_ms,
    };
    conn.call(method::SESSION_FLUSH, params).await
}

/// Flush every daemon session accepted from one managed child process tree.
/// A missing daemon is not itself a failure: the daemon may have idle-exited
/// after draining every session, so acceptance is checked against the
/// persisted managed-run record instead.
pub async fn flush_managed_run(
    managed_run_id: &str,
    socket: &std::path::Path,
    timeout_ms: u64,
) -> anyhow::Result<wire::FlushResult> {
    flush_managed_run_in(
        managed_run_id,
        socket,
        timeout_ms,
        &paths::data_dir(None),
        None,
    )
    .await
}

/// The daemon spends at most `timeout_ms` finalizing a managed run and then
/// answers `flushed: false` with a pending count. The client waits an extra
/// half of that budget (covering connect, initialize, and the ingress
/// barrier) so the daemon's answer normally arrives before the client gives
/// up on a hung daemon.
fn managed_run_flush_client_timeout(timeout_ms: u64) -> Duration {
    Duration::from_millis(timeout_ms.saturating_add(timeout_ms / 2))
}

pub(crate) async fn flush_managed_run_in(
    managed_run_id: &str,
    socket: &std::path::Path,
    timeout_ms: u64,
    data_dir: &std::path::Path,
    terminal_event: Option<&Envelope>,
) -> anyhow::Result<wire::FlushResult> {
    let client_timeout = managed_run_flush_client_timeout(timeout_ms);
    tokio::time::timeout(client_timeout, async {
        let stream = match connect(socket).await {
            Ok(stream) => stream,
            Err(error) => {
                if terminal_event.is_some() {
                    tracing::warn!(%error, managed_run_id, "could not capture managed run result");
                }
                let accepted_sessions = journal::read_managed_run_keys(data_dir, managed_run_id)
                    .await
                    .len() as u64;
                return Ok(wire::FlushResult {
                    flushed: true,
                    pending: 0,
                    accepted_sessions,
                });
            }
        };
        let mut conn = Conn::new(stream);
        conn.initialize("managed-run-flush").await?;
        if let Some(event) = terminal_event {
            match conn
                .call::<wire::EventLogResult>(method::EVENT_LOG, event)
                .await
            {
                Ok(result) if result.accepted => {}
                Ok(_) => tracing::warn!(managed_run_id, "daemon did not accept managed run result"),
                Err(error) => {
                    tracing::warn!(%error, managed_run_id, "could not capture managed run result")
                }
            }
        }
        let params = ManagedRunFlushParams {
            managed_run_id: managed_run_id.to_string(),
            timeout_ms,
        };
        conn.call(method::MANAGED_RUN_FLUSH, params).await
    })
    .await
    .map_err(|_| {
        anyhow::anyhow!(
            "managed run flush timed out after {}ms",
            client_timeout.as_millis()
        )
    })?
}

/// Query daemon status. `Ok(None)` means no daemon is running.
pub async fn run_status(args: StatusArgs) -> anyhow::Result<Option<StatusResult>> {
    let socket = paths::socket_path(args.socket.as_deref());
    let stream = match connect(&socket).await {
        Ok(s) => s,
        Err(_) => return Ok(None),
    };
    Ok(Some(status_over(stream, args.session_id).await?))
}

/// Query status over an already-open daemon connection.
pub(crate) async fn status_over(
    stream: ClientStream,
    session_id: Option<String>,
) -> anyhow::Result<StatusResult> {
    let mut conn = Conn::new(stream);
    conn.initialize("status").await?;
    conn.call(method::STATUS_GET, wire::StatusParams { session_id })
        .await
}

/// Request shutdown directly, without waiting for a status snapshot.
/// Missing and stale endpoints mean there is no daemon to stop.
pub(crate) async fn stop_daemon(socket: &Path) -> anyhow::Result<bool> {
    let stream = match connect(socket).await {
        Ok(stream) => stream,
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
            ) =>
        {
            return Ok(false)
        }
        Err(error) => return Err(error.into()),
    };
    let mut conn = Conn::new(stream);
    let response: wire::ShutdownResult = conn
        .call(method::DAEMON_SHUTDOWN, serde_json::json!({}))
        .await?;
    anyhow::ensure!(response.ok, "tracing daemon refused shutdown");
    Ok(true)
}

/// Request a graceful daemon shutdown. Primarily useful for lifecycle
/// management and transport integration tests.
pub async fn shutdown_daemon(socket: &std::path::Path) -> anyhow::Result<()> {
    let stream = connect(socket).await?;
    let mut conn = Conn::new(stream);
    conn.request(method::DAEMON_SHUTDOWN, serde_json::json!({}))
        .await?;
    Ok(())
}

#[cfg(all(test, unix))]
mod stop_tests {
    use super::*;

    #[tokio::test]
    async fn stop_preserves_shutdown_failures() {
        for refused in [true, false] {
            let temp = tempfile::tempdir().unwrap();
            let socket = temp.path().join("daemon.sock");
            let listener = tokio::net::UnixListener::bind(&socket).unwrap();
            let peer = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let (read, mut write) = stream.into_split();
                let line = BufReader::new(read)
                    .lines()
                    .next_line()
                    .await
                    .unwrap()
                    .unwrap();
                let request: Request = serde_json::from_str(&line).unwrap();
                if refused {
                    let response =
                        Response::serialized(request.id, wire::ShutdownResult { ok: false });
                    write
                        .write_all(
                            format!("{}\n", serde_json::to_string(&response).unwrap()).as_bytes(),
                        )
                        .await
                        .unwrap();
                }
            });
            assert!(stop_daemon(&socket).await.is_err());
            peer.await.unwrap();
        }
    }
}
