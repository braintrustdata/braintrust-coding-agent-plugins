use crate::support::ingest::{IngestMock, IngestScenario};
use crate::support::server::TestServer;
use bt_daemon::{flush_session, run_status, StatusArgs};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tempfile::TempDir;
use tokio::process::{Child, Command};
#[cfg(windows)]
use uuid::Uuid;

const INFERENCE_MODE_ENV: &str = "BT_AGENT_INFERENCE_MODE";
const INGEST_MODE_ENV: &str = "BT_AGENT_INGEST_MODE";
const BT_BIN_ENV: &str = "BT_AGENT_BT_BIN";
const PROFILE_ENV: &str = "BT_AGENT_PROFILE";
const ORG_ENV: &str = "BT_AGENT_ORG";
const PROJECT_ENV: &str = "BT_AGENT_PROJECT";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TestBackendMode {
    Mock,
    Live,
}

impl TestBackendMode {
    fn from_env(name: &str) -> Self {
        match std::env::var(name).as_deref() {
            Ok("live") => Self::Live,
            Ok("mock" | "deterministic") | Err(std::env::VarError::NotPresent) => Self::Mock,
            Ok(value) => panic!("{name} must be `mock` or `live`, got {value:?}"),
            Err(error) => panic!("could not read {name}: {error}"),
        }
    }
}

pub struct AgentTestWorld {
    inference_mode: TestBackendMode,
    ingest_mode: TestBackendMode,
    root: TempDir,
    collector: IngestMock,
    collector_server: TestServer,
    daemon: Child,
    wrapper_dir: PathBuf,
    socket: PathBuf,
    data_dir: PathBuf,
    config_path: PathBuf,
}

pub fn daemon_command() -> Command {
    Command::new(env!("CARGO_BIN_EXE_bt-daemon"))
}

pub fn command(program: impl AsRef<std::ffi::OsStr>) -> Command {
    Command::new(program)
}

impl AgentTestWorld {
    pub async fn start() -> Self {
        Self::start_with_session_idle_timeout(None).await
    }

    /// Start with a shorter session retirement interval, so a scenario can
    /// cross daemon retirement within one agent turn.
    pub async fn start_with_session_idle_timeout(session_idle_timeout_secs: Option<u64>) -> Self {
        let inference_mode = TestBackendMode::from_env(INFERENCE_MODE_ENV);
        let ingest_mode = TestBackendMode::from_env(INGEST_MODE_ENV);
        let root = tempfile::tempdir().expect("create agent test root");
        let collector = IngestMock::new();
        let collector_server = TestServer::start(collector.router()).await;
        let wrapper_dir = root.path().join("bin");
        let data_dir = root.path().join("daemon");
        let socket = test_endpoint(root.path());
        let config_path = data_dir.join("config.json");
        let profile = selection(PROFILE_ENV, "BRAINTRUST_PROFILE");
        let org = selection(ORG_ENV, "BRAINTRUST_ORG_NAME");
        let project = std::env::var(PROJECT_ENV).unwrap_or_else(|_| "agent-e2e".into());
        std::fs::create_dir_all(&wrapper_dir).expect("create wrapper directory");
        std::fs::create_dir_all(&data_dir).expect("create daemon data directory");
        // Keep daemon diagnostics available without an unread pipe that can
        // fill and block the daemon during longer integration scenarios.
        let daemon_stderr = std::fs::File::create(data_dir.join("daemon-stderr.log"))
            .expect("create daemon stderr capture");
        std::fs::write(
            &config_path,
            serde_json::to_vec_pretty(&json!({
                "trace_to_braintrust": true,
                "route": {
                    "auth": {"profile": profile, "org_name": org},
                    "destination": {"type": "project_logs", "project_name": project},
                    "flush_mode": "flush_on_turn_end",
                    "additional_metadata": {"test_harness": true}
                }
            }))
            .unwrap(),
        )
        .expect("write daemon config");

        let daemon_binary = Path::new(env!("CARGO_BIN_EXE_bt-daemon"));
        let mut command = if ingest_mode == TestBackendMode::Live {
            let bt_binary = std::env::var_os(BT_BIN_ENV).unwrap_or_else(|| "bt".into());
            write_bt_host_wrapper(&wrapper_dir, Path::new(&bt_binary));
            let mut command = Command::new(bt_binary);
            command.args(["trace", "daemon"]);
            if let Some(profile) = selection(PROFILE_ENV, "BRAINTRUST_PROFILE") {
                command.arg("--profile").arg(profile);
            }
            if let Some(org) = selection(ORG_ENV, "BRAINTRUST_ORG_NAME") {
                command.arg("--org").arg(org);
            }
            command
        } else {
            write_bt_wrapper(&wrapper_dir, daemon_binary);
            let mut command = Command::new(daemon_binary);
            command.arg("serve");
            command
        };
        command
            .arg("--socket")
            .arg(&socket)
            .arg("--data-dir")
            .arg(&data_dir)
            .arg("--idle-timeout-secs")
            .arg("0")
            .args(
                session_idle_timeout_secs
                    .into_iter()
                    .flat_map(|secs| ["--session-idle-timeout-secs".to_owned(), secs.to_string()]),
            )
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(daemon_stderr))
            .kill_on_drop(true);
        if ingest_mode == TestBackendMode::Mock {
            command
                .env("BRAINTRUST_API_KEY", "test-key")
                .env("BRAINTRUST_API_URL", collector_server.uri())
                .env("BRAINTRUST_APP_URL", collector_server.uri())
                .env("BRAINTRUST_PROJECT", "agent-e2e");
        }
        let daemon = command.spawn().expect("start daemon");

        wait_for_daemon(&socket).await;
        Self {
            inference_mode,
            ingest_mode,
            root,
            collector,
            collector_server,
            daemon,
            wrapper_dir,
            socket,
            data_dir,
            config_path,
        }
    }

    pub fn uses_mock_inference(&self) -> bool {
        self.inference_mode == TestBackendMode::Mock
    }

    pub fn uses_live_inference(&self) -> bool {
        self.inference_mode == TestBackendMode::Live
    }

    pub fn uploaded_attachment(&self, key: &str) -> Option<Vec<u8>> {
        self.collector.attachment(key)
    }

    pub fn uses_mock_ingest(&self) -> bool {
        self.ingest_mode == TestBackendMode::Mock
    }

    pub fn workspace(&self) -> PathBuf {
        let workspace = self.root.path().join("workspace");
        std::fs::create_dir_all(&workspace).expect("create agent workspace");
        workspace
    }

    pub fn temp_path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    #[cfg(unix)]
    pub fn socket(&self) -> &Path {
        &self.socket
    }

    pub fn configure(&self, command: &mut Command) {
        let path = std::env::var_os("PATH").unwrap_or_default();
        let mut entries = vec![self.wrapper_dir.clone()];
        entries.extend(std::env::split_paths(&path));
        let combined = std::env::join_paths(entries).expect("construct test PATH");
        command
            .env("PATH", combined)
            .env("BRAINTRUST_DAEMON_SOCKET", &self.socket)
            .env("BRAINTRUST_DAEMON_DATA_DIR", &self.data_dir)
            .env("BRAINTRUST_DAEMON_CONFIG", &self.config_path)
            .env("BRAINTRUST_FLUSH_ON_TURN_END", "true")
            .env("BRAINTRUST_ADDITIONAL_METADATA", r#"{"test_harness":true}"#)
            .stdin(Stdio::null());
        if let Ok(profile) = std::env::var(PROFILE_ENV) {
            command.env("BRAINTRUST_PROFILE", profile);
        }
        if let Ok(org) = std::env::var(ORG_ENV) {
            command.env("BRAINTRUST_ORG_NAME", org);
        }
        if let Ok(project) = std::env::var(PROJECT_ENV) {
            command.env("BRAINTRUST_PROJECT", project);
        }
        if self.uses_mock_ingest() {
            command
                .env("BRAINTRUST_API_KEY", "test-key")
                .env("BRAINTRUST_API_URL", self.collector_server.uri())
                .env("BRAINTRUST_APP_URL", self.collector_server.uri())
                .env("BRAINTRUST_PROJECT", "agent-e2e");
        }
    }

    pub async fn output(&self, command: &mut Command) -> std::process::Output {
        use std::io::{Read, Seek};
        let program = command
            .as_std()
            .get_program()
            .to_string_lossy()
            .into_owned();
        let args: Vec<_> = command
            .as_std()
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        // An agent's detached descendants may inherit output handles. Files
        // let us collect the foreground command's output without waiting for
        // those descendants to close a pipe after the command exits.
        let mut stdout = tempfile::tempfile().expect("create stdout capture");
        let mut stderr = tempfile::tempfile().expect("create stderr capture");
        command
            .stdout(Stdio::from(
                stdout.try_clone().expect("clone stdout capture"),
            ))
            .stderr(Stdio::from(
                stderr.try_clone().expect("clone stderr capture"),
            ))
            .kill_on_drop(true);
        let mut child = command.spawn().expect("spawn agent command");
        let status = match tokio::time::timeout(Duration::from_secs(90), child.wait()).await {
            Ok(status) => status.expect("wait for agent command"),
            Err(_) => {
                let mut out = String::new();
                let mut err = String::new();
                let _ = stdout.rewind();
                let _ = stderr.rewind();
                let _ = stdout.read_to_string(&mut out);
                let _ = stderr.read_to_string(&mut err);
                #[cfg(unix)]
                let processes = match tokio::time::timeout(
                    Duration::from_secs(3),
                    self::command("ps")
                        .args(["-eo", "pid,ppid,stat,comm"])
                        .output(),
                )
                .await
                {
                    Ok(Ok(output)) => String::from_utf8_lossy(&output.stdout).into_owned(),
                    _ => String::from("process listing unavailable"),
                };
                #[cfg(not(unix))]
                let processes = String::from("process listing unavailable");
                panic!(
                    "agent command timed out: {program} {args:?} pid {:?}; stdout:\n{out}\nstderr:\n{err}\nprocesses:\n{processes}\n{}; daemon files:\n{}",
                    child.id(),
                    self.collector.diagnostics(),
                    directory_contents(&self.data_dir)
                );
            }
        };
        let mut stdout_bytes = Vec::new();
        let mut stderr_bytes = Vec::new();
        stdout.rewind().expect("rewind stdout capture");
        stderr.rewind().expect("rewind stderr capture");
        stdout
            .read_to_end(&mut stdout_bytes)
            .expect("read stdout capture");
        stderr
            .read_to_end(&mut stderr_bytes)
            .expect("read stderr capture");
        std::process::Output {
            status,
            stdout: stdout_bytes,
            stderr: stderr_bytes,
        }
    }

    pub async fn wait_for_trace_rows(&self) -> Vec<Value> {
        self.wait_for_trace_rows_matching(|rows| !rows.is_empty())
            .await
    }

    pub async fn wait_for_trace_rows_matching(
        &self,
        predicate: impl Fn(&[Value]) -> bool,
    ) -> Vec<Value> {
        for _ in 0..100 {
            let rows = self.collector.rows();
            if predicate(&rows) {
                return rows;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!(
            "daemon delivered no trace rows; {}; daemon files:\n{}",
            self.collector.diagnostics(),
            directory_contents(&self.data_dir)
        );
    }

    /// Wait for the stable trace-delivery invariant in every backend mode.
    /// Mock ingest returns captured rows for ordinary assertions; live ingest
    /// verifies daemon emission and sink health.
    pub async fn wait_for_trace_delivery(&self) -> Vec<Value> {
        if self.uses_mock_ingest() {
            self.wait_for_trace_rows().await
        } else {
            self.wait_for_live_ingest().await
        }
    }

    pub async fn wait_for_mock_ingest_scenario(&self, scenario: &IngestScenario) -> Vec<Value> {
        assert!(
            self.uses_mock_ingest(),
            "ingest scenarios require mock ingest"
        );
        let mut last_error = String::new();
        for _ in 0..100 {
            match self.collector.evaluate(scenario) {
                Ok(rows) => return rows,
                Err(error) => last_error = error,
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!(
            "ingest scenario did not complete: {last_error}; {}; daemon files:\n{}",
            self.collector.diagnostics(),
            directory_contents(&self.data_dir)
        );
    }

    async fn wait_for_live_ingest(&self) -> Vec<Value> {
        let mut last_status = String::new();
        for _ in 0..100 {
            match run_status(StatusArgs {
                socket: Some(self.socket.clone()),
                session_id: None,
            })
            .await
            {
                Ok(Some(status)) => {
                    last_status = format!("{:?}", status.sessions);
                    let emitted = status
                        .sessions
                        .iter()
                        .any(|session| session.spans_emitted > 0);
                    let errors = status
                        .sessions
                        .iter()
                        .filter_map(|session| session.last_error.as_deref())
                        .collect::<Vec<_>>();
                    assert!(
                        errors.is_empty(),
                        "live ingest reported daemon sink errors: {errors:?}"
                    );
                    if emitted {
                        for session in &status.sessions {
                            let result = flush_session(&session.session_id, &self.socket, 10_000)
                                .await
                                .unwrap_or_else(|error| {
                                    panic!(
                                        "failed to flush live ingest session {}: {error}",
                                        session.session_id
                                    )
                                });
                            assert!(
                                result.flushed && result.pending == 0,
                                "live ingest session {} did not flush: {result:?}",
                                session.session_id
                            );
                            if let Some(permalink) = &session.permalink {
                                eprintln!("Braintrust trace: {permalink}");
                            }
                        }
                        let flushed_status = run_status(StatusArgs {
                            socket: Some(self.socket.clone()),
                            session_id: None,
                        })
                        .await
                        .expect("query daemon status after live ingest flush")
                        .expect("daemon stopped during live ingest flush");
                        let flush_errors = flushed_status
                            .sessions
                            .iter()
                            .filter_map(|session| session.last_error.as_deref())
                            .collect::<Vec<_>>();
                        assert!(
                            flush_errors.is_empty(),
                            "live ingest flush reported daemon sink errors: {flush_errors:?}"
                        );
                        return Vec::new();
                    }
                }
                Ok(None) => last_status = "daemon not running".into(),
                Err(error) => last_status = error.to_string(),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("live ingest emitted no spans; last daemon status: {last_status}");
    }
}

fn selection(primary: &str, fallback: &str) -> Option<String> {
    std::env::var(primary)
        .ok()
        .or_else(|| std::env::var(fallback).ok())
        .filter(|value| !value.trim().is_empty())
}

impl Drop for AgentTestWorld {
    fn drop(&mut self) {
        let _ = self.daemon.start_kill();
    }
}

#[cfg(unix)]
fn write_bt_wrapper(directory: &Path, daemon_binary: &Path) {
    use std::os::unix::fs::PermissionsExt;

    let path = directory.join("bt");
    let script = format!(
        "#!/bin/sh\ncase \"$1\" in trace) shift;; esac\nexec '{}' \"$@\"\n",
        daemon_binary.display()
    );
    std::fs::write(&path, script).expect("write bt test wrapper");
    let mut permissions = std::fs::metadata(&path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&path, permissions).expect("make bt wrapper executable");
}

#[cfg(unix)]
fn write_bt_host_wrapper(directory: &Path, bt_binary: &Path) {
    use std::os::unix::fs::PermissionsExt;

    let path = directory.join("bt");
    let script = format!("#!/bin/sh\nexec '{}' \"$@\"\n", bt_binary.display());
    std::fs::write(&path, script).expect("write bt host wrapper");
    let mut permissions = std::fs::metadata(&path).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&path, permissions).expect("make bt host wrapper executable");
}

// Hooks run once per agent event, so the Windows wrappers stay in batch.
// Starting PowerShell for each hook dominated Windows test time.
#[cfg(windows)]
fn write_bt_wrapper(directory: &Path, daemon_binary: &Path) {
    // `bt-daemon` has no `trace` subcommand; drop the prefix that hooks pass
    // to `bt`. The hook arguments are plain flags, so `%*` forwards safely.
    std::fs::write(
        directory.join("bt.cmd"),
        format!(
            "@echo off\r\n\
             setlocal\r\n\
             set \"BT_ARGS=%*\"\r\n\
             if /I \"%~1\"==\"trace\" set \"BT_ARGS=%BT_ARGS:~6%\"\r\n\
             \"{}\" %BT_ARGS%\r\n",
            daemon_binary.display()
        ),
    )
    .expect("write bt command wrapper");

    // Claude Code, and some Codex releases, launch the portable `command`
    // hook through Git Bash even on Windows. Git Bash does not resolve
    // PATHEXT, so expose an extensionless shim in addition to bt.cmd.
    let shell_binary = daemon_binary.to_string_lossy().replace('\\', "/");
    let shell = format!(
        "#!/bin/sh\ncase \"$1\" in trace) shift;; esac\nexec '{}' \"$@\"\n",
        shell_binary
    );
    std::fs::write(directory.join("bt"), shell).expect("write bt Git Bash wrapper");
}

#[cfg(windows)]
fn write_bt_host_wrapper(directory: &Path, bt_binary: &Path) {
    std::fs::write(
        directory.join("bt.cmd"),
        format!("@\"{}\" %*\r\n", bt_binary.display()),
    )
    .expect("write bt host command wrapper");

    let shell_binary = bt_binary.to_string_lossy().replace('\\', "/");
    std::fs::write(
        directory.join("bt"),
        format!("#!/bin/sh\nexec '{}' \"$@\"\n", shell_binary),
    )
    .expect("write bt host Git Bash wrapper");
}

#[cfg(unix)]
fn test_endpoint(root: &Path) -> PathBuf {
    root.join("daemon.sock")
}

#[cfg(windows)]
fn test_endpoint(_root: &Path) -> PathBuf {
    PathBuf::from(format!(
        r"\\.\pipe\braintrust-bt-daemon-test-{}",
        Uuid::new_v4()
    ))
}

async fn wait_for_daemon(endpoint: &Path) {
    for _ in 0..100 {
        if matches!(
            run_status(StatusArgs {
                socket: Some(endpoint.to_path_buf()),
                session_id: None,
            })
            .await,
            Ok(Some(_))
        ) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("daemon endpoint was not ready at {}", endpoint.display());
}

fn directory_contents(root: &Path) -> String {
    fn visit(path: &Path, output: &mut String) {
        let Ok(entries) = std::fs::read_dir(path) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                visit(&path, output);
            } else {
                let body = std::fs::read_to_string(&path).unwrap_or_else(|_| "<binary>".into());
                output.push_str(&format!("{}:\n{}\n", path.display(), body));
            }
        }
    }
    let mut output = String::new();
    visit(root, &mut output);
    output
}
