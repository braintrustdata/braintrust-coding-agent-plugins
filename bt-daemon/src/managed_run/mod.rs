//! Managed runs: launch a coding agent with hooks injected for this
//! invocation only, then flush the traces it produced.

mod claude;
mod codex;
mod cursor;
mod devin;
mod devin_otlp;
pub(crate) mod muse;
mod opencode;
mod pi;

use std::ffi::OsString;
use std::io::IsTerminal;
use std::path::PathBuf;
use std::process::Stdio;

use crate::agents::{registrar, Agent};
use crate::args::{RunArgs, RunHookCommand, RunSource};
use crate::client::{flush_managed_run_in, shutdown_daemon};
use crate::hook::MANAGED_RUN_ID_ENV;
use crate::route::resolve_span_plugin_paths;
use crate::wire::{self, SessionRoute};
use crate::{env, paths, settings, subprocess};

const MANAGED_RUN_FLUSH_TIMEOUT_MS: u64 = 10_000;
pub(crate) const CLAUDE_BUDGET_LIMIT_EVENT: &str = "ManagedBudgetLimit";

/// The agent-specific parts of a managed run. Implemented in each agent's
/// module here and registered in [`crate::agents`].
pub(crate) trait ManagedRun: Agent {
    /// The environment variable that overrides the agent executable, and the
    /// executable used otherwise.
    fn executable(&self) -> (&'static str, &'static str);

    /// Reject agent arguments or stdio that cannot produce a complete trace.
    fn check(&self, _agent_args: &[OsString], _terminal: Terminal) -> anyhow::Result<()> {
        Ok(())
    }

    /// Inject hooks for this invocation that call `hook_command`.
    fn inject(
        &self,
        hook_command: &RunHookCommand,
        managed_run_id: &str,
    ) -> anyhow::Result<Injection>;

    /// Combine invocation options with user arguments in the agent's native order.
    fn invocation_args(
        &self,
        injection_args: Vec<OsString>,
        agent_args: Vec<OsString>,
    ) -> Vec<OsString> {
        injection_args.into_iter().chain(agent_args).collect()
    }

    /// Agents that sanitize hook environments need an already-running daemon
    /// and a private context file instead of relying on inherited settings.
    fn needs_daemon_host(&self) -> bool {
        false
    }

    fn inject_with_context(
        &self,
        hook: &RunHookCommand,
        id: &str,
        _route: &SessionRoute,
        _socket: &std::path::Path,
    ) -> anyhow::Result<Injection> {
        self.inject(hook, id)
    }
}

/// Whether the managed run's stdin and stdout are terminals.
#[derive(Clone, Copy)]
pub(crate) struct Terminal {
    pub stdin: bool,
    pub stdout: bool,
}

/// What an agent adds to its managed invocation.
#[derive(Default)]
pub(crate) struct Injection {
    /// Arguments placed before the user's agent arguments.
    pub args: Vec<OsString>,
    pub env: Vec<(&'static str, String)>,
    /// Kept alive until the agent exits, then dropped in order to clean up.
    pub guards: Vec<Box<dyn Send>>,
}

/// Launch a coding agent with inherited stdio and inject Braintrust hooks for
/// this invocation, without requiring the tracing plugin to be installed or
/// enabled globally.
pub async fn run_traced(
    args: RunArgs,
    hook_command: RunHookCommand,
    route: SessionRoute,
) -> anyhow::Result<std::process::ExitStatus> {
    run_traced_inner(args, hook_command, route, None).await
}

/// Launch an agent whose sanitized hooks require the embedding daemon host.
pub async fn run_traced_with_host(
    args: RunArgs,
    hook_command: RunHookCommand,
    route: SessionRoute,
    host: crate::HostInfo,
) -> anyhow::Result<std::process::ExitStatus> {
    run_traced_inner(args, hook_command, route, Some(host)).await
}

async fn run_traced_inner(
    args: RunArgs,
    hook_command: RunHookCommand,
    mut route: SessionRoute,
    host: Option<crate::HostInfo>,
) -> anyhow::Result<std::process::ExitStatus> {
    args.validate_parent()?;
    if let Some(components) = args.parent {
        route.destination = Some(wire::TraceDestination::ParentSpan { components });
    }
    apply_run_span_plugins(
        &mut route,
        &args.plugin,
        args.inherit && !args.no_inherit_plugins,
    )?;
    let name = args.source.identity().id;
    let agent = registrar()
        .run
        .get(name)
        .unwrap_or_else(|| panic!("no managed run is registered for {name}"));
    agent.check(
        &args.agent_args,
        Terminal {
            stdin: std::io::stdin().is_terminal(),
            stdout: std::io::stdout().is_terminal(),
        },
    )?;
    if route.destination.is_none() {
        anyhow::bail!(
            "managed run requires a trace destination; select a project, object destination, or parent span"
        );
    }
    let (executable_env, default_executable) = agent.executable();
    let executable =
        env::var_os(executable_env).unwrap_or_else(|| OsString::from(default_executable));
    let managed_run_id = uuid::Uuid::new_v4().to_string();
    // A caller-supplied socket is already an explicit daemon boundary (for
    // example an integration harness or a deliberately isolated runtime).
    // Only create our own boundary when environment auth would otherwise use
    // the ambient shared daemon.
    let isolate_daemon = (agent.needs_daemon_host()
        || route.auth.effective_source() == wire::AuthSource::Environment)
        && env::var_os(paths::SOCKET_ENV).is_none();
    let isolated_runtime = isolate_daemon
        .then(|| ManagedRunRuntime::new(&managed_run_id))
        .transpose()?;
    let socket = isolated_runtime
        .as_ref()
        .map(|runtime| runtime.socket.clone())
        .unwrap_or_else(|| paths::socket_path(None));
    let devin_capture = if args.source == RunSource::Devin {
        let host = host
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("managed Devin runs require run_traced_with_host"))?;
        Some((devin::LocalCapture::start().await?, host))
    } else {
        None
    };
    let mut injection = if let Some((capture, _)) = &devin_capture {
        capture.inject(&hook_command)?
    } else if args.source == RunSource::OpenCode {
        let v2 = opencode::is_v2(&executable).await?;
        opencode::inject_for_version(v2, &args.agent_args)?
    } else {
        agent.inject_with_context(&hook_command, &managed_run_id, &route, &socket)?
    };
    if args.source == RunSource::Codex {
        let executable_for_trust =
            std::env::var_os("CODEX_BIN").unwrap_or_else(|| OsString::from("codex"));
        let cwd = std::env::current_dir()?;
        let (unix_command, windows_command) =
            crate::managed_run::codex::managed_commands(&hook_command)?;
        let expected_command = if cfg!(windows) {
            windows_command
        } else {
            unix_command
        };
        let trust_override = crate::codex_hooks::run_trust_override(
            &executable_for_trust,
            &cwd,
            &injection.args,
            &expected_command,
        )
        .await?;
        injection.args.push(OsString::from("-c"));
        injection.args.push(trust_override);
    }
    if agent.needs_daemon_host() {
        if let Some(host) = host.as_ref() {
            // Sanitized hooks cannot spawn a daemon. Prepare the resolved
            // endpoint even when the caller supplied a fresh explicit socket.
            drop(
                crate::client::ensure_daemon_in(
                    &socket,
                    host,
                    false,
                    isolated_runtime
                        .as_ref()
                        .map(|runtime| runtime.temp_dir.path()),
                )
                .await?,
            );
        } else {
            // Existing callers without host information may use an already
            // listening explicit daemon, but must never launch untraceable work.
            drop(crate::transport::connect(&socket).await.map_err(|_| {
                anyhow::anyhow!(
                    "Muse managed runs require run_traced_with_host to start a daemon at {}",
                    socket.display()
                )
            })?);
        }
    }
    let budget_route = (args.source == RunSource::Claude
        && claude::observes_budget_result(&args.agent_args))
    .then(|| route.clone());
    let devin_route = devin_capture.as_ref().map(|_| route.clone());
    let invocation_settings = serde_json::to_string(&settings::InvocationSettings::enabled(route))?;
    let mut command: tokio::process::Command = subprocess::interactive_command(&executable).into();
    command
        .args(agent.invocation_args(injection.args, args.agent_args))
        .env("_BT_TRACE_MANAGED_RUN", "1")
        .env(MANAGED_RUN_ID_ENV, &managed_run_id)
        .env(settings::INVOCATION_SETTINGS_ENV, invocation_settings);
    env::mirror_aliases(&mut command);
    if let Some(runtime) = &isolated_runtime {
        env::set_with_alias(&mut command, paths::SOCKET_ENV, &runtime.socket);
        env::set_with_alias(&mut command, paths::DATA_DIR_ENV, runtime.temp_dir.path());
    }
    command.envs(injection.env);
    if budget_route.is_some() {
        command.stdout(Stdio::piped());
    }
    let _guards = injection.guards;
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            if agent.needs_daemon_host() && isolated_runtime.is_some() {
                let _ = shutdown_daemon(&socket).await;
            }
            return Err(anyhow::anyhow!(
                "failed to launch {}: {error}",
                executable.to_string_lossy()
            ));
        }
    };
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);

    let child_stdout = child.stdout.take();
    let (status, budget_session) = tokio::select! {
        (status, budget_session) = async {
            let Some(child_stdout) = child_stdout else { return (child.wait().await, None) };
            let (notify_exit, child_exited) = tokio::sync::oneshot::channel();
            let wait = async {
                let status = child.wait().await;
                // The relay may already have reached EOF.
                let _ = notify_exit.send(());
                status
            };
            tokio::join!(wait, async {
                match claude::observe_budget_result(child_stdout, tokio::io::stdout(), child_exited).await {
                    Ok(session) => session,
                    Err(error) => {
                        if error.kind() != std::io::ErrorKind::BrokenPipe {
                            tracing::warn!(%error, "could not relay Claude's stdout");
                        }
                        None
                    }
                }
            })
        } => (status.map_err(anyhow::Error::from), budget_session),
        result = &mut interrupt => {
            let status = match result {
                Ok(()) => {
                    let kill_result = child.start_kill();
                    let wait_result = child.wait().await;
                    kill_result
                        .map_err(anyhow::Error::from)
                        .and_then(|()| wait_result.map_err(anyhow::Error::from))
                }
                Err(error) => Err(error.into()),
            };
            (status, None)
        }
    };
    let budget_event = budget_session
        .zip(budget_route)
        .map(|(session_id, route)| wire::Envelope {
            source: name.into(),
            source_version: None,
            plugin_version: None,
            session_id,
            event: CLAUDE_BUDGET_LIMIT_EVENT.into(),
            ts_ms: crate::pipeline::recovery::now_ms(),
            managed_run_id: Some(managed_run_id.clone()),
            capture: None,
            payload: serde_json::Value::Null,
            route: Some(route),
            config: None,
        });
    let socket = isolated_runtime
        .as_ref()
        .map(|runtime| runtime.socket.clone())
        .unwrap_or_else(|| paths::socket_path(None));
    let data_dir = isolated_runtime
        .as_ref()
        .map(|runtime| runtime.temp_dir.path().to_path_buf())
        .unwrap_or_else(|| paths::data_dir(None));
    if let Some(((capture, host), route)) = devin_capture.zip(devin_route) {
        let result = async {
            if isolated_runtime.is_some() {
                // The injected hooks may never have started the isolated daemon.
                drop(crate::client::ensure_daemon_in(&socket, host, false, Some(&data_dir)).await?);
            }
            let mut client = crate::client::DaemonClient::new(&socket, host, false);
            for envelope in capture.envelopes(&managed_run_id, &route).await? {
                client.log(&envelope).await?;
            }
            Ok::<(), anyhow::Error>(())
        };
        if let Err(error) =
            crate::hook::with_hook_capture_timeout(Some(MANAGED_RUN_FLUSH_TIMEOUT_MS), result).await
        {
            tracing::warn!(%error, "could not journal Devin's local telemetry and recovery export");
        }
    }
    match flush_managed_run_in(
        &managed_run_id,
        &socket,
        MANAGED_RUN_FLUSH_TIMEOUT_MS,
        &data_dir,
        budget_event.as_ref(),
    )
    .await
    {
        Ok(result) if result.accepted_sessions == 0 => tracing::warn!(
            managed_run_id,
            "managed run produced no accepted trace events"
        ),
        Ok(result) if result.flushed => {}
        Ok(result) => tracing::warn!(
            managed_run_id,
            pending = result.pending,
            "managed run trace flush timed out"
        ),
        Err(error) => tracing::warn!(managed_run_id, %error, "managed run trace flush failed"),
    }
    if let Some(runtime) = &isolated_runtime {
        let _ = shutdown_daemon(&socket).await;
        if let Err(error) =
            crate::plugin_diagnostics::merge(runtime.temp_dir.path(), &paths::data_dir(None))
        {
            tracing::warn!(managed_run_id, %error, "failed to preserve managed-run plugin diagnostics");
        }
    }
    status
}

struct ManagedRunRuntime {
    temp_dir: tempfile::TempDir,
    socket: std::path::PathBuf,
}

impl ManagedRunRuntime {
    fn new(_managed_run_id: &str) -> anyhow::Result<Self> {
        let temp_dir = tempfile::Builder::new().prefix("bt-trace-run-").tempdir()?;
        #[cfg(unix)]
        let socket = temp_dir.path().join("daemon.sock");
        #[cfg(windows)]
        let socket = std::path::PathBuf::from(format!(
            r"\\.\pipe\braintrust-bt-daemon-managed-{_managed_run_id}"
        ));
        Ok(Self { temp_dir, socket })
    }
}

fn apply_run_span_plugins(
    route: &mut SessionRoute,
    plugins: &[PathBuf],
    append: bool,
) -> anyhow::Result<()> {
    let resolved = resolve_span_plugin_paths(plugins)?;
    if append {
        route.span_plugins.extend(resolved);
    } else {
        route.span_plugins = resolved;
    }
    Ok(())
}

pub(super) fn managed_hook_shell_command(
    hook_command: &RunHookCommand,
    source: &str,
    windows: bool,
) -> anyhow::Result<String> {
    let mut argv = Vec::with_capacity(hook_command.args.len() + 4);
    argv.push(hook_command.program.clone());
    argv.extend(hook_command.args.iter().cloned());
    argv.push(OsString::from("--source"));
    argv.push(OsString::from(source));
    argv.push(OsString::from("--managed-run-hook"));
    let mut rendered = Vec::with_capacity(argv.len());
    for arg in argv {
        let arg = arg
            .into_string()
            .map_err(|_| anyhow::anyhow!("managed hook command contains non-Unicode argv"))?;
        rendered.push(if windows {
            quote_windows_command_arg(&arg)
        } else {
            quote_unix_shell_arg(&arg)
        });
    }
    Ok(rendered.join(" "))
}

pub(super) fn quote_unix_shell_arg(arg: &str) -> String {
    format!("'{}'", arg.replace('\'', "'\"'\"'"))
}

pub(super) fn quote_windows_command_arg(arg: &str) -> String {
    format!("\"{}\"", arg.replace('\\', "/").replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agents::{Codex, Pi};
    use crate::args::RunSource;

    #[test]
    fn every_run_source_has_a_registered_managed_run() {
        for source in [
            RunSource::Codex,
            RunSource::Muse,
            RunSource::Cursor,
            RunSource::Claude,
            RunSource::OpenCode,
            RunSource::Pi,
            RunSource::Devin,
        ] {
            let agent = registrar().run.get(source.identity().id).unwrap();
            assert_eq!(agent.identity().id, source.identity().id);
        }
    }

    #[test]
    fn managed_run_plugins_append_or_replace_inherited_plugins() {
        let temp = tempfile::tempdir().unwrap();
        let plugin = temp.path().join("run.mjs");
        std::fs::write(&plugin, "export default span => span").unwrap();
        let mut route = SessionRoute {
            span_plugins: vec![PathBuf::from("persisted.mjs")],
            ..SessionRoute::default()
        };

        apply_run_span_plugins(&mut route, std::slice::from_ref(&plugin), true).unwrap();
        assert_eq!(
            route.span_plugins,
            [
                PathBuf::from("persisted.mjs"),
                plugin.canonicalize().unwrap()
            ]
        );

        apply_run_span_plugins(&mut route, std::slice::from_ref(&plugin), false).unwrap();
        assert_eq!(route.span_plugins, [plugin.canonicalize().unwrap()]);
        apply_run_span_plugins(&mut route, &[], false).unwrap();
        assert!(route.span_plugins.is_empty());
    }

    fn test_run_hook_command() -> RunHookCommand {
        RunHookCommand {
            program: OsString::from("/opt/Braintrust CLI/bt"),
            args: vec![OsString::from("agents"), OsString::from("hook")],
        }
    }

    #[tokio::test]
    async fn managed_run_rejects_a_missing_destination_before_launch() {
        let error = run_traced(
            RunArgs {
                no_inherit_plugins: false,
                inherit: false,
                source: RunSource::Codex,
                parent: None,
                additional_metadata: None,
                tags: Default::default(),
                plugin: Vec::new(),
                agent_args: Vec::new(),
            },
            test_run_hook_command(),
            SessionRoute::default(),
        )
        .await
        .unwrap_err();

        assert!(error.to_string().contains("requires a trace destination"));
    }

    #[tokio::test]
    async fn codex_managed_run_rejects_global_hook_trust_bypass_before_launch() {
        let error = run_traced(
            RunArgs {
                no_inherit_plugins: false,
                inherit: false,
                source: RunSource::Codex,
                parent: None,
                additional_metadata: None,
                tags: Default::default(),
                plugin: Vec::new(),
                agent_args: vec![OsString::from("--dangerously-bypass-hook-trust")],
            },
            test_run_hook_command(),
            SessionRoute {
                destination: Some(wire::TraceDestination::ProjectLogs {
                    project_id: Some("project-id".into()),
                    project_name: None,
                }),
                ..SessionRoute::default()
            },
        )
        .await
        .unwrap_err();

        assert!(error
            .to_string()
            .contains("cannot be combined with --dangerously-bypass-hook-trust"));
    }

    #[test]
    fn codex_managed_run_injects_live_hooks() {
        let args = Codex.inject(&test_run_hook_command(), "run").unwrap().args;
        assert_eq!(args[0], "--enable");
        assert_eq!(args[1], "hooks");
        assert!(!args
            .iter()
            .any(|arg| arg == "--dangerously-bypass-hook-trust"));
        let hook_overrides: Vec<_> = args
            .iter()
            .filter_map(|arg| arg.to_str())
            .filter(|arg| arg.starts_with("hooks."))
            .collect();
        let manifest: serde_json::Value =
            serde_json::from_str(super::codex::PACKAGED_HOOKS).unwrap();
        let expected_events = manifest["hooks"].as_object().unwrap();
        assert_eq!(hook_overrides.len(), expected_events.len());
        assert!(hook_overrides
            .iter()
            .any(|arg| arg.starts_with("hooks.Interrupt=")));
        assert!(hook_overrides
            .iter()
            .any(|arg| arg.starts_with("hooks.SessionEnd=")));
        let config = args
            .iter()
            .find_map(|arg| {
                let arg = arg.to_str()?;
                arg.starts_with("hooks.SessionStart=").then_some(arg)
            })
            .unwrap();
        assert!(config.contains("--managed-run-hook"));
        assert!(config.contains("agents"));
        assert!(config.contains("hook"));
        assert!(config.contains("--source"));
        assert!(config.contains("codex"));
        assert!(!config.contains("transcript"));
    }

    #[test]
    fn pi_managed_run_loads_the_npm_extension() {
        assert_eq!(
            Pi.inject(&test_run_hook_command(), "run").unwrap().args,
            vec![
                OsString::from("-e"),
                OsString::from(crate::setup::pi::plugin_spec()),
            ]
        );
    }
}
