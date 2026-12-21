//! Complete execution of the mounted `bt trace` namespace.
//!
//! The embedding CLI supplies only host services for Braintrust credentials
//! and destination selection. Command dispatch, daemon lifecycle, hook
//! behavior, setup, managed runs, imports, and output contracts stay here with
//! the coding-agent integrations.

use crate::route::resolve_span_plugin_paths;
use crate::trace_command::{DoctorAgent, DoctorArgs, SettingsScope, SetupAgent, TraceCommand};
#[cfg(test)]
use crate::wire::AuthSource;
use crate::wire::{AuthSelection, SessionConfig, SessionRoute, TraceDestination};
use crate::{
    braintrust_serve_options, paths, run_disable, run_enable, run_import, run_serve, run_status,
    run_traced_with_host, AuthDiagnostic, AuthLease, AuthProvider, AuthResolveReason,
    BraintrustSinkConfig, DaemonDiagnostic, DaemonStatus, DoctorCommandOutput, HostInfo,
    ImportTarget, OutputFormat, Registry, RunHookCommand, ServeOptions, TraceArgs,
    TraceCommandOutput,
};
use async_trait::async_trait;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// What a command still needs the host to resolve before tracing can start.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RouteRequirements {
    /// The command cannot proceed without a trace destination. Hosts should
    /// resolve one from flags, stored defaults, or an interactive selection.
    pub destination_required: bool,
    /// The command may prompt to complete missing auth selections: asking the
    /// user to log in when no profile exists, or listing available
    /// organizations when the profile has no default. Hooks leave this false
    /// so an agent's turn never blocks on interactive input.
    pub interactive_auth: bool,
    /// The route will be persisted and replayed by future agent processes, so
    /// it must use durable saved-profile credentials rather than depending on
    /// the current process environment.
    pub persistent_auth: bool,
}

/// The selections the embedding CLI owns. The CLI selects a Braintrust profile,
/// organization, and default project; trace-specific destinations and settings
/// are assembled by this crate.
#[derive(Debug, Clone, Default)]
pub struct HostRouteSelection {
    pub auth: AuthSelection,
    pub project_name: Option<String>,
}

impl HostRouteSelection {
    fn into_session_route(self) -> SessionRoute {
        SessionRoute {
            auth: self.auth,
            destination: self
                .project_name
                .map(|project_name| TraceDestination::ProjectLogs {
                    project_id: None,
                    project_name: Some(project_name),
                }),
            ..SessionRoute::default()
        }
    }
}

/// Host-owned services used by the integration runtime.
///
/// Implementations resolve Braintrust profiles and destination choices but do
/// not dispatch or interpret coding-agent commands.
// `async_trait` marks its boxed futures as `must_use`; Clippy 1.99 flags that
// generated annotation as redundant on async trait methods.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait TraceHostServices: Send + Sync {
    /// Resolve only the host-owned auth and default project selections.
    /// Setup and managed run require a project and may prompt for auth;
    /// hooks use the current selection without prompting. The trace runtime
    /// owns every other route setting.
    async fn resolve_route(
        &self,
        requirements: RouteRequirements,
    ) -> anyhow::Result<HostRouteSelection>;

    /// Resolve a Braintrust credential lease without exposing credentials to
    /// plugins, settings files, journals, or command arguments.
    async fn resolve_auth(
        &self,
        selection: &AuthSelection,
        reason: AuthResolveReason,
    ) -> anyhow::Result<AuthLease>;

    /// Describe the selected auth without exposing credentials. Hosts may
    /// override this to report exact profile kind and provenance without
    /// refreshing a credential.
    async fn diagnose_auth(&self, selection: &AuthSelection) -> AuthDiagnostic {
        match self
            .resolve_auth(selection, AuthResolveReason::Initial)
            .await
        {
            Ok(lease) => {
                AuthDiagnostic::ready(lease.selection, lease.auth.org_name, lease.expires_at_ms)
            }
            Err(error) => AuthDiagnostic {
                profile: selection.profile.clone(),
                org_name: selection.org_name.clone(),
                ..AuthDiagnostic::unconfirmed(
                    "error",
                    AuthDiagnostic::source_label(selection),
                    Some(error.to_string()),
                )
            },
        }
    }
}

/// Everything the plugin runtime needs from its embedding CLI.
pub struct TraceHostContext {
    pub version: String,
    pub output_format: OutputFormat,
    pub verbose: bool,
    /// Program and arguments that enter the mounted trace namespace. For `bt`
    /// this is the current executable followed by `trace`.
    pub command: RunHookCommand,
    pub services: Arc<dyn TraceHostServices>,
}

struct HostAuthProvider {
    services: Arc<dyn TraceHostServices>,
}

#[async_trait]
impl AuthProvider for HostAuthProvider {
    async fn resolve(
        &self,
        selection: &AuthSelection,
        reason: AuthResolveReason,
    ) -> anyhow::Result<AuthLease> {
        self.services.resolve_auth(selection, reason).await
    }
}

fn serve_options(host: &TraceHostContext) -> ServeOptions {
    let cfg = BraintrustSinkConfig {
        api_url: None,
        app_url: None,
    };
    let mut options =
        braintrust_serve_options(&host.version, cfg, Arc::new(Registry::default_agents()));
    options.auth_provider = Some(Arc::new(HostAuthProvider {
        services: host.services.clone(),
    }));
    options
}

fn child_command(command: &RunHookCommand, child: &str) -> RunHookCommand {
    let mut args = command.args.clone();
    args.push(OsString::from(child));
    RunHookCommand {
        program: command.program.clone(),
        args,
    }
}

fn host_info(host: &TraceHostContext) -> HostInfo {
    let command = child_command(&host.command, "daemon");
    let mut serve_argv = Vec::with_capacity(command.args.len() + 1);
    serve_argv.push(command.program);
    serve_argv.extend(command.args);
    HostInfo {
        serve_argv,
        version: host.version.clone(),
    }
}

fn init_daemon_logging(data_dir: Option<&std::path::Path>, verbose: bool) {
    let data_dir = paths::data_dir(data_dir);
    if !crate::daemon_log::init(&data_dir, verbose) {
        // A host installed a process-wide subscriber first; it can only be
        // set once, so the daemon's events stay with the host's.
        tracing::warn!("a logging subscriber is already installed; daemon logs go to it");
    }
}

async fn session_config(
    host: &TraceHostContext,
    route: &SessionRoute,
) -> anyhow::Result<SessionConfig> {
    let lease = host
        .services
        .resolve_auth(&route.auth, AuthResolveReason::Initial)
        .await?;
    require_resolved_org(route, &lease)?;
    Ok(SessionConfig {
        auth: lease.auth,
        destination: route.destination.clone(),
        flush_mode: route.flush_mode,
        additional_metadata: route.additional_metadata.clone(),
        tags: route.tags.clone(),
        span_plugins: route.span_plugins.clone(),
    })
}

fn require_resolved_org(route: &SessionRoute, lease: &AuthLease) -> anyhow::Result<String> {
    let org_name = lease
        .auth
        .org_name
        .as_deref()
        .filter(|org| !org.trim().is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "organization choice required for tracing; pass --org <NAME> or select an organization during setup"
            )
        })?;
    if let Some(expected) = route
        .auth
        .org_name
        .as_deref()
        .filter(|org| !org.trim().is_empty())
    {
        if expected != org_name {
            anyhow::bail!(
                "selected profile resolved organization {org_name:?}, expected {expected:?}"
            );
        }
    }
    Ok(org_name.to_string())
}

async fn resolve_host_route(
    host: &TraceHostContext,
    requirements: RouteRequirements,
) -> anyhow::Result<SessionRoute> {
    Ok(host
        .services
        .resolve_route(requirements)
        .await?
        .into_session_route())
}

async fn resolve_command_route(
    host: &TraceHostContext,
    requirements: RouteRequirements,
) -> anyhow::Result<SessionRoute> {
    let mut route = resolve_host_route(host, requirements).await?;
    let lease = host
        .services
        .resolve_auth(&route.auth, AuthResolveReason::Initial)
        .await?;
    let org_name = require_resolved_org(&route, &lease)?;
    route.auth = lease.selection;
    route.auth.org_name = Some(org_name);
    Ok(route)
}

fn print_output(output: TraceCommandOutput, format: OutputFormat) -> anyhow::Result<()> {
    println!("{}", output.render(format)?);
    Ok(())
}

fn plugin_activation_warning(agent: DoctorAgent, enabled: bool) -> Option<&'static str> {
    if !enabled {
        return None;
    }
    crate::agents::registrar()
        .setup
        .get(agent.identity().id)
        .and_then(|setup| setup.activation_warning())
}

/// Bounds `doctor`'s status query to the running daemon.
const DAEMON_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
/// Resolving auth may refresh OAuth and look up the organization's data plane.
const DAEMON_AUTH_TIMEOUT: Duration = Duration::from_secs(30);

fn is_same_agent(doctor_source: &str, source: &str) -> bool {
    crate::translate::canonical_source_name(doctor_source)
        == crate::translate::canonical_source_name(source)
}

/// Ask the running daemon, not this process, whether it can authenticate the
/// route and what it last failed on. Hooks may start the daemon under a
/// different credential store or environment than the doctor's shell.
async fn diagnose_daemon(
    socket: &Path,
    source: &str,
    selection: Option<&AuthSelection>,
) -> DaemonDiagnostic {
    let unreachable = |error: String| DaemonDiagnostic {
        status: DaemonStatus::Unreachable,
        error: Some(error),
        ..DaemonDiagnostic::default()
    };
    let stream = match crate::client::connect(socket).await {
        Ok(stream) => stream,
        Err(error) if crate::client::daemon_absent(&error) => return DaemonDiagnostic::default(),
        Err(error) => return unreachable(format!("{}: {error}", socket.display())),
    };
    let status = tokio::time::timeout(
        DAEMON_PROBE_TIMEOUT,
        crate::client::status_over(stream, None),
    );
    let auth = async {
        match selection {
            Some(selection) => Some(diagnose_daemon_auth(socket, selection).await),
            None => None,
        }
    };
    let (status, auth) = tokio::join!(status, auth);
    let mut diagnostic = match status {
        Ok(Err(error)) => return unreachable(error.to_string()),
        Ok(Ok(status)) => {
            let mut session_errors = Vec::new();
            let recovering_sessions = status
                .sessions
                .iter()
                .filter(|session| {
                    is_same_agent(source, &session.source) && session.recovery.is_some()
                })
                .cloned()
                .collect();
            let errors = status
                .sessions
                .into_iter()
                .filter(|session| is_same_agent(source, &session.source))
                .filter_map(|session| {
                    session.last_error.map(|error| match session.recovery {
                        Some(recovery) => format!("{error}; retry eligible: {}", recovery.eligible),
                        None => error,
                    })
                });
            for error in errors {
                if !session_errors.contains(&error) {
                    session_errors.push(error);
                }
            }
            DaemonDiagnostic {
                version: Some(status.daemon_version),
                session_errors,
                recovering_sessions,
                ..DaemonDiagnostic::default()
            }
        }
        Err(_) => DaemonDiagnostic {
            error: Some("status did not answer in time".into()),
            ..DaemonDiagnostic::default()
        },
    };
    diagnostic.status = DaemonStatus::Running;
    diagnostic.auth = auth;
    diagnostic
}

async fn diagnose_daemon_auth(socket: &Path, selection: &AuthSelection) -> AuthDiagnostic {
    let request = async {
        let mut conn = crate::client::Conn::new(crate::client::connect(socket).await?);
        conn.initialize("doctor").await?;
        conn.call::<crate::wire::AuthDiagnoseResult>(
            crate::wire::method::AUTH_DIAGNOSE,
            crate::wire::AuthDiagnoseParams {
                auth: selection.clone(),
            },
        )
        .await
    };
    let result = tokio::time::timeout(DAEMON_AUTH_TIMEOUT, request)
        .await
        .unwrap_or_else(|_| {
            Err(anyhow::anyhow!(
                "daemon did not finish resolving auth in time"
            ))
        });
    // The route already shows what was requested; report only what the
    // daemon actually resolved.
    let source = AuthDiagnostic::source_label(selection);
    match result {
        Err(error)
            if error
                .downcast_ref::<crate::client::RpcCallError>()
                .is_some_and(|error| error.code == crate::wire::error_code::METHOD_NOT_FOUND) =>
        {
            AuthDiagnostic::unconfirmed("unsupported", source, None)
        }
        Err(error) => AuthDiagnostic::unconfirmed("unknown", source, Some(error.to_string())),
        Ok(result) if result.error.is_some() => {
            AuthDiagnostic::unconfirmed("error", source, result.error)
        }
        Ok(result) => AuthDiagnostic::ready(
            result.selection.unwrap_or_else(|| selection.clone()),
            result.org_name,
            result.expires_at_ms,
        ),
    }
}

/// Explain where the daemon's view of delivery differs from this process's.
/// `resolves_locally` records whether this process resolves the same route
/// through the same host path the daemon uses, which separates divergent
/// credential views from failures both processes share.
fn daemon_warnings(
    agent: DoctorAgent,
    auth: &AuthDiagnostic,
    daemon: &DaemonDiagnostic,
    resolves_locally: bool,
) -> Vec<String> {
    let (source, display_name) = (agent.identity().id, agent.identity().display_name);
    if daemon.status == DaemonStatus::Unreachable {
        return vec![format!(
            "could not reach the tracing daemon: {}",
            daemon.error.as_deref().unwrap_or("unknown error")
        )];
    }
    let mut warnings = Vec::new();
    match &daemon.auth {
        Some(daemon_auth) if daemon_auth.is_error() => {
            warnings.push(format!(
                "the running tracing daemon cannot authenticate, so it rejects {display_name} events: {}",
                daemon_auth.error.as_deref().unwrap_or("unknown error")
            ));
            if resolves_locally {
                warnings.push(
                    "this shell can authenticate but the running daemon cannot, so they see different Braintrust credentials (for example, a packaged Windows desktop app gives the daemon a virtualized credential store); run `bt login` from the coding agent's own terminal, or `bt trace stop` to restart a daemon started with a stale environment".into(),
                );
            }
        }
        Some(daemon_auth) if daemon_auth.is_ready() && auth.is_ready() => {
            for (label, shell, daemon) in [
                ("profile", &auth.profile, &daemon_auth.profile),
                ("organization", &auth.org_name, &daemon_auth.org_name),
            ] {
                if let (Some(shell), Some(daemon)) = (shell, daemon) {
                    if shell != daemon {
                        warnings.push(format!(
                            "this shell resolved {label} {shell:?} but the running daemon resolved {daemon:?}; events are delivered with the daemon's credentials"
                        ));
                    }
                }
            }
        }
        Some(daemon_auth) if daemon_auth.status == "unsupported" => {
            warnings.push(format!(
                "the tracing daemon is still running an older bt{} that can't report whether its login works; it restarts on this bt version the next time {display_name} sends a trace event, so use {display_name} once, then rerun `bt trace doctor {source}`",
                daemon.version_suffix()
            ));
        }
        Some(daemon_auth) if daemon_auth.status == "unknown" => {
            warnings.push(format!(
                "could not confirm the running daemon's authentication: {}",
                daemon_auth.error.as_deref().unwrap_or("unknown error")
            ));
        }
        _ => {}
    }
    if !daemon.auth_failed() {
        for error in &daemon.session_errors {
            warnings.push(format!(
                "the running tracing daemon reported a {display_name} session error: {error}"
            ));
        }
    }
    warnings
}

async fn doctor_output(host: &TraceHostContext, agent: DoctorAgent) -> DoctorCommandOutput {
    let source = agent.identity().id;
    let resolved = std::env::current_dir().and_then(|cwd| {
        crate::settings::AgentSettings::load_for_directory(source, &cwd)
            .map_err(std::io::Error::other)
    });
    let (settings, project_path, error) = match resolved {
        Ok((settings, path)) => (settings, path, None),
        Err(error) => (
            crate::settings::AgentSettings::default(),
            None,
            Some(error.to_string()),
        ),
    };
    let socket = paths::socket_path(None);
    let mut output = doctor_output_at(
        host,
        agent,
        &socket,
        paths::agent_settings_path(source, None),
        settings,
    )
    .await;
    if let Some(path) = project_path {
        fn collect_fields(prefix: &str, value: &serde_json::Value, fields: &mut Vec<String>) {
            if let Some(object) = value.as_object().filter(|object| !object.is_empty()) {
                for (key, child) in object {
                    let name = if prefix.is_empty() {
                        key.clone()
                    } else {
                        format!("{prefix}.{key}")
                    };
                    collect_fields(&name, child, fields);
                }
            } else {
                fields.push(prefix.to_owned());
            }
        }
        if let Ok(raw) = std::fs::read_to_string(&path) {
            if let Ok(value) = serde_json::from_str(&raw) {
                collect_fields("", &value, &mut output.project_settings_fields);
            }
        }
        output.project_settings_path = Some(path);
        if output.route_source == "settings_file" {
            output.route_source = if output.settings_present {
                "user_and_project_settings"
            } else {
                "project_settings"
            }
            .into();
        }
    }
    if let Some(error) = error {
        output
            .warnings
            .push(format!("effective settings could not be read: {error}"));
    }
    output
}

fn configured_doctor_agents(settings_path: impl Fn(&str) -> PathBuf) -> Vec<DoctorAgent> {
    use clap::ValueEnum;
    DoctorAgent::value_variants()
        .iter()
        .copied()
        .filter(|agent| settings_path(agent.identity().id).exists())
        .collect()
}

#[cfg(test)]
#[test]
fn doctor_discovers_saved_settings_even_when_disabled_or_invalid() {
    let temp = tempfile::tempdir().unwrap();
    let path = |source: &str| temp.path().join(format!("{source}.json"));
    assert!(configured_doctor_agents(path).is_empty());
    std::fs::write(path("codex"), r#"{"trace_to_braintrust":false}"#).unwrap();
    std::fs::write(path("claude"), "invalid json").unwrap();
    assert_eq!(
        configured_doctor_agents(path),
        vec![DoctorAgent::Codex, DoctorAgent::Claude]
    );
}

async fn doctor_output_at(
    host: &TraceHostContext,
    agent: DoctorAgent,
    socket: &Path,
    settings_path: PathBuf,
    settings: crate::settings::AgentSettings,
) -> DoctorCommandOutput {
    let source = agent.identity().id;
    let settings_present = settings_path.exists();
    let enabled = settings.tracing_enabled();
    let mut warnings = Vec::new();
    let system_settings_path = crate::system_trace_config::path();
    let global_span_plugins = match system_settings_path
        .as_ref()
        .map_err(|error| anyhow::anyhow!("{error:#}"))
        .and_then(|path| crate::system_trace_config::SystemTraceConfig::load(path))
    {
        Ok(config) => Some(config.span_plugins),
        Err(error) => {
            warnings.push(format!(
                "system tracing settings could not be read: {error:#}"
            ));
            None
        }
    };

    if !settings_present {
        warnings.push(format!(
            "settings file is missing; run `bt trace install {source}`"
        ));
    } else if !enabled {
        warnings.push(format!(
            "tracing is disabled; run `bt trace enable {source}`"
        ));
    }
    if enabled {
        match tokio::task::spawn_blocking(move || crate::setup::capture_diagnostic(source)).await {
            Ok(Some(warning)) => warnings.push(warning),
            Ok(None) => {}
            Err(error) => warnings.push(format!("{source} capture inspection failed: {error}")),
        }
    }
    if enabled
        && matches!(
            agent,
            DoctorAgent::Claude
                | DoctorAgent::OpenCode
                | DoctorAgent::Pi
                | DoctorAgent::Antigravity
                | DoctorAgent::Grok
        )
    {
        warnings.push(
            "Braintrust tracing plugin activation in a running agent session cannot be verified"
                .into(),
        );
    }
    if enabled && agent == DoctorAgent::Codex {
        if let Err(error) = crate::codex_hooks::diagnose().await {
            warnings.push(format!("{error:#}"));
        }
    }
    if let Some(warning) = plugin_activation_warning(agent, enabled) {
        warnings.push(warning.into());
    }
    match tokio::task::spawn_blocking(move || crate::setup::update_warning(source)).await {
        Ok(Some(warning)) => warnings.push(warning),
        Ok(None) => {}
        Err(error) => warnings.push(format!("{source} version inspection failed: {error}")),
    }
    if agent == DoctorAgent::Muse {
        warnings.extend(crate::setup::muse::muse_doctor_warnings(
            &paths::muse_config_dir(),
        ));
    }

    let (route, route_source) = match settings.route {
        Some(route) => (Some(route), "settings_file".to_string()),
        None => match resolve_host_route(host, RouteRequirements::default()).await {
            Ok(route) => (Some(route), "command_context".to_string()),
            Err(error) => {
                warnings.push(format!("route could not be resolved: {error}"));
                (None, "unresolved".to_string())
            }
        },
    };

    if route
        .as_ref()
        .is_some_and(|route| route.destination.is_none())
    {
        warnings.push("trace destination is not configured".into());
    }
    if route
        .as_ref()
        .and_then(|route| route.auth.profile.as_deref())
        == Some("environment")
    {
        warnings.push(
            "profile `environment` is not a saved login; rerun setup with --profile <NAME>".into(),
        );
    }

    // The local and daemon checks are independent and may each reach the
    // network, so run them together.
    let local_auth = async {
        match &route {
            Some(route) => host.services.diagnose_auth(&route.auth).await,
            None => AuthDiagnostic::unconfirmed(
                "unresolved",
                "unresolved",
                Some("route is unresolved".into()),
            ),
        }
    };
    let (auth, daemon) = tokio::join!(
        local_auth,
        diagnose_daemon(socket, source, route.as_ref().map(|route| &route.auth))
    );
    if let Some(error) = &auth.error {
        warnings.push(format!("authentication is unusable: {error}"));
    }
    // Resolving the route here exactly as the daemon does, org included, is
    // what separates divergent credential views from failures both processes
    // share. Skip it when the local check already failed.
    let resolves_locally = match &route {
        Some(route) if daemon.auth_failed() && auth.is_ready() => {
            let local = HostAuthProvider {
                services: host.services.clone(),
            };
            crate::server::resolve_route_auth(
                &local,
                &route.auth,
                AuthResolveReason::Initial,
                route.auth.org_name.as_deref(),
            )
            .await
            .is_ok()
        }
        _ => false,
    };
    warnings.extend(daemon_warnings(agent, &auth, &daemon, resolves_locally));

    let plugin_diagnostics = match crate::plugin_diagnostics::read(&paths::data_dir(None)) {
        Ok(diagnostics) => {
            let mut diagnostics: Vec<_> = diagnostics
                .into_iter()
                .filter(|diagnostic| is_same_agent(source, &diagnostic.source))
                .collect();
            diagnostics.sort_by_key(|diagnostic| std::cmp::Reverse(diagnostic.last_seen_ms));
            diagnostics
        }
        Err(error) => {
            warnings.push(format!("plugin diagnostics could not be read: {error}"));
            Vec::new()
        }
    };

    DoctorCommandOutput {
        source: source.into(),
        display_name: agent.identity().display_name.into(),
        settings_path,
        system_settings_path: system_settings_path.unwrap_or_default(),
        global_span_plugins,
        settings_present,
        project_settings_path: None,
        project_settings_fields: Vec::new(),
        enabled,
        route_source,
        route,
        auth,
        daemon,
        warnings,
        plugin_diagnostics,
    }
}

async fn run_install_command(
    mut args: crate::SetupArgs,
    host: &TraceHostContext,
    configuration: Option<&'static str>,
    explicit: &HostRouteSelection,
) -> anyhow::Result<()> {
    if args.scope == SettingsScope::Project {
        return print_output(
            crate::setup::run_project_setup(args, explicit.clone(), configuration.is_some())?,
            host.output_format,
        );
    }
    if args.additional_metadata.is_none() {
        args.additional_metadata = crate::env::var("BRAINTRUST_ADDITIONAL_METADATA");
    }
    if args.tags.is_empty() {
        args.tags = crate::env::var("BRAINTRUST_TAGS")
            .unwrap_or_default()
            .split(',')
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
    }
    let mut route = resolve_command_route(
        host,
        RouteRequirements {
            destination_required: true,
            interactive_auth: true,
            persistent_auth: true,
        },
    )
    .await?;
    route.apply_additional_metadata(args.additional_metadata.as_deref())?;
    route.apply_tags(&args.tags)?;
    if !args.plugin.is_empty() {
        route.span_plugins = resolve_span_plugin_paths(&args.plugin)?;
    }
    let codex = matches!(args.agent, SetupAgent::Codex);
    let mut output = crate::run_setup(args, route)?;
    if let Some(configuration) = configuration {
        if let TraceCommandOutput::Install(mut setup) = output {
            setup.configuration = Some(configuration);
            output = TraceCommandOutput::Enable(setup);
        }
    }
    if codex {
        crate::codex_hooks::activate().await?;
    }
    print_output(output, host.output_format)
}

fn enable_needs_setup(configured: bool, args: &crate::EnableArgs, explicit_route: bool) -> bool {
    !configured
        || explicit_route
        || args.additional_metadata.is_some()
        || !args.tags.is_empty()
        || !args.plugin.is_empty()
        || args.no_inherit_plugins
        || args.inherit_plugins
}

/// Execute the complete mounted trace command.
pub async fn run_trace(args: TraceArgs, host: TraceHostContext) -> anyhow::Result<()> {
    run_trace_with_matches(args, host, None).await
}

/// Run mounted commands with the host's parsed arguments and their value sources.
pub async fn run_trace_with_matches(
    args: TraceArgs,
    host: TraceHostContext,
    matches: Option<&clap::ArgMatches>,
) -> anyhow::Result<()> {
    fn explicit(matches: &clap::ArgMatches, id: &str) -> Option<String> {
        if matches.try_contains_id(id).is_ok()
            && matches.value_source(id) == Some(clap::parser::ValueSource::CommandLine)
        {
            return matches.try_get_one::<String>(id).ok().flatten().cloned();
        }
        matches
            .subcommand()
            .and_then(|(_, child)| explicit(child, id))
    }
    let selection = HostRouteSelection {
        auth: AuthSelection {
            profile: matches.and_then(|m| explicit(m, "profile")),
            org_name: matches.and_then(|m| explicit(m, "org_name")),
            ..AuthSelection::default()
        },
        project_name: matches.and_then(|m| explicit(m, "project")),
    };
    let has_explicit = selection.auth.profile.is_some()
        || selection.auth.org_name.is_some()
        || selection.project_name.is_some();
    match args.command {
        TraceCommand::Install(args) => run_install_command(args, &host, None, &selection).await,
        TraceCommand::Enable(args) => {
            if args.scope == SettingsScope::Project {
                if args.additional_metadata.is_some()
                    || !args.tags.is_empty()
                    || !args.plugin.is_empty()
                    || args.no_inherit_plugins
                    || args.inherit_plugins
                    || has_explicit
                {
                    let setup = crate::SetupArgs {
                        no_inherit_plugins: args.no_inherit_plugins,
                        inherit_plugins: args.inherit_plugins,
                        disable: false,
                        scope: args.scope,
                        agent: args.agent,
                        additional_metadata: args.additional_metadata,
                        tags: args.tags,
                        plugin: args.plugin,
                    };
                    return run_install_command(setup, &host, Some("updated"), &selection).await;
                }
                return print_output(
                    crate::setup::run_scoped_toggle(args.agent, args.scope, true)?,
                    host.output_format,
                );
            }
            let configured = crate::setup::has_saved_setup(args.agent)?;
            if !enable_needs_setup(configured, &args, has_explicit) {
                print_output(run_enable(args.agent)?, host.output_format)
            } else {
                let setup = crate::SetupArgs {
                    no_inherit_plugins: args.no_inherit_plugins,
                    inherit_plugins: args.inherit_plugins,
                    disable: false,
                    scope: args.scope,
                    agent: args.agent,
                    additional_metadata: args
                        .additional_metadata
                        .or_else(|| crate::env::var("BRAINTRUST_ADDITIONAL_METADATA")),
                    tags: if args.tags.is_empty() {
                        crate::env::var("BRAINTRUST_TAGS")
                            .unwrap_or_default()
                            .split(',')
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned)
                            .collect()
                    } else {
                        args.tags
                    },
                    plugin: args.plugin,
                };
                run_install_command(
                    setup,
                    &host,
                    Some(if configured { "updated" } else { "created" }),
                    &selection,
                )
                .await
            }
        }
        TraceCommand::Disable(disable_args) => {
            if disable_args.scope == SettingsScope::Project {
                print_output(
                    crate::setup::run_scoped_toggle(disable_args.agent, disable_args.scope, false)?,
                    host.output_format,
                )
            } else {
                print_output(run_disable(disable_args.agent)?, host.output_format)
            }
        }
        TraceCommand::Uninstall(args) => {
            if args.scope == SettingsScope::Project {
                print_output(
                    crate::setup::run_project_uninstall(args.agent)?,
                    host.output_format,
                )
            } else {
                print_output(crate::run_uninstall(args.agent)?, host.output_format)
            }
        }
        TraceCommand::Update(update_args) => {
            let codex = matches!(update_args.agent, SetupAgent::Codex);
            let output = crate::run_update(update_args.agent)?;
            if codex {
                crate::codex_hooks::activate().await?;
            }
            print_output(output, host.output_format)
        }
        TraceCommand::Daemon(serve_args) => {
            init_daemon_logging(serve_args.data_dir.as_deref(), host.verbose);
            run_serve(serve_args, serve_options(&host)).await
        }
        TraceCommand::Hook(hook_args) => {
            crate::delegate_hook_executable()?;
            // Cursor permission hooks must emit a response on this production
            // entry point too. Keep it outside capture and route resolution so
            // tracing failures cannot leave Cursor waiting on an empty reply.
            let response = (hook_args.source == "cursor")
                .then(|| crate::hook::cursor_hook_response_for_event(hook_args.event.as_deref()));
            let result = async {
                if crate::hook::suppress_hook(&hook_args) {
                    return Ok(());
                }
                if hook_args.managed_context.is_some() {
                    return crate::hook::run_hook_with_route(
                        hook_args,
                        SessionRoute::default(),
                        host_info(&host),
                    )
                    .await;
                }
                let payload = crate::hook::read_project_hook_payload(&hook_args)?;
                let settings = crate::settings::AgentSettings::load_for_hook_payload(
                    &hook_args.source,
                    payload.as_ref(),
                )?;
                run_hook_command_with_payload(hook_args, &host, settings, payload).await
            }
            .await;
            if let Some(response) = response {
                println!("{response}");
            }
            result
        }
        TraceCommand::Status(status_args) => print_output(
            TraceCommandOutput::status(run_status(status_args).await?),
            host.output_format,
        ),
        TraceCommand::Doctor(DoctorArgs { agent: Some(agent) }) => print_output(
            TraceCommandOutput::doctor(doctor_output(&host, agent).await),
            host.output_format,
        ),
        TraceCommand::Doctor(DoctorArgs { agent: None }) => {
            if crate::env::var_os(paths::SETTINGS_ENV).is_some() {
                anyhow::bail!(
                    "specify an agent for `bt trace doctor` when BRAINTRUST_DAEMON_CONFIG is set"
                );
            }
            let agents =
                configured_doctor_agents(|source| paths::agent_settings_path(source, None));
            let reports = futures::future::join_all(
                agents.into_iter().map(|agent| doctor_output(&host, agent)),
            )
            .await;
            print_output(TraceCommandOutput::doctor_all(reports), host.output_format)
        }
        TraceCommand::Stop(stop_args) => {
            let socket = paths::socket_path(stop_args.socket.as_deref());
            let stopped = crate::client::stop_daemon(&socket).await?;
            print_output(
                TraceCommandOutput::stop(stopped, stopped),
                host.output_format,
            )
        }
        TraceCommand::Import(crate::TraceImportArgs::Atif(args)) => {
            let import = crate::atif_import::AtifImport::read(args)?;
            let target = if import.dry_run() {
                None
            } else {
                let selection = host
                    .services
                    .resolve_route(RouteRequirements {
                        destination_required: true,
                        interactive_auth: true,
                        persistent_auth: false,
                    })
                    .await?;
                let route = selection.clone().into_session_route();
                let name = selection
                    .project_name
                    .ok_or_else(|| anyhow::anyhow!("select a project for the ATIF import"))?;
                Some((session_config(&host, &route).await?, name))
            };
            println!("{}", import.run(target, host.output_format).await?);
            Ok(())
        }
        TraceCommand::Import(crate::TraceImportArgs::Session(import_args)) => {
            let mut route = resolve_host_route(
                &host,
                RouteRequirements {
                    destination_required: !import_args.has_destination_override(),
                    interactive_auth: true,
                    persistent_auth: false,
                },
            )
            .await?;
            route.apply_additional_metadata(import_args.additional_metadata.as_deref())?;
            route.apply_tags(&import_args.tags)?;
            // Resolve credentials up front, interactively if needed, so the
            // daemon can authenticate this route when it delivers.
            session_config(&host, &route).await?;
            let target = ImportTarget {
                socket: paths::socket_path(import_args.socket.as_deref()),
                host: host_info(&host),
                route,
                no_spawn: import_args.no_spawn,
            };
            let summaries = run_import(import_args, target).await?;
            print_output(TraceCommandOutput::import(summaries), host.output_format)
        }
        TraceCommand::Eval(eval_args) => {
            eval_args.validate()?;
            if !eval_args.syncs() {
                let status = crate::plugin_eval::run_unsynced(eval_args).await?;
                return if status.success() {
                    Ok(())
                } else {
                    anyhow::bail!("plugin eval exited with {status}")
                };
            }
            let existing = eval_args.read_from()?;
            // Check the project and credentials before the suite runs, so a
            // login prompt never waits until after a long eval. Credentials
            // are resolved again when syncing starts.
            let mut route = resolve_host_route(
                &host,
                RouteRequirements {
                    destination_required: true,
                    interactive_auth: true,
                    persistent_auth: false,
                },
            )
            .await?;
            route.apply_additional_metadata(eval_args.additional_metadata.as_deref())?;
            route.apply_tags(&eval_args.tags)?;
            session_config(&host, &route).await?;
            let target = crate::plugin_eval::EvalTarget {
                services: host.services.clone(),
                import: ImportTarget {
                    socket: paths::socket_path(eval_args.socket.as_deref()),
                    host: host_info(&host),
                    route,
                    no_spawn: eval_args.no_spawn,
                },
            };
            let outcome = crate::plugin_eval::run_eval(eval_args, existing, target).await?;
            if let Some(summary) = outcome.summary {
                print_output(TraceCommandOutput::eval(summary), host.output_format)?;
            }
            match outcome.status {
                Some(status) if !status.success() => {
                    anyhow::bail!("plugin eval exited with {status}")
                }
                _ => Ok(()),
            }
        }
        TraceCommand::Run(run_args) => {
            run_args.validate_parent()?;
            let requirements = RouteRequirements {
                destination_required: run_args.parent.is_none(),
                interactive_auth: true,
                persistent_auth: false,
            };
            let inherited = if run_args.inherit {
                crate::settings::AgentSettings::load_for_directory(
                    run_args.source.identity().id,
                    &std::env::current_dir()?,
                )?
                .0
                .route
            } else {
                None
            };
            let mut route = if let Some(mut route) = inherited {
                if let Some(profile) = &selection.auth.profile {
                    route.auth.source = crate::wire::AuthSource::SavedProfile;
                    route.auth.profile_id = None;
                    route.auth.profile = Some(profile.clone());
                }
                if let Some(org) = &selection.auth.org_name {
                    route.auth.org_name = Some(org.clone());
                }
                if let Some(project) = &selection.project_name {
                    route.destination = Some(crate::wire::TraceDestination::ProjectLogs {
                        project_id: None,
                        project_name: Some(project.clone()),
                    });
                }
                let needs_auth = route.auth.source == crate::wire::AuthSource::Auto
                    && route.auth.profile.is_none()
                    && route.auth.profile_id.is_none();
                let needs_destination = route.destination.is_none() && run_args.parent.is_none();
                if needs_auth || needs_destination {
                    let defaults = resolve_host_route(
                        &host,
                        RouteRequirements {
                            destination_required: needs_destination,
                            ..requirements
                        },
                    )
                    .await?;
                    if needs_auth {
                        let selected_org = route.auth.org_name.take();
                        route.auth = defaults.auth;
                        if selected_org.is_some() {
                            route.auth.org_name = selected_org;
                        }
                    }
                    if needs_destination {
                        route.destination = defaults.destination;
                    }
                }
                let lease = host
                    .services
                    .resolve_auth(&route.auth, AuthResolveReason::Initial)
                    .await?;
                let org = require_resolved_org(&route, &lease)?;
                route.auth = lease.selection;
                route.auth.org_name = Some(org);
                route
            } else {
                resolve_command_route(&host, requirements).await?
            };
            let inherited_metadata = if run_args.inherit {
                route.additional_metadata.take()
            } else {
                None
            };
            route.apply_additional_metadata(run_args.additional_metadata.as_deref())?;
            if let Some(mut metadata) = inherited_metadata {
                if let Some(overlay) = route.additional_metadata.take() {
                    crate::settings::merge_json(&mut metadata, overlay);
                }
                route.additional_metadata = Some(metadata);
            }
            let inherited_tags = run_args.inherit.then(|| route.tags.clone());
            route.apply_tags(&run_args.tags)?;
            if let Some(tags) = inherited_tags {
                route.tags.extend(tags);
            }
            let hook_command = child_command(&host.command, "hook");
            let status =
                run_traced_with_host(run_args, hook_command, route, host_info(&host)).await?;
            if status.success() {
                Ok(())
            } else {
                anyhow::bail!("coding agent exited with {status}")
            }
        }
    }
}

#[cfg(test)]
async fn run_hook_command(
    hook_args: crate::HookArgs,
    host: &TraceHostContext,
    settings: crate::settings::AgentSettings,
) -> anyhow::Result<()> {
    run_hook_command_with_payload(hook_args, host, settings, None).await
}

async fn run_hook_command_with_payload(
    hook_args: crate::HookArgs,
    host: &TraceHostContext,
    settings: crate::settings::AgentSettings,
    payload: Option<serde_json::Value>,
) -> anyhow::Result<()> {
    if !settings.tracing_enabled() {
        return Ok(());
    }
    crate::hook::with_hook_capture_timeout(hook_args.capture_timeout_ms, async {
        let route = match settings.route {
            Some(mut route) if route.destination.is_none() => {
                route.destination = resolve_host_route(host, RouteRequirements::default())
                    .await?
                    .destination;
                route
            }
            Some(route) => route,
            None => resolve_host_route(host, RouteRequirements::default()).await?,
        };
        crate::hook::run_hook_with_payload(hook_args, route, host_info(host), payload).await
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trace_command::{SetupArgs, StopArgs};
    use crate::wire::{BackendAuth, TraceDestination};
    use crate::{ImportArgs, ImportSource, RunArgs, RunSource, StatusArgs, TraceCommand};
    use std::path::PathBuf;
    use std::sync::Mutex;

    #[test]
    fn enable_uses_setup_only_when_missing_or_explicitly_changed() {
        let mut args = crate::EnableArgs {
            no_inherit_plugins: false,
            inherit_plugins: false,
            scope: SettingsScope::User,
            agent: SetupAgent::Pi,
            additional_metadata: None,
            tags: vec![],
            plugin: vec![],
        };
        assert!(enable_needs_setup(false, &args, false));
        assert!(!enable_needs_setup(true, &args, false));
        assert!(enable_needs_setup(true, &args, true));
        args.tags.push("tag".into());
        assert!(enable_needs_setup(true, &args, false));
        args.tags.clear();
        args.additional_metadata = Some("{}".into());
        assert!(enable_needs_setup(true, &args, false));
        args.additional_metadata = None;
        args.plugin.push("plugin.js".into());
        assert!(enable_needs_setup(true, &args, false));
    }

    #[tokio::test]
    async fn plain_enable_resumes_without_host_resolution_or_route_changes() {
        const CHILD_ENV: &str = "BRAINTRUST_TEST_RESUME_EXISTING";
        if std::env::var_os(CHILD_ENV).is_some() {
            let args = crate::EnableArgs {
                no_inherit_plugins: false,
                inherit_plugins: false,
                scope: SettingsScope::User,
                agent: SetupAgent::Pi,
                additional_metadata: None,
                tags: vec![],
                plugin: vec![],
            };
            run_trace(
                TraceArgs {
                    command: TraceCommand::Enable(args),
                },
                test_host(Arc::new(PanicHost)),
            )
            .await
            .unwrap();
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("braintrust.json");
        let original = serde_json::json!({"trace_to_braintrust": false, "route": {"destination": {"type": "project_logs", "project_name": "saved"}, "auth": {"profile": "saved"}}, "other": "kept"});
        std::fs::write(&path, original.to_string()).unwrap();
        let output = crate::subprocess::interactive_command(std::env::current_exe().unwrap())
            .args(["--exact", "trace_runtime::tests::plain_enable_resumes_without_host_resolution_or_route_changes", "--nocapture"])
            .env(CHILD_ENV, "1")
            .env(crate::paths::SETTINGS_ENV, &path)
            .env("BRAINTRUST_TAGS", "environment-default")
            .env("BRAINTRUST_ADDITIONAL_METADATA", "{\"environment\":true}")
            .output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let updated: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(updated["route"], original["route"]);
        assert_eq!(updated["other"], original["other"]);
        assert_eq!(updated["trace_to_braintrust"], true);
        assert!(String::from_utf8_lossy(&output.stdout).contains(r#""command":"enable""#));
    }

    #[tokio::test]
    async fn enable_sets_up_when_missing_or_options_are_explicit() {
        const CHILD_ENV: &str = "BRAINTRUST_TEST_ENABLE_SETUP";
        if let Ok(mode) = std::env::var(CHILD_ENV) {
            let services = Arc::new(RecordingHost::new(None, None));
            let args = crate::EnableArgs {
                no_inherit_plugins: false,
                inherit_plugins: false,
                scope: SettingsScope::User,
                agent: SetupAgent::OpenCode,
                additional_metadata: None,
                tags: if mode == "updated" {
                    vec!["explicit".into()]
                } else {
                    vec![]
                },
                plugin: vec![],
            };
            run_trace(
                TraceArgs {
                    command: TraceCommand::Enable(args),
                },
                test_host(services.clone()),
            )
            .await
            .unwrap();
            assert_eq!(services.route_requests.lock().unwrap().len(), 1);
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("braintrust.json");
        for mode in ["created", "updated"] {
            let output = crate::subprocess::interactive_command(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "trace_runtime::tests::enable_sets_up_when_missing_or_options_are_explicit",
                    "--nocapture",
                ])
                .env(CHILD_ENV, mode)
                .env(crate::paths::SETTINGS_ENV, &path)
                .env("HOME", temp.path())
                .env("XDG_CONFIG_HOME", temp.path())
                .env_remove("BRAINTRUST_TAGS")
                .env_remove("BRAINTRUST_ADDITIONAL_METADATA")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{} {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            let output = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.contains(&format!(r#""configuration":"{mode}""#)),
                "{output}"
            );
        }
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(
            saved["route"]["destination"]["project_name"],
            "test-project"
        );
        assert_eq!(saved["route"]["tags"], serde_json::json!(["explicit"]));
    }

    #[test]
    fn mounted_child_commands_preserve_the_host_prefix() {
        let mounted = RunHookCommand {
            program: OsString::from("/path with spaces/bt"),
            args: vec![OsString::from("trace")],
        };
        assert_eq!(
            child_command(&mounted, "hook"),
            RunHookCommand {
                program: OsString::from("/path with spaces/bt"),
                args: vec![OsString::from("trace"), OsString::from("hook")],
            }
        );
        let context = TraceHostContext {
            version: "test".into(),
            output_format: OutputFormat::Human,
            verbose: false,
            command: mounted,
            services: Arc::new(PanicHost),
        };

        assert_eq!(
            host_info(&context).serve_argv,
            ["/path with spaces/bt", "trace", "daemon"]
        );
    }

    #[test]
    fn doctor_warns_about_grok_1_0_13_plugin_activation_after_enable() {
        let warning = plugin_activation_warning(DoctorAgent::Grok, true).unwrap();
        assert!(warning.contains("Grok 1.0.13"));
        assert!(warning.contains("/reload-plugins"));
        assert_eq!(plugin_activation_warning(DoctorAgent::Grok, false), None);
        assert_eq!(plugin_activation_warning(DoctorAgent::Codex, true), None);
    }

    struct PanicHost;

    #[async_trait]
    impl TraceHostServices for PanicHost {
        async fn resolve_route(&self, _: RouteRequirements) -> anyhow::Result<HostRouteSelection> {
            panic!("host service should not be called")
        }

        async fn resolve_auth(
            &self,
            _: &AuthSelection,
            _: AuthResolveReason,
        ) -> anyhow::Result<AuthLease> {
            panic!("host service should not be called")
        }
    }

    struct RecordingHost {
        route_requests: Mutex<Vec<RouteRequirements>>,
        route_error: Option<&'static str>,
        auth_error: Option<&'static str>,
        resolved_org: Option<&'static str>,
        profile_id: Option<&'static str>,
        /// The organization the resolved route requires.
        route_org: Option<&'static str>,
    }

    impl RecordingHost {
        fn new(route_error: Option<&'static str>, auth_error: Option<&'static str>) -> Self {
            Self {
                route_requests: Mutex::new(Vec::new()),
                route_error,
                auth_error,
                resolved_org: Some("test-org"),
                profile_id: None,
                route_org: None,
            }
        }

        fn without_org() -> Self {
            Self {
                route_requests: Mutex::new(Vec::new()),
                route_error: None,
                auth_error: None,
                resolved_org: None,
                profile_id: None,
                route_org: None,
            }
        }
    }

    #[async_trait]
    impl TraceHostServices for RecordingHost {
        async fn resolve_route(
            &self,
            requirements: RouteRequirements,
        ) -> anyhow::Result<HostRouteSelection> {
            self.route_requests.lock().unwrap().push(requirements);
            if let Some(error) = self.route_error {
                anyhow::bail!(error);
            }
            Ok(HostRouteSelection {
                auth: AuthSelection {
                    org_name: self.route_org.map(str::to_string),
                    ..AuthSelection::default()
                },
                project_name: Some("test-project".into()),
            })
        }

        async fn resolve_auth(
            &self,
            _: &AuthSelection,
            _: AuthResolveReason,
        ) -> anyhow::Result<AuthLease> {
            if let Some(error) = self.auth_error {
                anyhow::bail!(error);
            }
            Ok(AuthLease {
                selection: AuthSelection {
                    source: AuthSource::SavedProfile,
                    profile_id: self.profile_id.map(str::to_string),
                    profile: Some("test".into()),
                    org_name: self.resolved_org.map(str::to_string),
                },
                auth: BackendAuth {
                    token: "secret".into(),
                    api_url: None,
                    app_url: None,
                    org_name: self.resolved_org.map(str::to_string),
                    org_id: None,
                },
                expires_at_ms: None,
            })
        }
    }

    fn test_host(services: Arc<dyn TraceHostServices>) -> TraceHostContext {
        TraceHostContext {
            version: "test".into(),
            output_format: OutputFormat::Json,
            verbose: false,
            command: RunHookCommand {
                program: OsString::from("bt"),
                args: vec![OsString::from("trace")],
            },
            services,
        }
    }

    const COMMAND_REQUIREMENTS: RouteRequirements = RouteRequirements {
        destination_required: true,
        interactive_auth: true,
        persistent_auth: false,
    };

    #[test]
    fn host_selection_only_sets_auth_and_default_project() {
        let route = HostRouteSelection {
            auth: AuthSelection {
                source: AuthSource::SavedProfile,
                profile_id: Some("00000000-0000-4000-8000-000000000001".into()),
                profile: Some("test-profile".into()),
                org_name: Some("test-org".into()),
            },
            project_name: Some("test-project".into()),
        }
        .into_session_route();

        assert_eq!(route.auth.profile.as_deref(), Some("test-profile"));
        assert_eq!(
            route
                .destination
                .as_ref()
                .and_then(TraceDestination::project_name),
            Some("test-project")
        );
        assert_eq!(route.flush_mode, crate::wire::FlushMode::FireAndForget);
        assert!(route.additional_metadata.is_none());
        assert!(route.tags.is_empty());
        assert!(route.span_plugins.is_empty());
    }

    #[tokio::test]
    async fn setup_and_run_request_a_destination_only_when_needed() {
        let run = RunArgs {
            no_inherit_plugins: false,
            inherit: false,
            source: RunSource::Codex,
            parent: None,
            additional_metadata: None,
            tags: Default::default(),
            plugin: Vec::new(),
            agent_args: Vec::new(),
        };
        let parent = serde_json::from_value(serde_json::json!({
            "object_type": 2,
            "object_id": "project-id",
            "span_id": "parent-span",
            "root_span_id": "trace-root"
        }))
        .unwrap();
        for (command, persistent_auth, destination_required) in [
            (
                TraceCommand::Install(SetupArgs {
                    no_inherit_plugins: false,
                    inherit_plugins: false,
                    disable: false,
                    scope: SettingsScope::User,
                    agent: SetupAgent::OpenCode,
                    additional_metadata: None,
                    tags: Default::default(),
                    plugin: Vec::new(),
                }),
                true,
                true,
            ),
            (TraceCommand::Run(run.clone()), false, true),
            (
                TraceCommand::Run(RunArgs {
                    parent: Some(parent),
                    ..run
                }),
                false,
                false,
            ),
        ] {
            let services = Arc::new(RecordingHost::new(Some("stop after route request"), None));
            let error = run_trace(TraceArgs { command }, test_host(services.clone()))
                .await
                .unwrap_err();
            assert_eq!(error.to_string(), "stop after route request");
            assert_eq!(
                *services.route_requests.lock().unwrap(),
                [RouteRequirements {
                    persistent_auth,
                    destination_required,
                    ..COMMAND_REQUIREMENTS
                }]
            );
        }
    }

    #[tokio::test]
    async fn run_rejects_incomplete_parent_before_resolving_auth_or_launching() {
        let parent = serde_json::from_value(
            serde_json::json!({"object_type": 2, "object_id": "project-id"}),
        )
        .unwrap();
        let args = RunArgs {
            no_inherit_plugins: false,
            inherit: false,
            source: RunSource::Claude,
            parent: Some(parent),
            additional_metadata: None,
            tags: Default::default(),
            plugin: Vec::new(),
            agent_args: Vec::new(),
        };
        let error = run_trace(
            TraceArgs {
                command: TraceCommand::Run(args.clone()),
            },
            test_host(Arc::new(PanicHost)),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("invalid --parent value"));
        let error = crate::run_traced(
            args,
            test_host(Arc::new(PanicHost)).command,
            SessionRoute::default(),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("invalid --parent value"));
    }

    #[tokio::test]
    async fn command_routes_persist_the_resolved_identity_and_require_an_organization() {
        let services = Arc::new(RecordingHost {
            profile_id: Some("00000000-0000-4000-8000-000000000001"),
            ..RecordingHost::new(None, None)
        });
        let route = resolve_command_route(&test_host(services), COMMAND_REQUIREMENTS)
            .await
            .unwrap();
        assert_eq!(
            route.auth.profile_id.as_deref(),
            Some("00000000-0000-4000-8000-000000000001")
        );
        assert_eq!(route.auth.profile.as_deref(), Some("test"));
        assert_eq!(route.auth.org_name.as_deref(), Some("test-org"));

        let services = Arc::new(RecordingHost::without_org());
        let error = resolve_command_route(&test_host(services), COMMAND_REQUIREMENTS)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("organization choice required"));
    }

    #[tokio::test]
    async fn session_config_carries_route_additional_metadata() {
        let services = Arc::new(RecordingHost::new(None, None));
        let route = SessionRoute {
            additional_metadata: Some(serde_json::json!({"import": true})),
            ..SessionRoute::default()
        };
        let config = session_config(&test_host(services), &route).await.unwrap();
        assert_eq!(
            config.additional_metadata,
            Some(serde_json::json!({"import": true}))
        );
    }

    #[tokio::test]
    async fn import_only_requires_a_default_destination_without_an_override() {
        for (destination, destination_required) in [
            (None, true),
            (
                Some(TraceDestination::ProjectLogs {
                    project_id: None,
                    project_name: Some("override".into()),
                }),
                false,
            ),
        ] {
            let services = Arc::new(RecordingHost::new(None, Some("stop before lookup")));
            let args = ImportArgs {
                source: ImportSource::Codex,
                session_ids: vec!["00000000-0000-0000-0000-000000000000".into()],
                all: false,
                destination,
                parent: None,
                parent_span_id: None,
                parent_root_span_id: None,
                parent_object_type: None,
                parent_object_id: None,
                parent_project: None,
                attach: false,
                additional_metadata: None,
                tags: Default::default(),
                plugin: Vec::new(),
                socket: None,
                no_spawn: false,
            };
            let error = run_trace(
                TraceArgs {
                    command: TraceCommand::Import(crate::TraceImportArgs::Session(args)),
                },
                test_host(services.clone()),
            )
            .await
            .unwrap_err();
            assert_eq!(error.to_string(), "stop before lookup");
            assert_eq!(
                *services.route_requests.lock().unwrap(),
                [RouteRequirements {
                    destination_required,
                    interactive_auth: true,
                    persistent_auth: false,
                }]
            );
        }
    }

    fn hook_args() -> crate::HookArgs {
        crate::HookArgs {
            source: "codex".into(),
            source_version: None,
            plugin_version: None,
            socket: None,
            session_id_field: "session_id".into(),
            event_field: "hook_event_name".into(),
            event: None,
            transcript_path_field: None,
            no_spawn: false,
            capture_timeout_ms: None,
            flush_on_turn_end: false,
            flush_timeout_ms: 10_000,
            additional_metadata: None,
            managed_run_hook: false,
            managed_context: None,
        }
    }

    #[tokio::test]
    async fn mounted_cursor_hook_suppresses_only_plugin_capture_before_host_resolution() {
        const CHILD_ENV: &str = "BRAINTRUST_TEST_MOUNTED_CURSOR_HOOK";
        if std::env::var_os(CHILD_ENV).is_some() {
            let services = Arc::new(RecordingHost::new(Some("route requested"), None));
            let mut args = hook_args();
            args.source = "cursor".into();
            args.event = Some("stop".into());
            let result = run_trace(
                TraceArgs {
                    command: TraceCommand::Hook(args),
                },
                test_host(services.clone()),
            )
            .await;
            if std::env::var_os(crate::setup::cursor::USER_HOOK_ENV).is_some() {
                assert_eq!(result.unwrap_err().to_string(), "route requested");
                assert_eq!(services.route_requests.lock().unwrap().len(), 1);
            } else {
                result.unwrap();
                assert!(services.route_requests.lock().unwrap().is_empty());
            }
            return;
        }

        // Isolate environment-based ownership from concurrently running tests.
        let temp = tempfile::tempdir().unwrap();
        let (_, command) = crate::setup::cursor::persistent_specs()
            .unwrap()
            .iter()
            .find(|(event, _)| event == "stop")
            .unwrap();
        std::fs::write(
            temp.path().join("hooks.json"),
            serde_json::json!({"hooks": {"stop": [{"command": command, "timeout": 10, "failClosed": false}]}}).to_string(),
        )
        .unwrap();
        let settings = temp.path().join("settings.json");
        std::fs::write(&settings, r#"{"trace_to_braintrust":true}"#).unwrap();
        for user_hook in [false, true] {
            let mut child =
                crate::subprocess::interactive_command(std::env::current_exe().unwrap());
            child
                .args([
                    "--exact",
                    "trace_runtime::tests::mounted_cursor_hook_suppresses_only_plugin_capture_before_host_resolution",
                ])
                .env(CHILD_ENV, "1")
                .env(crate::paths::CURSOR_CONFIG_DIR_ENV, temp.path())
                .env(crate::paths::SETTINGS_ENV, &settings)
                .env("CURSOR_PLUGIN_ROOT", temp.path())
                .env_remove("_BT_TRACE_MANAGED_RUN")
                .env_remove(crate::settings::INVOCATION_SETTINGS_ENV)
                .env_remove(crate::setup::cursor::USER_HOOK_ENV);
            if user_hook {
                child.env(crate::setup::cursor::USER_HOOK_ENV, "1");
            }
            use std::io::Write;
            child
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped());
            let mut process = child.spawn().unwrap();
            process
                .stdin
                .take()
                .unwrap()
                .write_all(br#"{"workspace_roots":[]}"#)
                .unwrap();
            let output = process.wait_with_output().unwrap();
            assert!(
                output.status.success(),
                "user_hook={user_hook}: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    #[tokio::test]
    async fn hook_host_failures_are_reported() {
        let services = Arc::new(RecordingHost::new(Some("route unavailable"), None));
        let host = test_host(services.clone());
        let settings = crate::settings::AgentSettings {
            trace_to_braintrust: Some(true),
            route: None,
            ..Default::default()
        };
        let error = run_hook_command(hook_args(), &host, settings)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "route unavailable");
        assert_eq!(
            *services.route_requests.lock().unwrap(),
            [RouteRequirements::default()]
        );
    }

    #[tokio::test]
    async fn hook_capture_timeout_includes_host_route_resolution() {
        struct StalledHost;

        #[async_trait]
        impl TraceHostServices for StalledHost {
            async fn resolve_route(
                &self,
                _: RouteRequirements,
            ) -> anyhow::Result<HostRouteSelection> {
                std::future::pending().await
            }

            async fn resolve_auth(
                &self,
                _: &AuthSelection,
                _: AuthResolveReason,
            ) -> anyhow::Result<AuthLease> {
                panic!("capture timeout should precede auth resolution")
            }
        }

        let mut args = hook_args();
        args.capture_timeout_ms = Some(25);
        let settings = crate::settings::AgentSettings {
            trace_to_braintrust: Some(true),
            route: None,
            ..Default::default()
        };
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            run_hook_command(args, &test_host(Arc::new(StalledHost)), settings),
        )
        .await
        .expect("host route resolution escaped the hook deadline");
        assert_eq!(result.unwrap_err().to_string(), "hook capture timed out");
    }

    #[tokio::test]
    async fn disabled_hook_skips_host_resolution() {
        let settings = crate::settings::AgentSettings {
            trace_to_braintrust: Some(false),
            route: None,
            ..Default::default()
        };
        run_hook_command(hook_args(), &test_host(Arc::new(PanicHost)), settings)
            .await
            .unwrap();
    }

    /// The daemon's credential view: a packaged app's virtualized store holds
    /// a different profile than the one the user's shell logged into.
    struct DivergedDaemonAuth;

    #[async_trait]
    impl AuthProvider for DivergedDaemonAuth {
        async fn resolve(
            &self,
            _: &AuthSelection,
            _: AuthResolveReason,
        ) -> anyhow::Result<AuthLease> {
            anyhow::bail!(
                "saved profile ID 'daemon-only' no longer exists; run `bt trace install` to select a profile"
            )
        }
    }

    fn test_endpoint(dir: &Path) -> PathBuf {
        #[cfg(unix)]
        {
            dir.join("d.sock")
        }
        #[cfg(windows)]
        {
            let _ = dir;
            PathBuf::from(format!(
                r"\\.\pipe\bt-daemon-doctor-test-{}",
                uuid::Uuid::new_v4()
            ))
        }
    }

    /// An in-process daemon whose credential view is `auth_provider`.
    struct TestDaemon {
        socket: PathBuf,
        handle: tokio::task::JoinHandle<()>,
        _dir: tempfile::TempDir,
    }

    impl TestDaemon {
        async fn start(auth_provider: Arc<dyn AuthProvider>) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let socket = test_endpoint(dir.path());
            let data_dir = dir.path().join("data");
            let args = crate::ServeArgs {
                socket: Some(socket.clone()),
                data_dir: Some(data_dir.clone()),
                idle_timeout_secs: 0,
                session_idle_timeout_secs: 0,
                retention: None,
            };
            let options = ServeOptions {
                version: "test".into(),
                translators: Arc::new(Registry::default_agents()),
                sink_factory: Arc::new(crate::DebugSinkFactory {
                    dir: data_dir.join("spans"),
                }),
                auth_provider: Some(auth_provider),
            };
            let handle = tokio::spawn(async move {
                let _ = run_serve(args, options).await;
            });
            for _ in 0..200 {
                let status = run_status(StatusArgs {
                    socket: Some(socket.clone()),
                    session_id: None,
                })
                .await;
                if matches!(status, Ok(Some(_))) {
                    return Self {
                        socket,
                        handle,
                        _dir: dir,
                    };
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            panic!("daemon never answered at {}", socket.display());
        }

        /// Run doctor from a shell whose own credentials resolve.
        async fn doctor(&self, agent: DoctorAgent) -> DoctorCommandOutput {
            self.doctor_from(RecordingHost::new(None, None), agent)
                .await
        }

        /// Run doctor from a shell with the given credential view.
        async fn doctor_from(
            &self,
            shell: RecordingHost,
            agent: DoctorAgent,
        ) -> DoctorCommandOutput {
            let host = test_host(Arc::new(shell));
            // Use fixture settings rather than the developer's installed route
            // or a managed run's invocation settings.
            doctor_output_at(
                &host,
                agent,
                &self.socket,
                self._dir.path().join("braintrust.json"),
                crate::settings::AgentSettings::default(),
            )
            .await
        }

        async fn forward_event(&self, source: &str, session_id: &str, route: SessionRoute) {
            let env = crate::wire::Envelope {
                source: source.into(),
                source_version: None,
                plugin_version: None,
                session_id: session_id.into(),
                event: "SessionStart".into(),
                ts_ms: 1,
                managed_run_id: None,
                payload: serde_json::json!({ "session_id": session_id, "hook_event_name": "SessionStart" }),
                route: Some(SessionRoute {
                    destination: Some(TraceDestination::ProjectLogs {
                        project_id: None,
                        project_name: Some("test-project".into()),
                    }),
                    ..route
                }),
                config: None,
                capture: None,
            };
            let host = HostInfo {
                serve_argv: vec![OsString::from("unused")],
                version: "test".into(),
            };
            crate::forward_envelope(&env, &self.socket, &host, true)
                .await
                .unwrap();
            // Status is a nonblocking snapshot. Wait explicitly when a test
            // needs the result of processing a just-captured event.
            let _ = crate::flush_session(session_id, &self.socket, 100).await;
        }

        async fn stop(self) {
            crate::shutdown_daemon(&self.socket).await.unwrap();
            self.handle.await.unwrap();
        }
    }

    #[tokio::test]
    async fn doctor_reports_a_daemon_that_cannot_authenticate_the_route() {
        let daemon = TestDaemon::start(Arc::new(DivergedDaemonAuth)).await;
        daemon
            .forward_event("codex", "rejected-session", SessionRoute::default())
            .await;

        let output = daemon.doctor(DoctorAgent::Codex).await;

        // The shell's credential store is healthy, so its own check passes...
        assert_eq!(output.auth.status, "ready");
        // ...but the daemon that actually delivers events cannot authenticate.
        assert_eq!(output.daemon.auth.as_ref().unwrap().status, "error");
        assert!(
            output.daemon.session_errors[0].contains("could not resolve Braintrust auth for codex"),
            "{:#?}",
            output.daemon.session_errors
        );
        assert!(
            output.warnings.iter().any(|warning| {
                warning.contains("daemon cannot authenticate")
                    && warning.contains("'daemon-only' no longer exists")
            }),
            "doctor must surface the daemon's auth failure: {:#?}",
            output.warnings
        );
        assert!(output
            .warnings
            .iter()
            .any(|warning| warning.contains("see different Braintrust credentials")));

        daemon.stop().await;
    }

    #[tokio::test]
    async fn doctor_reports_storage_open_failures_with_storage_retry_conditions() {
        for corrupt in [false, true] {
            let daemon = TestDaemon::start(Arc::new(OtherProfileDaemonAuth)).await;
            let data = daemon._dir.path().join("data");
            let db =
                crate::collections::inspect::Inspector::session(&data, "codex", "storage-failure")
                    .unwrap();
            if corrupt {
                db.corrupt_checkpoint().unwrap();
            } else {
                db.inject(crate::collections::inspect::Fault::Handoff)
                    .unwrap();
            }
            daemon
                .forward_event("codex", "storage-failure", SessionRoute::default())
                .await;
            let output = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let output = daemon.doctor(DoctorAgent::Codex).await;
                    if !output.daemon.session_errors.is_empty() {
                        break output;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let error = &output.daemon.session_errors[0];
            assert!(error.contains("recovering journal at"), "{error}");
            assert!(!error.contains("fresh credential resolution"), "{error}");
            assert!(
                error.contains(if corrupt {
                    "processor revision changes"
                } else {
                    "bounded retry"
                }),
                "{error}"
            );
            let rendered = TraceCommandOutput::doctor(output)
                .render(OutputFormat::Human)
                .unwrap();
            assert!(rendered.contains("recovering journal at"));
            assert!(rendered.contains("retry eligible: false"));
            daemon.stop().await;
        }
    }

    /// Resolves a working credential, but for another profile and org than
    /// the shell's.
    struct OtherProfileDaemonAuth;

    #[async_trait]
    impl AuthProvider for OtherProfileDaemonAuth {
        async fn resolve(
            &self,
            _: &AuthSelection,
            _: AuthResolveReason,
        ) -> anyhow::Result<AuthLease> {
            Ok(AuthLease {
                selection: AuthSelection {
                    source: AuthSource::SavedProfile,
                    profile_id: None,
                    profile: Some("stale".into()),
                    org_name: Some("other-org".into()),
                },
                auth: BackendAuth {
                    token: "daemon-secret".into(),
                    api_url: None,
                    app_url: None,
                    org_name: Some("other-org".into()),
                    org_id: None,
                },
                expires_at_ms: None,
            })
        }
    }

    #[tokio::test]
    async fn doctor_reports_a_daemon_that_resolves_other_credentials() {
        let daemon = TestDaemon::start(Arc::new(OtherProfileDaemonAuth)).await;
        let route = SessionRoute {
            auth: AuthSelection {
                org_name: Some("test-org".into()),
                ..AuthSelection::default()
            },
            ..SessionRoute::default()
        };
        daemon
            .forward_event("claude-code", "wrong-org", route)
            .await;

        let output = daemon.doctor(DoctorAgent::Claude).await;

        let daemon_auth = output.daemon.auth.as_ref().unwrap();
        assert_eq!(daemon_auth.status, "ready");
        assert_eq!(daemon_auth.profile.as_deref(), Some("stale"));
        assert!(output.warnings.iter().any(|warning| warning.contains(
            r#"this shell resolved profile "test" but the running daemon resolved "stale""#
        )));
        assert!(output.warnings.iter().any(|warning| warning.contains(
            r#"this shell resolved organization "test-org" but the running daemon resolved "other-org""#
        )));
        // The daemon records the org mismatch it rejected the event for.
        assert!(
            output.daemon.session_errors[0].contains(r#"expected "test-org""#),
            "{:#?}",
            output.daemon.session_errors
        );
        let rendered = TraceCommandOutput::doctor(output)
            .render(OutputFormat::Json)
            .unwrap();
        assert!(!rendered.contains("daemon-secret"));

        daemon.stop().await;
    }

    #[tokio::test]
    async fn doctor_does_not_blame_a_credential_split_when_both_resolve_the_wrong_org() {
        // Both processes resolve the profile, but neither to the org the
        // route requires, so their credential views agree.
        let daemon = TestDaemon::start(Arc::new(OtherProfileDaemonAuth)).await;
        let shell = RecordingHost {
            route_org: Some("required-org"),
            ..RecordingHost::new(None, None)
        };

        let output = daemon.doctor_from(shell, DoctorAgent::Codex).await;

        assert_eq!(output.daemon.auth.as_ref().unwrap().status, "error");
        assert!(
            !output
                .warnings
                .iter()
                .any(|warning| warning.contains("see different Braintrust credentials")),
            "{:#?}",
            output.warnings
        );

        daemon.stop().await;
    }

    #[tokio::test]
    async fn doctor_reports_an_endpoint_it_cannot_open_as_unreachable() {
        let temp = tempfile::tempdir().unwrap();
        let socket = test_endpoint(temp.path());
        #[cfg(unix)]
        let _listener = {
            use std::os::unix::fs::PermissionsExt;
            let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
            std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o000)).unwrap();
            if std::os::unix::net::UnixStream::connect(&socket).is_ok() {
                return; // Running as root bypasses socket permissions.
            }
            listener
        };
        // Like another user's daemon: a pipe only SYSTEM may open.
        #[cfg(windows)]
        let _listener = {
            use tokio::net::windows::named_pipe::{ClientOptions, ServerOptions};
            let descriptor =
                crate::win_acl::SecurityDescriptor::from_sddl("D:P(A;;FA;;;SY)").unwrap();
            let mut attributes = descriptor.attributes();
            let listener = unsafe {
                ServerOptions::new()
                    .first_pipe_instance(true)
                    .create_with_security_attributes_raw(
                        &socket,
                        std::ptr::addr_of_mut!(attributes).cast(),
                    )
            }
            .unwrap();
            if ClientOptions::new().open(&socket).is_ok() {
                return; // Running as SYSTEM.
            }
            listener
        };

        let output = doctor_output_at(
            &test_host(Arc::new(RecordingHost::new(None, None))),
            DoctorAgent::Codex,
            &socket,
            temp.path().join("braintrust.json"),
            crate::settings::AgentSettings::default(),
        )
        .await;

        assert_eq!(output.daemon.status, DaemonStatus::Unreachable);
        assert!(
            output
                .warnings
                .iter()
                .any(|warning| warning.contains("could not reach the tracing daemon")),
            "{:#?}",
            output.warnings
        );
    }

    #[tokio::test]
    async fn doctor_without_a_running_daemon_reports_only_the_local_view() {
        let temp = tempfile::tempdir().unwrap();
        let output = doctor_output_at(
            &test_host(Arc::new(RecordingHost::new(None, None))),
            DoctorAgent::Codex,
            &test_endpoint(temp.path()),
            temp.path().join("braintrust.json"),
            crate::settings::AgentSettings::default(),
        )
        .await;
        assert_eq!(output.daemon.status, DaemonStatus::NotRunning);
        assert!(output.daemon.auth.is_none());
        assert!(!output
            .warnings
            .iter()
            .any(|warning| warning.contains("daemon")));
    }

    fn diagnostic(status: &str, error: Option<&str>) -> AuthDiagnostic {
        AuthDiagnostic {
            status: status.into(),
            source: "saved_profile".into(),
            kind: None,
            profile: Some("test".into()),
            org_name: Some("test-org".into()),
            expires_at_ms: None,
            error: error.map(str::to_string),
        }
    }

    #[test]
    fn doctor_warnings_depend_on_what_the_daemon_could_confirm() {
        let session_error = "could not resolve Braintrust auth for codex";
        let running_daemon = |version: &str, auth| DaemonDiagnostic {
            status: DaemonStatus::Running,
            version: Some(version.into()),
            auth: Some(auth),
            session_errors: vec![session_error.into()],
            recovering_sessions: Vec::new(),
            error: None,
        };
        let shell = diagnostic("ready", None);

        // An older daemon cannot answer auth.diagnose, so its session errors
        // are the only evidence.
        let older = running_daemon("0.21.0", diagnostic("unsupported", None));
        assert_eq!(
            daemon_warnings(DoctorAgent::Codex, &shell, &older, true),
            [
                "the tracing daemon is still running an older bt (0.21.0) that can't report whether its login works; it restarts on this bt version the next time Codex sends a trace event, so use Codex once, then rerun `bt trace doctor codex`".to_string(),
                format!("the running tracing daemon reported a Codex session error: {session_error}"),
            ]
        );

        // Offline checks can pass while both processes fail to reach
        // Braintrust; that is not a credential split.
        let offline = running_daemon(
            "test",
            diagnostic("error", Some("failed to call login endpoint")),
        );
        assert_eq!(
            daemon_warnings(DoctorAgent::Codex, &shell, &offline, false),
            [
                "the running tracing daemon cannot authenticate, so it rejects Codex events: failed to call login endpoint"
            ]
        );
    }

    #[tokio::test]
    async fn status_and_absent_stop_do_not_resolve_host_state() {
        let temp = tempfile::tempdir().unwrap();
        let missing_socket = temp.path().join("missing.sock");
        for command in [
            TraceCommand::Status(StatusArgs {
                socket: Some(missing_socket.clone()),
                session_id: None,
            }),
            TraceCommand::Stop(StopArgs {
                socket: Some(PathBuf::from(&missing_socket)),
            }),
        ] {
            run_trace(TraceArgs { command }, test_host(Arc::new(PanicHost)))
                .await
                .unwrap();
        }
    }
    #[cfg(unix)]
    #[tokio::test]
    async fn stop_requests_shutdown_without_status() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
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
            let request: crate::wire::Request = serde_json::from_str(&line).unwrap();
            assert_eq!(request.method, crate::wire::method::DAEMON_SHUTDOWN);
            let response = crate::wire::Response::serialized(
                request.id,
                crate::wire::ShutdownResult { ok: true },
            );
            write
                .write_all(format!("{}\n", serde_json::to_string(&response).unwrap()).as_bytes())
                .await
                .unwrap();
        });
        tokio::time::timeout(
            Duration::from_secs(2),
            run_trace(
                TraceArgs {
                    command: TraceCommand::Stop(StopArgs {
                        socket: Some(socket),
                    }),
                },
                test_host(Arc::new(PanicHost)),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        peer.await.unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stop_accepts_stale_socket() {
        let temp = tempfile::tempdir().unwrap();
        let socket = temp.path().join("stale.sock");
        drop(tokio::net::UnixListener::bind(&socket).unwrap());
        run_trace(
            TraceArgs {
                command: TraceCommand::Stop(StopArgs {
                    socket: Some(socket),
                }),
            },
            test_host(Arc::new(PanicHost)),
        )
        .await
        .unwrap();
    }
}
