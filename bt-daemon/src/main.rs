//! Standalone `bt-daemon` binary — the isolated-testing front-end over the
//! `bt-daemon` library. Built only with the `cli` feature. Auth is env/flag
//! static-token only; there are no
//! profiles, OAuth, or keychain here (that lives in `bt`). See
//! the crate README's "Dual consumption" section.

use async_trait::async_trait;
use bt_daemon::wire::{AuthSelection, AuthSource, BackendAuth, SessionRoute, TraceDestination};
use bt_daemon::{
    braintrust_serve_options, paths, run_hook, run_import, run_serve, run_status,
    run_traced_with_host, AuthLease, AuthProvider, AuthResolveReason, BraintrustSinkConfig,
    DebugSinkFactory, HookArgs, HostInfo, ImportArgs, OutputFormat, Registry, RunArgs,
    RunHookCommand, ServeArgs, ServeOptions, StatusArgs, TraceCommandOutput,
};
use clap::{Args, Parser, Subcommand};
use std::ffi::OsString;
use std::sync::Arc;

/// A debug-sink [`ServeOptions`] with all real agent translators registered
/// (Braintrust delivery off — NDJSON to `<data_dir>/spans/`).
fn debug_serve_options(version: &str, data_dir: &std::path::Path) -> ServeOptions {
    ServeOptions {
        version: version.to_string(),
        translators: Arc::new(Registry::default_agents()),
        sink_factory: Arc::new(DebugSinkFactory {
            dir: data_dir.join("spans"),
        }),
        auth_provider: None,
    }
}

struct EnvironmentAuthProvider {
    require_token: bool,
}

#[async_trait]
impl AuthProvider for EnvironmentAuthProvider {
    async fn resolve(
        &self,
        selection: &AuthSelection,
        _reason: AuthResolveReason,
    ) -> anyhow::Result<AuthLease> {
        let token = std::env::var("BRAINTRUST_API_KEY").unwrap_or_default();
        if self.require_token && token.is_empty() {
            anyhow::bail!("BRAINTRUST_API_KEY is not set");
        }
        Ok(AuthLease {
            selection: AuthSelection {
                source: AuthSource::Environment,
                profile_id: None,
                profile: None,
                org_name: selection.org_name.clone(),
            },
            auth: BackendAuth {
                token,
                api_url: std::env::var("BRAINTRUST_API_URL").ok(),
                app_url: std::env::var("BRAINTRUST_APP_URL").ok(),
                org_name: selection
                    .org_name
                    .clone()
                    .or_else(|| std::env::var("BRAINTRUST_ORG_NAME").ok()),
                org_id: std::env::var("BRAINTRUST_ORG_ID").ok(),
            },
            expires_at_ms: None,
        })
    }
}

const VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Parser)]
#[command(
    name = "bt-daemon",
    version,
    about = "Braintrust coding-agent tracing daemon (standalone test binary)"
)]
struct Cli {
    /// Output user-facing command results as JSON.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
// Clap parse structs; sizes are irrelevant for a one-shot CLI dispatch.
#[allow(clippy::large_enum_variant)]
enum Command {
    /// Run the daemon (foreground).
    Serve {
        #[command(flatten)]
        args: ServeArgs,
        /// Use the debug sink (NDJSON to disk) instead of sending to Braintrust.
        /// For offline isolated testing.
        #[arg(long)]
        debug_sink: bool,
        /// Braintrust API URL for the sink (default: SDK default).
        #[arg(long, env = "BRAINTRUST_API_URL")]
        api_url: Option<String>,
        /// Braintrust app URL for the sink (default: SDK default).
        #[arg(long, env = "BRAINTRUST_APP_URL")]
        app_url: Option<String>,
    },
    /// Forward one hook event (read from stdin) to the daemon.
    Hook {
        #[command(flatten)]
        args: HookArgs,
        #[command(flatten)]
        route: RouteArgs,
    },
    /// Print daemon/session status.
    Status(StatusArgs),
    /// Import a past coding-agent session by resume id or artifact path.
    Import(ImportArgs),
    /// Launch a coding agent with live tracing hooks for this invocation.
    Run {
        #[command(flatten)]
        route: RunRouteArgs,
        #[command(flatten)]
        args: RunArgs,
    },
}

/// Build a non-secret route from its constituent selections. Shared by
/// [`RouteArgs`] and [`RunRouteArgs`], which differ only in whether their
/// flags also fall back to an environment variable and where parent is parsed.
fn build_route(
    profile: Option<String>,
    org_name: Option<String>,
    project: Option<String>,
    destination: Option<TraceDestination>,
    parent: Option<braintrust_sdk_rust::SpanComponents>,
) -> SessionRoute {
    SessionRoute {
        auth: AuthSelection {
            source: if profile.is_some() {
                AuthSource::SavedProfile
            } else {
                AuthSource::Environment
            },
            profile_id: None,
            profile,
            org_name,
        },
        destination: parent
            .map(|components| TraceDestination::ParentSpan { components })
            .or(destination)
            .or_else(|| {
                project.map(|project_name| TraceDestination::ProjectLogs {
                    project_id: None,
                    project_name: Some(project_name),
                })
            }),
        ..SessionRoute::default()
    }
}

/// Non-secret session selection for a live hook. Credentials are resolved by
/// the daemon. A hook fires automatically on every event, so — unlike
/// `run` — its route never falls back to an environment variable; it comes
/// only from explicit flags (which the packaged hook shims never pass) or the
/// agent's persisted `braintrust.json`.
#[derive(Args)]
struct RouteArgs {
    #[arg(long)]
    profile: Option<String>,
    #[arg(long = "org")]
    org_name: Option<String>,
    #[arg(long, conflicts_with_all = ["destination", "parent"])]
    project: Option<String>,
    #[arg(long, conflicts_with = "parent")]
    destination: Option<TraceDestination>,
    #[arg(long, value_name = "SPAN_COMPONENTS")]
    parent: Option<braintrust_sdk_rust::SpanComponents>,
}

impl RouteArgs {
    fn into_route(self) -> SessionRoute {
        build_route(
            self.profile,
            self.org_name,
            self.project,
            self.destination,
            self.parent,
        )
    }
}

/// Non-secret session selection for `run`, an explicit, user-invoked
/// command. Unlike a hook, one-off scripts and CI commonly supply these
/// through the environment as well as explicit flags.
#[derive(Args)]
struct RunRouteArgs {
    #[arg(long, env = "BRAINTRUST_PROFILE")]
    profile: Option<String>,
    #[arg(long = "org", env = "BRAINTRUST_ORG_NAME")]
    org_name: Option<String>,
    #[arg(
        long,
        env = "BRAINTRUST_PROJECT",
        conflicts_with_all = ["destination", "parent"]
    )]
    project: Option<String>,
    #[arg(long, env = "BRAINTRUST_DESTINATION", conflicts_with = "parent")]
    destination: Option<TraceDestination>,
}

impl RunRouteArgs {
    fn into_route(self) -> SessionRoute {
        build_route(
            self.profile,
            self.org_name,
            self.project,
            self.destination,
            None,
        )
    }
}

fn host_info() -> HostInfo {
    let exe = std::env::current_exe()
        .map(OsString::from)
        .unwrap_or_else(|_| OsString::from("bt-daemon"));
    HostInfo {
        serve_argv: vec![exe, OsString::from("serve")],
        version: VERSION.to_string(),
    }
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    // `serve` logs as the embedded daemon does; other development commands
    // log to standard error.
    if !matches!(cli.command, Command::Serve { .. }) {
        tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
            )
            .with_writer(std::io::stderr)
            .init();
    }
    match cli.command {
        Command::Serve {
            args,
            debug_sink,
            api_url,
            app_url,
        } => {
            let data_dir = paths::data_dir(args.data_dir.as_deref());
            bt_daemon::init_daemon_logging(&data_dir, false);
            let mut opts = if debug_sink {
                debug_serve_options(VERSION, &data_dir)
            } else {
                let cfg = BraintrustSinkConfig { api_url, app_url };
                braintrust_serve_options(VERSION, cfg, Arc::new(Registry::default_agents()))
            };
            opts.auth_provider = Some(Arc::new(EnvironmentAuthProvider {
                require_token: !debug_sink,
            }));
            if let Err(e) = run_serve(args, opts).await {
                eprintln!("bt-daemon serve: {e}");
                std::process::exit(1);
            }
        }
        Command::Hook { args, route } => {
            if let Err(e) = run_hook(args, route.into_route(), host_info()).await {
                eprintln!("bt-daemon hook: {e}");
                std::process::exit(1);
            }
        }
        Command::Status(args) => match run_status(args).await {
            Ok(status) => {
                let output = TraceCommandOutput::status(status);
                println!("{}", render_output(&output, cli.json));
            }
            Err(e) => {
                eprintln!("bt-daemon status: {e}");
                std::process::exit(1);
            }
        },
        Command::Import(args) => {
            // The development binary imports into a debug-sink daemon, which
            // writes span files instead of contacting Braintrust.
            let mut host = host_info();
            host.serve_argv.push(OsString::from("--debug-sink"));
            let target = bt_daemon::ImportTarget {
                socket: paths::socket_path(args.socket.as_deref()),
                host,
                route: bt_daemon::wire::SessionRoute {
                    destination: Some(bt_daemon::wire::TraceDestination::ProjectLogs {
                        project_id: None,
                        project_name: Some("debug".into()),
                    }),
                    ..Default::default()
                },
                no_spawn: args.no_spawn,
            };
            match run_import(args, target).await {
                Ok(summaries) => println!(
                    "{}",
                    render_output(&TraceCommandOutput::import(summaries), cli.json)
                ),
                Err(e) => {
                    eprintln!("bt-daemon import: {e}");
                    std::process::exit(1);
                }
            }
        }
        Command::Run { route, args } => {
            let exe = std::env::current_exe()
                .map(OsString::from)
                .unwrap_or_else(|_| OsString::from("bt-daemon"));
            let hook_command = RunHookCommand {
                program: exe,
                args: vec![OsString::from("hook")],
            };
            match run_traced_with_host(args, hook_command, route.into_route(), host_info()).await {
                Ok(status) if status.success() => {}
                Ok(status) => std::process::exit(status.code().unwrap_or(1)),
                Err(error) => {
                    eprintln!("bt-daemon run: {error}");
                    std::process::exit(1);
                }
            }
        }
    }
}

fn render_output(output: &TraceCommandOutput, json: bool) -> String {
    match output.render(OutputFormat::from(json)) {
        Ok(output) => output,
        Err(error) => {
            eprintln!("bt-daemon output: {error}");
            std::process::exit(1);
        }
    }
}
