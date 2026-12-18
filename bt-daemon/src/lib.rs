//! bt-daemon: the embeddable library behind the Braintrust coding-agent
//! tracing daemon. Two front-ends consume it (see `../DESIGN.md`):
//!   * `bt` wires the [`clap::Args`] structs into its command tree and exposes
//!     its profile store through [`AuthProvider`].
//!   * the feature-gated standalone `bt-daemon` binary does the same with
//!     env/flag token auth only, for isolated testing.
//!
//! Hook clients submit a non-secret [`wire::SessionRoute`]. The long-lived
//! daemon resolves and refreshes the selected profile through its host.
//! The `cli` feature only gates the standalone binary and its logging
//! subscriber.

pub use bt_daemon_core::attachments;
pub mod paths;

mod agents;
mod args;
mod client;
mod collections;
mod command_output;
mod correlation;
mod daemon_log;
mod dispatch;
mod env;
mod hook;
mod hook_executable;
use bt_daemon_core::ids;
mod journal;
use bt_daemon_core::json;
mod managed_run;
mod pipeline;
mod plugin_diagnostics;
mod plugin_eval;
pub(crate) mod process;
mod regular_file;
mod route;
mod server;
mod settings;
mod setup;
mod sink;
mod span_processor;
use bt_daemon_core::subprocess;
mod system_trace_config;
mod trace_command;
mod trace_runtime;
mod transcript_import;
use bt_daemon_core::transcript_mirror;
mod translate;
mod transport;
#[cfg(windows)]
mod win_acl;

pub use args::{
    HookArgs, ImportArgs, ImportSource, ParentObjectType, RunArgs, RunHookCommand, RunSource,
    ServeArgs, StatusArgs,
};
pub use bt_daemon_core::wire;
/// Install the daemon's logging: JSON to `daemon.log` in `data_dir` and plain
/// text to standard error, each with its own level and both rotated by size.
/// Returns `false` if the process already has a global subscriber.
pub fn init_daemon_logging(data_dir: &std::path::Path, verbose: bool) -> bool {
    daemon_log::init(data_dir, verbose)
}
pub use client::{
    flush_managed_run, flush_session, forward_envelope, run_status, shutdown_daemon, HostInfo,
};
/// Session storage inspection and fault injection for integration tests.
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use collections::inspect as storage_inspect;
pub use command_output::{
    AuthDiagnostic, DaemonDiagnostic, DaemonStatus, DoctorCommandOutput, ImportSummary,
    InstallCommandOutput, OutputFormat, SetupCommandOutput, StatusCommandOutput, StopCommandOutput,
    TraceCommandOutput,
};
pub use hook::run_hook;
pub use hook_executable::delegate_hook_executable;
#[doc(hidden)]
pub use journal::source_journal_path;
pub use managed_run::{run_traced, run_traced_with_host};
/// Route preparation applied to canonical translator output, for integration
/// tests that check attachment, route metadata and tags.
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use pipeline::prepare::apply_route;
pub use plugin_diagnostics::PluginDiagnostic;
pub use plugin_eval::{
    EvalArgs, EvalArm, EvalSource, EvalSyncSummary, SyncedDataset, SyncedExperiment,
};
pub use server::{
    braintrust_serve_options, debug_serve_options, run_serve, AuthLease, AuthProvider,
    AuthResolveReason, ServeOptions,
};
pub use setup::{run_disable, run_enable, run_setup, run_uninstall, run_update};
pub use sink::{BraintrustSinkConfig, BraintrustSinkFactory, DebugSinkFactory, Sink, SinkFactory};
pub use trace_command::{
    DisableArgs, DoctorAgent, DoctorArgs, EnableArgs, SettingsScope, SetupAgent, SetupArgs,
    StopArgs, TraceArgs, TraceCommand, UpdateArgs,
};
pub use trace_runtime::{
    run_trace, run_trace_with_matches, HostRouteSelection, RouteRequirements, TraceHostContext,
    TraceHostServices,
};
pub use transcript_import::{import_transcript, import_transcripts, run_import, ImportTarget};
pub use translate::{
    AgentTranslator, OriginSnapshot, Registry, SessionCtx, SpanOp, SpanRow, SpanType,
    TURN_SPAN_ID_KEY,
};
