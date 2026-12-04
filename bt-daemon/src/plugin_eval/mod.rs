//! Trace a coding agent's plugin eval suite to a Braintrust experiment.
//!
//! `bt trace eval claude` runs `claude plugin eval` and, when it finishes,
//! syncs the suite to Braintrust the way the Harbor integration syncs a job:
//! a dataset of cases, an experiment per ablation arm with one row per run,
//! a score per grader verdict, and each run's agent session imported below
//! its row through the live Claude Code translator. `--from` syncs a result
//! that already exists, and re-syncing a result updates the same rows.

mod claude_result;
mod launch;
mod output;
mod plan;
mod sandbox;
mod sync;
#[cfg(test)]
mod tests;

pub use claude_result::Arm as EvalArm;
pub use output::{EvalSyncSummary, SyncedDataset, SyncedExperiment};

use crate::args::ImportSource;
use crate::transcript_import::ImportTarget;
use crate::wire::SessionRoute;
use crate::{AuthResolveReason, TraceHostServices};
use clap::{Args, ValueEnum};
use claude_result::EvalResult;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;

/// Arguments for `bt trace eval`.
#[derive(Debug, Clone, Args)]
#[command(trailing_var_arg = true)]
pub struct EvalArgs {
    /// Coding agent whose eval suite to run and sync.
    #[arg(value_enum)]
    pub source: EvalSource,
    /// Sync an existing result instead of running the suite: an
    /// `aggregate-result.json`, a `--json` result file, or a results directory.
    /// Agent traces are imported only if the suite ran with `--keep-temp`.
    #[arg(long, value_name = "PATH")]
    pub from: Option<PathBuf>,
    /// Experiment name prefix (default: the plugin name).
    #[arg(long, value_name = "PREFIX")]
    pub experiment_prefix: Option<String>,
    /// Dataset that receives one record per case (default:
    /// `claude-plugin-eval · <plugin>`).
    #[arg(long, value_name = "NAME", conflicts_with = "no_dataset")]
    pub dataset: Option<String>,
    /// Do not sync cases to a dataset.
    #[arg(long)]
    pub no_dataset: bool,
    /// Experiment the with-plugin experiment is compared to (default: this
    /// run's no-plugin baseline experiment).
    #[arg(long, value_name = "NAME")]
    pub base_experiment: Option<String>,
    /// JSON object merged into each experiment's metadata and each imported
    /// agent trace's root span metadata.
    #[arg(long, env = "BRAINTRUST_ADDITIONAL_METADATA")]
    pub additional_metadata: Option<String>,
    /// Tag applied to each experiment row and imported agent trace. May be
    /// repeated or comma-separated.
    #[arg(long = "tag", env = "BRAINTRUST_TAGS", value_delimiter = ',')]
    pub tags: Vec<String>,
    /// Socket path override for the daemon that imports agent traces.
    #[arg(long)]
    pub socket: Option<PathBuf>,
    /// Fail instead of spawning a daemon if none is running.
    #[arg(long)]
    pub no_spawn: bool,
    /// Arguments forwarded to the agent's eval runner, such as the plugin
    /// directory and `--runs` for `claude plugin eval`.
    #[arg(allow_hyphen_values = true)]
    pub eval_args: Vec<OsString>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum EvalSource {
    /// Runs `claude plugin eval`, which scores a plugin by running each case
    /// with and without it.
    #[value(name = "claude", alias = "claude-code")]
    Claude,
}

impl EvalArgs {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        if self.from.is_some() && !self.eval_args.is_empty() {
            anyhow::bail!(
                "--from syncs an existing result; do not pass claude plugin eval arguments"
            );
        }
        Ok(())
    }

    fn plan_options(&self, route: &SessionRoute) -> plan::PlanOptions {
        plan::PlanOptions {
            experiment_prefix: self.experiment_prefix.clone(),
            dataset_name: self.dataset.clone(),
            no_dataset: self.no_dataset,
            base_experiment: self.base_experiment.clone(),
            tags: route.tags.iter().cloned().collect(),
            additional_metadata: match &route.additional_metadata {
                Some(serde_json::Value::Object(map)) => Some(map.clone()),
                _ => None,
            },
        }
    }
}

impl EvalSource {
    /// The translator for the agent's native session transcripts.
    fn transcript_source(self) -> ImportSource {
        match self {
            Self::Claude => ImportSource::Claude,
        }
    }
}

/// The resolved Braintrust destination for an eval sync. The import route
/// carries the project, credentials selection, tags, and metadata.
pub(crate) struct EvalTarget {
    /// Resolves the route's credentials when syncing starts, which may be long
    /// after a suite was launched.
    pub services: Arc<dyn TraceHostServices>,
    pub import: ImportTarget,
}

impl EvalTarget {
    async fn sync_target(self, source: EvalSource) -> anyhow::Result<sync::SyncTarget> {
        let lease = self
            .services
            .resolve_auth(&self.import.route.auth, AuthResolveReason::Initial)
            .await?;
        Ok(sync::SyncTarget {
            auth: lease.auth,
            project: sync::ProjectSelection::from_destination(
                self.import.route.destination.as_ref(),
            )?,
            import: self.import,
            transcript_source: source.transcript_source(),
        })
    }
}

/// The outcome of `bt trace eval`.
pub(crate) struct EvalOutcome {
    pub summary: Option<EvalSyncSummary>,
    /// The eval runner's exit status, for runs this command launched.
    pub status: Option<std::process::ExitStatus>,
}

impl EvalArgs {
    /// Whether this invocation produces a result to sync. Authoring and help
    /// invocations run without a Braintrust destination.
    pub(crate) fn syncs(&self) -> bool {
        self.from.is_some() || launch::runs_suite(&self.eval_args)
    }
}

/// Run an eval invocation that produces nothing to sync, such as `--help`.
pub(crate) async fn run_unsynced(args: EvalArgs) -> anyhow::Result<std::process::ExitStatus> {
    let invocation = match args.source {
        EvalSource::Claude => {
            launch::EvalInvocation::new(args.eval_args, launch::default_output_dir)
        }
    };
    launch::run(&invocation).await
}

/// Run or read an eval suite and sync it. Arguments are validated by the
/// caller before it resolves credentials.
pub(crate) async fn run_eval(args: EvalArgs, target: EvalTarget) -> anyhow::Result<EvalOutcome> {
    let options = args.plan_options(&target.import.route);
    if let Some(from) = &args.from {
        let document = EvalResult::read(from)?;
        let sync_target = target.sync_target(args.source).await?;
        let summary = sync_document(args.source, &document, &options, sync_target).await?;
        return Ok(EvalOutcome {
            summary: Some(summary),
            status: None,
        });
    }

    let invocation = match args.source {
        EvalSource::Claude => {
            launch::EvalInvocation::new(args.eval_args, launch::default_output_dir)
        }
    };
    let previous = invocation
        .result_file
        .as_deref()
        .and_then(launch::result_stamp);
    let status = launch::run(&invocation).await?;
    let Some(result_file) = invocation.result_file.as_deref() else {
        return Ok(EvalOutcome {
            summary: None,
            status: Some(status),
        });
    };
    let written = launch::result_stamp(result_file);
    if written.is_none() || written == previous {
        if status.success() {
            anyhow::bail!(
                "claude plugin eval wrote no new result at {}",
                result_file.display()
            );
        }
        return Ok(EvalOutcome {
            summary: None,
            status: Some(status),
        });
    }
    let document = EvalResult::read(result_file)?;
    let mut synced = match target.sync_target(args.source).await {
        Ok(sync_target) => sync_document(args.source, &document, &options, sync_target).await,
        Err(error) => Err(error),
    };
    if invocation.owns_sandboxes {
        clean_up_sandboxes(&document, &mut synced);
    }
    Ok(EvalOutcome {
        summary: Some(synced?),
        status: Some(status),
    })
}

async fn sync_document(
    source: EvalSource,
    (result, file, bytes): &(EvalResult, PathBuf, Vec<u8>),
    options: &plan::PlanOptions,
    target: sync::SyncTarget,
) -> anyhow::Result<EvalSyncSummary> {
    let plan = plan::SyncPlan::new(result, options, bytes);
    let artifacts = match source {
        EvalSource::Claude => plan.artifacts(sandbox::run_artifacts),
    };
    sync::sync_result(&plan, &artifacts, file, target).await
}

/// Delete the sandboxes kept only so their transcripts could be imported.
/// Sandboxes whose transcripts were not imported, including every sandbox
/// when the sync failed, are kept so `--from` can retry them.
fn clean_up_sandboxes(
    (result, file, _): &(EvalResult, PathBuf, Vec<u8>),
    synced: &mut anyhow::Result<EvalSyncSummary>,
) {
    let (keep, remove): (Vec<_>, Vec<_>) =
        sandbox::sandboxes(result)
            .into_iter()
            .partition(|sandbox| match synced {
                Ok(summary) => summary
                    .failed_transcripts
                    .iter()
                    .any(|transcript| transcript.starts_with(sandbox.root())),
                Err(_) => true,
            });
    for error in sandbox::remove_all(&remove) {
        tracing::warn!(%error, "could not delete a claude plugin eval sandbox");
        eprintln!("warning: {error:#}");
    }
    let kept = keep
        .iter()
        .filter(|sandbox| sandbox.root().exists())
        .count();
    if kept == 0 {
        return;
    }
    let warning = format!(
        "kept {kept} run sandbox(es) whose agent traces were not imported; retry with `bt trace eval claude --from {}`",
        file.display()
    );
    match synced {
        Ok(summary) => summary.warnings.push(warning),
        Err(_) => eprintln!("warning: {warning}"),
    }
}
