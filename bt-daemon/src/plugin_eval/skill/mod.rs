//! skill-creator eval results.
//!
//! [skill-creator](https://code.claude.com/docs/en/skills#run-evals-with-skill-creator)
//! evals run inside a Claude Code session rather than from a command, so
//! `bt trace eval claude --from` syncs what they leave on disk:
//!
//! - A benchmark iteration directory (or its `benchmark.json`): Claude ran
//!   each eval with and without the skill as subagents. Each run's subagent
//!   transcript is imported below its row.
//! - A description trigger eval: `run_eval.py` or `run_loop.py` output.

mod benchmark;
#[cfg(test)]
mod tests;
mod trigger;
mod workspace;

pub(crate) use benchmark::BenchmarkSync;
pub(crate) use trigger::{TriggerResult, TriggerSync};
pub(crate) use workspace::{Workspace, BENCHMARK_FILE};

/// Metadata key that namespaces everything this integration records.
const METADATA_KEY: &str = "claude_skill_eval";
/// The file `run_loop.py --results-dir` writes its result to.
pub(crate) const TRIGGER_RESULTS_FILE: &str = "results.json";

/// A configuration directory name for display: `with_skill` → `with skill`.
fn display_configuration(configuration: &str) -> String {
    configuration.replace('_', " ")
}
