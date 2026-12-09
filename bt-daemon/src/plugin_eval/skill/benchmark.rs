//! Deterministic Braintrust objects for one skill-creator benchmark iteration.
//!
//! Like a plugin eval, an iteration becomes a dataset with one record per
//! eval, and an experiment per configuration with one row per run. Baseline
//! configurations (`without_skill`, `old_skill`) are the comparison base of
//! the others, so Braintrust shows the skill's effect on every score.

use super::workspace::{is_baseline, BenchmarkRun, Configuration, Eval, EvalId, Workspace};
use super::{display_configuration, METADATA_KEY};
use crate::ids::SEP;
use crate::plugin_eval::plan::PlanOptions;
use crate::plugin_eval::rows::{
    epoch_seconds, namespaced_metadata, score_row, DatasetRow, ExperimentRow, Origin, ScoreSpan,
    SpanAttributes, SpanIds,
};
use crate::plugin_eval::sync::{DatasetSpec, ExperimentSpec, SyncSource};
use crate::transcript_import::{subagent_outcome, SubagentOutcome};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

const DEFAULT_PREFIX: &str = "claude-skill-eval";
/// Score holding a run's share of passed expectations.
pub(crate) const PASS_RATE_SCORE: &str = "pass_rate";

/// A run's executor transcript and how its run ended.
#[derive(Debug, Clone)]
pub(crate) struct RunTrace {
    pub transcript: PathBuf,
    /// `None` when the transcript cannot be read.
    pub outcome: Option<SubagentOutcome>,
}

pub(crate) struct BenchmarkSync<'a> {
    pub workspace: &'a Workspace,
    pub options: &'a PlanOptions,
    /// A stable id of the iteration, shared by everything it syncs.
    pub run_key: String,
    configurations: Vec<String>,
    /// Keyed by run directory.
    traces: BTreeMap<PathBuf, RunTrace>,
}

impl<'a> BenchmarkSync<'a> {
    pub fn new(
        workspace: &'a Workspace,
        options: &'a PlanOptions,
        transcripts: BTreeMap<PathBuf, PathBuf>,
    ) -> Self {
        // Resolve symlinks so every path to the iteration names the same sync.
        let identity = std::fs::canonicalize(&workspace.dir)
            .or_else(|_| std::path::absolute(&workspace.dir))
            .unwrap_or_else(|_| workspace.dir.clone())
            .to_string_lossy()
            .into_owned();
        let traces = transcripts
            .into_iter()
            .map(|(run, transcript)| {
                let outcome = subagent_outcome(&transcript).ok();
                (
                    run,
                    RunTrace {
                        transcript,
                        outcome,
                    },
                )
            })
            .collect();
        Self {
            workspace,
            options,
            run_key: crate::ids::span_id(DEFAULT_PREFIX, &identity),
            configurations: workspace.configurations(),
            traces,
        }
    }

    fn skill_name(&self) -> String {
        self.workspace
            .skill_name()
            .unwrap_or_else(|| DEFAULT_PREFIX.into())
    }

    pub fn experiment_name(&self, configuration: &str) -> String {
        let prefix = self
            .options
            .experiment_prefix
            .clone()
            .unwrap_or_else(|| self.skill_name());
        format!(
            "{prefix} · {} · {} · {}",
            display_configuration(configuration),
            self.workspace.iteration(),
            &self.run_key[..8]
        )
    }

    /// The baseline every other configuration is compared to, preferring the
    /// no-skill run over a previous skill version.
    fn baseline(&self) -> Option<&str> {
        ["without_skill", "old_skill"]
            .into_iter()
            .find(|name| self.configurations.iter().any(|config| config == name))
    }

    pub fn base_experiment(&self, configuration: &str) -> Option<String> {
        if is_baseline(configuration) {
            return None;
        }
        self.options
            .base_experiment
            .clone()
            .or_else(|| self.baseline().map(|base| self.experiment_name(base)))
    }

    fn eval_record_id(&self, eval: &Eval) -> String {
        crate::ids::span_id(
            &format!("{DEFAULT_PREFIX}:dataset:{}", self.skill_name()),
            eval.name(),
        )
    }

    pub fn root_span_id(&self, eval: &Eval, configuration: &str, run: &BenchmarkRun) -> String {
        crate::ids::span_id(
            &format!("{DEFAULT_PREFIX}:{}", self.run_key),
            &format!(
                "run{SEP}{configuration}{SEP}{}{SEP}{}",
                eval.dir_name, run.number
            ),
        )
    }

    fn configuration_runs<'s>(
        &'s self,
        configuration: &'s str,
    ) -> impl Iterator<Item = (&'a Eval, &'a Configuration, &'a BenchmarkRun)> + 's {
        self.workspace
            .runs()
            .filter(move |(_, config, _)| config.name == configuration)
    }

    /// A run directory relative to the iteration, with `/` separators so
    /// metadata reads the same whichever platform synced it.
    fn relative(&self, path: &Path) -> String {
        path.strip_prefix(&self.workspace.dir)
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/")
    }
}

impl SyncSource for BenchmarkSync<'_> {
    type Arm = String;

    fn kind(&self) -> &'static str {
        "skill-creator benchmark"
    }

    fn is_empty(&self) -> bool {
        self.workspace.evals.is_empty()
    }

    fn dataset(&self) -> anyhow::Result<Option<DatasetSpec>> {
        if self.options.no_dataset {
            return Ok(None);
        }
        Ok(Some(DatasetSpec {
            name: self
                .options
                .dataset_name
                .clone()
                .unwrap_or_else(|| format!("{DEFAULT_PREFIX} · {}", self.skill_name())),
            metadata: namespaced_metadata(
                None,
                METADATA_KEY,
                &DatasetMetadata {
                    kind: "benchmark",
                    skill: self.skill_name(),
                    schema_version: 1,
                },
            )?,
        }))
    }

    fn dataset_rows(&self, dataset_id: &str) -> anyhow::Result<Vec<Value>> {
        let created = chrono::Utc::now().to_rfc3339();
        self.workspace
            .evals
            .iter()
            .map(|eval| {
                serde_json::to_value(DatasetRow {
                    id: self.eval_record_id(eval),
                    dataset_id,
                    input: EvalInput::of(eval),
                    expected: None,
                    metadata: Namespaced {
                        claude_skill_eval: EvalRecordMetadata {
                            eval: eval.name(),
                            eval_id: eval.metadata.eval_id.as_ref(),
                            assertions: &eval.metadata.assertions,
                        },
                    },
                    created: &created,
                })
                .map_err(Into::into)
            })
            .collect()
    }

    fn experiments(&self) -> anyhow::Result<Vec<ExperimentSpec<String>>> {
        let benchmark = self.workspace.benchmark.as_ref();
        let metadata = benchmark.map(|benchmark| &benchmark.metadata);
        self.configurations
            .iter()
            .map(|configuration| {
                let experiment = ExperimentMetadata {
                    kind: "benchmark",
                    run_id: &self.run_key,
                    skill: self.skill_name(),
                    iteration: self.workspace.iteration(),
                    configuration,
                    workspace: self.workspace.dir.to_string_lossy(),
                    skill_path: metadata.and_then(|metadata| metadata.skill_path()),
                    executor_model: metadata.and_then(|metadata| metadata.executor_model()),
                    analyzer_model: metadata.and_then(|metadata| metadata.analyzer_model()),
                    timestamp: metadata.and_then(|metadata| metadata.timestamp()),
                    run_summary: benchmark
                        .and_then(|benchmark| benchmark.run_summary.get(configuration)),
                    delta: benchmark
                        .filter(|_| !is_baseline(configuration))
                        .and_then(|benchmark| benchmark.run_summary.get("delta")),
                    notes: benchmark.and_then(|benchmark| benchmark.notes.as_ref()),
                };
                Ok(ExperimentSpec {
                    arm: configuration.clone(),
                    role: configuration.clone(),
                    label: display_configuration(configuration),
                    name: self.experiment_name(configuration),
                    base_experiment: self.base_experiment(configuration),
                    metadata: namespaced_metadata(
                        self.options.additional_metadata.as_ref(),
                        METADATA_KEY,
                        &experiment,
                    )?,
                })
            })
            .collect()
    }

    fn experiment_rows(
        &self,
        configuration: &String,
        experiment_id: &str,
        dataset_id: Option<&str>,
    ) -> anyhow::Result<Vec<Value>> {
        let created = chrono::Utc::now().to_rfc3339();
        let mut rows = Vec::new();
        for (eval, config, run) in self.configuration_runs(configuration) {
            let root_id = self.root_span_id(eval, &config.name, run);
            let trace = self.traces.get(&run.dir);
            let outcome = trace.and_then(|trace| trace.outcome.as_ref());
            let timing = run.timing.as_ref();
            let start = timing
                .and_then(|timing| timing.executor_start.as_deref())
                .and_then(epoch_seconds)
                .or_else(|| outcome?.start_ms.map(|ms| ms as f64 / 1000.0));
            let end = timing
                .and_then(|timing| timing.executor_end.as_deref())
                .and_then(epoch_seconds)
                .or_else(|| {
                    let duration = timing?.duration_seconds()?;
                    Some(start? + duration.max(0.0))
                })
                .or_else(|| outcome?.end_ms.map(|ms| ms as f64 / 1000.0));
            let mut metrics = BTreeMap::new();
            if let Some(start) = start {
                metrics.insert("start", start);
            }
            if let Some(end) = end {
                metrics.insert("end", end);
            }
            let grading = run.grading.as_ref();
            let execution = grading.and_then(|grading| grading.execution_metrics.as_ref());
            rows.push(serde_json::to_value(ExperimentRow {
                // A re-sync may no longer find the transcript the first sync
                // read the final reply from. Merging keeps the stored value.
                is_merge: true,
                ids: SpanIds::root(&root_id),
                experiment_id,
                input: Some(EvalInput::of(eval)),
                output: outcome.and_then(|outcome| outcome.final_message.as_deref()),
                expected: None,
                error: None,
                scores: BTreeMap::new(),
                metadata: Some(Namespaced {
                    claude_skill_eval: RunMetadata {
                        eval: eval.name(),
                        eval_id: eval.metadata.eval_id.as_ref(),
                        eval_dir: &eval.dir_name,
                        configuration: &config.name,
                        run_number: run.number,
                        run_dir: self.relative(&run.dir),
                        graded: run.graded(),
                        summary: grading.and_then(|grading| grading.summary.as_ref()),
                        total_tokens: timing.and_then(|timing| timing.total_tokens),
                        duration_seconds: timing.and_then(|timing| timing.duration_seconds()),
                        total_tool_calls: execution.and_then(|metrics| metrics.total_tool_calls),
                        total_steps: execution.and_then(|metrics| metrics.total_steps),
                        errors_encountered: execution
                            .and_then(|metrics| metrics.errors_encountered),
                        tool_calls: execution.and_then(|metrics| metrics.tool_calls.as_ref()),
                        output_files: &run.output_files,
                        user_notes: grading.and_then(|grading| grading.user_notes_summary.as_ref()),
                        eval_feedback: grading.and_then(|grading| grading.eval_feedback.as_ref()),
                        agent_transcript: trace.map(|trace| trace.transcript.to_string_lossy()),
                    },
                }),
                metrics,
                tags: &self.options.tags,
                span_attributes: SpanAttributes::eval_root(),
                origin: dataset_id
                    .map(|dataset_id| Origin::dataset(dataset_id, self.eval_record_id(eval))),
                created: &created,
            })?);

            let Some(grading) = grading else {
                continue;
            };
            let time = end.or(start);
            let score = |key: &str, name: &str, output: Value, value: f64| {
                score_row(ScoreSpan::<()> {
                    root_id: &root_id,
                    key,
                    name,
                    input: None,
                    output,
                    value,
                    time,
                    experiment_id,
                    created: &created,
                })
            };
            if let Some(pass_rate) = grading.pass_rate() {
                rows.push(score(
                    PASS_RATE_SCORE,
                    PASS_RATE_SCORE,
                    serde_json::to_value(PassRateOutput {
                        pass_rate,
                        summary: grading.summary.as_ref(),
                    })?,
                    pass_rate,
                )?);
            }
            // Keyed by text, so regrading in another order updates each
            // expectation's score. Repeated texts are told apart by occurrence.
            let mut occurrences = HashMap::<&str, usize>::new();
            for expectation in &grading.expectations {
                let (Some(text), Some(passed)) = (expectation.text.as_deref(), expectation.passed)
                else {
                    continue;
                };
                let occurrence = occurrences.entry(text).or_default();
                *occurrence += 1;
                let key = match *occurrence {
                    1 => format!("expectation{SEP}{text}"),
                    nth => format!("expectation{SEP}{text}{SEP}{nth}"),
                };
                rows.push(score(
                    &key,
                    text,
                    serde_json::to_value(expectation)?,
                    f64::from(u8::from(passed)),
                )?);
            }
        }
        Ok(rows)
    }

    fn traces(&self, configuration: &String) -> Vec<(String, PathBuf)> {
        self.configuration_runs(configuration)
            .filter_map(|(eval, config, run)| {
                let trace = self.traces.get(&run.dir)?;
                Some((
                    self.root_span_id(eval, &config.name, run),
                    trace.transcript.clone(),
                ))
            })
            .collect()
    }

    fn warnings(&self) -> Vec<String> {
        let mut warnings = self.workspace.problems.clone();
        let runs = self.workspace.runs().collect::<Vec<_>>();
        let ungraded = runs.iter().filter(|(_, _, run)| !run.graded()).count();
        if ungraded > 0 {
            warnings.push(format!(
                "{ungraded} run(s) have no grading.json, so they have no scores"
            ));
        }
        let untraced = runs
            .iter()
            .filter(|(_, _, run)| !self.traces.contains_key(&run.dir))
            .count();
        if untraced > 0 {
            warnings.push(format!(
                "{untraced} run(s) have no agent trace: no Claude Code subagent transcript was launched with `Save outputs to: <run>/outputs/`"
            ));
        }
        let unreadable = self
            .traces
            .values()
            .filter(|trace| trace.outcome.is_none())
            .count();
        if unreadable > 0 {
            warnings.push(format!(
                "could not read the final reply of {unreadable} run(s) from their agent transcript"
            ));
        }
        warnings
    }
}

#[derive(Serialize)]
struct Namespaced<T> {
    claude_skill_eval: T,
}

#[derive(Serialize)]
struct DatasetMetadata {
    kind: &'static str,
    skill: String,
    schema_version: u32,
}

/// An eval's input, shared by its dataset record and experiment rows.
#[derive(Serialize)]
struct EvalInput<'a> {
    eval: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt: Option<&'a str>,
}

impl<'a> EvalInput<'a> {
    fn of(eval: &'a Eval) -> Self {
        Self {
            eval: eval.name(),
            prompt: eval.metadata.prompt.as_deref(),
        }
    }
}

#[derive(Serialize)]
struct EvalRecordMetadata<'a> {
    eval: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    eval_id: Option<&'a EvalId>,
    #[serde(skip_serializing_if = "<[Value]>::is_empty")]
    assertions: &'a [Value],
}

#[derive(Serialize)]
struct ExperimentMetadata<'a> {
    kind: &'static str,
    run_id: &'a str,
    skill: String,
    iteration: String,
    configuration: &'a str,
    workspace: std::borrow::Cow<'a, str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    skill_path: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    executor_model: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    analyzer_model: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timestamp: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    run_summary: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    delta: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    notes: Option<&'a Value>,
}

/// Per-run facts. Iteration-wide facts are on the experiment.
#[derive(Serialize)]
struct RunMetadata<'a> {
    eval: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    eval_id: Option<&'a EvalId>,
    eval_dir: &'a str,
    configuration: &'a str,
    run_number: u32,
    run_dir: String,
    graded: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<&'a super::workspace::GradingSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_tokens: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_tool_calls: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_steps: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    errors_encountered: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_calls: Option<&'a Value>,
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    output_files: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    user_notes: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    eval_feedback: Option<&'a Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent_transcript: Option<std::borrow::Cow<'a, str>>,
}

#[derive(Serialize)]
struct PassRateOutput<'a> {
    pass_rate: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<&'a super::workspace::GradingSummary>,
}
