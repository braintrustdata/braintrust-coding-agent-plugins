//! Deterministic Braintrust objects for one `claude plugin eval` result.
//!
//! Like Braintrust's Harbor integration, a suite run becomes a managed
//! dataset with one record per case, and one experiment row per agent run.
//! Each ablation arm is its own experiment, so the no-plugin baseline is the
//! with-plugin experiment's comparison base and Braintrust shows the delta.
//! Every identifier derives from the result document, so syncing the same
//! result again replaces the same rows instead of duplicating them.

use super::claude_result::{
    Arm, Case, EvalResult, GraderDefinition, Run, SuiteAggregates, SuitePlugin,
};
use crate::ids::SEP;
use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;

/// Root span name of every experiment row, matching Braintrust evals.
const ROOT_SPAN_NAME: &str = "eval";
/// Score holding a run's weighted grader score, as Claude Code computes it.
pub(crate) const RUN_SCORE: &str = "run_score";
/// Metadata key that namespaces everything this integration records.
const METADATA_KEY: &str = "claude_plugin_eval";
const DEFAULT_PREFIX: &str = "claude-plugin-eval";

/// User choices that shape the synced objects.
#[derive(Debug, Clone, Default)]
pub(crate) struct PlanOptions {
    pub experiment_prefix: Option<String>,
    /// `None` uses the default dataset name.
    pub dataset_name: Option<String>,
    pub no_dataset: bool,
    pub base_experiment: Option<String>,
    pub tags: Vec<String>,
    /// Merged into each experiment's metadata.
    pub additional_metadata: Option<Map<String, Value>>,
}

/// What was found on disk for one run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunArtifacts {
    pub session_id: Option<String>,
    pub final_message: Option<String>,
    /// The native transcript to import as the run's agent trace, or why the
    /// trace is unavailable.
    pub transcript: Result<PathBuf, TraceUnavailable>,
}

impl RunArtifacts {
    pub fn unavailable(reason: TraceUnavailable) -> Self {
        Self {
            session_id: None,
            final_message: None,
            transcript: Err(reason),
        }
    }
}

/// Why a run's agent trace cannot be imported.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TraceUnavailable {
    /// The sandbox is gone: the suite ran without `--keep-temp`, or an
    /// earlier sync already imported the trace and deleted it.
    SandboxDeleted,
    /// The sandbox exists, but its trace cannot be read.
    Unreadable(String),
}

impl TraceUnavailable {
    /// The reason to record on the run's row. A deleted sandbox records
    /// nothing, so a re-sync never marks a trace an earlier sync imported.
    fn recorded(&self) -> Option<&str> {
        match self {
            Self::SandboxDeleted => None,
            Self::Unreadable(reason) => Some(reason),
        }
    }
}

impl std::fmt::Display for TraceUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SandboxDeleted => f.write_str(
                "the run's sandbox no longer exists; rerun with --keep-temp to import agent traces",
            ),
            Self::Unreadable(reason) => f.write_str(reason),
        }
    }
}

/// The identity of one result document's sync.
#[derive(Debug, Clone)]
pub(crate) struct SyncPlan<'a> {
    pub result: &'a EvalResult,
    pub options: &'a PlanOptions,
    /// A stable id of the suite run, shared by everything it syncs.
    pub run_key: String,
}

impl<'a> SyncPlan<'a> {
    pub fn new(result: &'a EvalResult, options: &'a PlanOptions, document: &[u8]) -> Self {
        let identity = match (
            result
                .suite
                .as_ref()
                .and_then(|suite| suite.root.as_deref()),
            result.started_at.as_deref(),
        ) {
            (Some(root), Some(started_at)) => format!("{root}{SEP}{started_at}"),
            // Without its identity fields, the document's bytes identify it.
            _ => String::from_utf8_lossy(document).into_owned(),
        };
        Self {
            result,
            options,
            run_key: crate::ids::span_id(DEFAULT_PREFIX, &identity),
        }
    }

    fn plugin_name(&self) -> &str {
        self.result.plugin_name().unwrap_or(DEFAULT_PREFIX)
    }

    pub fn dataset_name(&self) -> Option<String> {
        if self.options.no_dataset {
            return None;
        }
        Some(
            self.options
                .dataset_name
                .clone()
                .unwrap_or_else(|| format!("{DEFAULT_PREFIX} · {}", self.plugin_name())),
        )
    }

    pub fn experiment_name(&self, arm: Arm) -> String {
        let prefix = self
            .options
            .experiment_prefix
            .as_deref()
            .unwrap_or_else(|| self.plugin_name());
        format!(
            "{prefix} · {} · {} · {}",
            arm.label(),
            self.result.model_override().unwrap_or("default"),
            &self.run_key[..8]
        )
    }

    /// The comparison base for an arm's experiment.
    pub fn base_experiment(&self, arm: Arm) -> Option<String> {
        match arm {
            Arm::WithPlugin => self.options.base_experiment.clone().or_else(|| {
                self.result
                    .has_arm(Arm::Baseline)
                    .then(|| self.experiment_name(Arm::Baseline))
            }),
            Arm::Baseline => None,
        }
    }

    /// Arms in registration order: a baseline exists before it is a base.
    pub fn arms(&self) -> Vec<Arm> {
        [Arm::Baseline, Arm::WithPlugin]
            .into_iter()
            .filter(|arm| self.result.has_arm(*arm))
            .collect()
    }

    pub fn dataset_metadata(&self) -> anyhow::Result<Map<String, Value>> {
        to_object(&Namespaced {
            claude_plugin_eval: DatasetMetadata {
                plugin: self.plugin_name(),
                schema_version: 1,
            },
        })
    }

    pub fn experiment_metadata(&self, arm: Arm) -> anyhow::Result<Map<String, Value>> {
        let result = self.result;
        let suite = result.suite.as_ref();
        let metadata = ExperimentMetadata {
            run_id: &self.run_key,
            arm,
            started_at: result.started_at.as_deref(),
            claude_version: result.claude_version.as_deref(),
            plugin: result.plugin(),
            ablation: suite.and_then(|suite| suite.ablation.as_deref()),
            model: result.model_override(),
            judge_model: suite.and_then(|suite| suite.judge_model.as_deref()),
            threshold: result.threshold(),
            partial: result.partial,
            partial_reason: result.partial_reason.as_deref(),
            cost_usd: result.cost_usd,
            duration_seconds: result.duration_seconds,
            aggregates: result.aggregates.as_ref(),
        };
        let mut map = self.options.additional_metadata.clone().unwrap_or_default();
        map.insert(METADATA_KEY.into(), serde_json::to_value(metadata)?);
        Ok(map)
    }

    fn case_record_id(&self, case: &Case) -> String {
        crate::ids::span_id(
            &format!("{DEFAULT_PREFIX}:dataset:{}", self.plugin_name()),
            case.key(),
        )
    }

    /// One dataset record per case. Re-syncing upserts the same records.
    pub fn dataset_rows(&self, dataset_id: &str) -> anyhow::Result<Vec<Value>> {
        let created = chrono::Utc::now().to_rfc3339();
        self.result
            .cases
            .iter()
            .map(|case| {
                serde_json::to_value(DatasetRow {
                    id: self.case_record_id(case),
                    dataset_id,
                    input: CaseInput::of(case),
                    metadata: Namespaced {
                        claude_plugin_eval: CaseMetadata {
                            case: case.name(),
                            case_dir: case.dir.as_deref(),
                            max_turns: case.max_turns,
                            timeout_seconds: case.timeout_seconds,
                            graders: &case.graders,
                        },
                    },
                    created: &created,
                })
                .map_err(Into::into)
            })
            .collect()
    }

    pub fn root_span_id(&self, case: &Case, arm: Arm, index: usize) -> String {
        crate::ids::span_id(
            &format!("{DEFAULT_PREFIX}:{}", self.run_key),
            &format!(
                "run{SEP}{}{SEP}{}{SEP}{index}",
                arm.result_key(),
                case.key()
            ),
        )
    }

    /// One arm's runs with their index in the arm and root span id.
    pub fn arm_runs(
        &self,
        arm: Arm,
    ) -> impl Iterator<Item = (&'a Case, usize, &'a Run, String)> + '_ {
        self.result
            .arm_runs(arm)
            .map(move |(case, index, run)| (case, index, run, self.root_span_id(case, arm, index)))
    }

    /// Every run's root span id with what was found on disk for it.
    pub fn artifacts(&self, find: impl Fn(&Run) -> RunArtifacts) -> BTreeMap<String, RunArtifacts> {
        self.result
            .runs()
            .map(|(case, arm, index, run)| (self.root_span_id(case, arm, index), find(run)))
            .collect()
    }

    /// The experiment rows for one arm: a root `eval` span per run with one
    /// `score` span per grader verdict and one for the run's weighted score.
    pub fn experiment_rows(
        &self,
        arm: Arm,
        experiment_id: &str,
        dataset_id: Option<&str>,
        artifacts: &BTreeMap<String, RunArtifacts>,
    ) -> anyhow::Result<Vec<Value>> {
        let created = chrono::Utc::now().to_rfc3339();
        let mut rows = Vec::new();
        for (case, index, run, root_id) in self.arm_runs(arm) {
            let found = artifacts.get(&root_id);
            let (start, end) = run_times(run);
            let mut metrics = BTreeMap::new();
            if let Some(start) = start {
                metrics.insert("start", start);
            }
            if let Some(end) = end {
                metrics.insert("end", end);
            }
            if let Some(turns) = run.turns {
                metrics.insert("turns", turns as f64);
            }
            let aborted = run.aborted.as_ref().map(|aborted| aborted.describe());
            rows.push(serde_json::to_value(ExperimentRow {
                // A re-sync may lack the sandbox the first sync read the final
                // reply and session from. Merging keeps those stored values.
                is_merge: true,
                ids: SpanIds::root(&root_id),
                experiment_id,
                input: Some(CaseInput::of(case)),
                output: found.and_then(|found| found.final_message.as_deref()),
                error: run.error.as_deref().or(aborted.as_deref()),
                scores: BTreeMap::new(),
                metadata: Some(Namespaced {
                    claude_plugin_eval: RunMetadata {
                        case: case.name(),
                        case_dir: case.dir.as_deref(),
                        run_index: index,
                        passed: run.passed,
                        cost_usd: run.cost_usd,
                        judge_cost_usd: run.judge_cost_usd,
                        skipped_paid_graders: run.skipped_paid_graders,
                        session_id: found.and_then(|found| found.session_id.as_deref()),
                        model: case.model.as_deref().or(self.result.model_override()),
                        agent_trace_unavailable: found
                            .and_then(|found| found.transcript.as_ref().err())
                            .and_then(TraceUnavailable::recorded),
                    },
                }),
                metrics,
                tags: &self.options.tags,
                span_attributes: SpanAttributes {
                    name: ROOT_SPAN_NAME,
                    kind: "eval",
                    purpose: None,
                },
                origin: dataset_id.map(|dataset_id| Origin {
                    object_type: "dataset",
                    object_id: dataset_id,
                    id: self.case_record_id(case),
                }),
                created: &created,
            })?);

            let time = end.or(start);
            let score = |key: &str, name: &str, input, output, value| {
                score_row(ScoreSpan {
                    root_id: &root_id,
                    key,
                    name,
                    input,
                    output,
                    value,
                    time,
                    experiment_id,
                    created: &created,
                })
            };
            if let Some(value) = run.score {
                rows.push(score(
                    RUN_SCORE,
                    RUN_SCORE,
                    None,
                    serde_json::to_value(RunScoreOutput {
                        score: value,
                        passed: run.passed,
                        threshold: self.result.threshold(),
                    })?,
                    value,
                )?);
            }
            for grader in &run.graders {
                let (Some(name), Some(passed)) = (grader.name.as_deref(), grader.passed) else {
                    continue;
                };
                rows.push(score(
                    &format!("grader{SEP}{name}"),
                    name,
                    case.grader(name),
                    serde_json::to_value(grader)?,
                    f64::from(u8::from(passed)),
                )?);
            }
        }
        Ok(rows)
    }
}

/// A `score` span below a run's root, written like Braintrust eval scorers.
struct ScoreSpan<'a> {
    root_id: &'a str,
    /// Distinguishes the span among its root's score spans.
    key: &'a str,
    name: &'a str,
    input: Option<&'a GraderDefinition>,
    output: Value,
    value: f64,
    /// Score spans are instantaneous at the end of the run.
    time: Option<f64>,
    experiment_id: &'a str,
    created: &'a str,
}

fn score_row(span: ScoreSpan<'_>) -> anyhow::Result<Value> {
    let id = crate::ids::span_id(span.root_id, span.key);
    let row = ExperimentRow::<_, _, ()> {
        is_merge: false,
        ids: SpanIds {
            id: &id,
            span_id: &id,
            root_span_id: span.root_id,
            span_parents: vec![span.root_id],
        },
        experiment_id: span.experiment_id,
        input: span.input,
        output: Some(span.output),
        error: None,
        scores: BTreeMap::from([(span.name, span.value)]),
        metadata: None,
        metrics: span
            .time
            .map(|time| BTreeMap::from([("start", time), ("end", time)]))
            .unwrap_or_default(),
        tags: &[],
        span_attributes: SpanAttributes {
            name: span.name,
            kind: "score",
            purpose: Some("scorer"),
        },
        origin: None,
        created: span.created,
    };
    Ok(serde_json::to_value(row)?)
}

/// Epoch seconds for a run's start and end.
fn run_times(run: &Run) -> (Option<f64>, Option<f64>) {
    let start = run
        .started_at
        .as_deref()
        .and_then(|started_at| chrono::DateTime::parse_from_rfc3339(started_at).ok())
        .map(|time| time.timestamp_millis() as f64 / 1000.0);
    let end = start
        .zip(run.duration_seconds)
        .map(|(start, duration)| start + duration.max(0.0));
    (start, end)
}

fn to_object(value: &impl Serialize) -> anyhow::Result<Map<String, Value>> {
    match serde_json::to_value(value)? {
        Value::Object(map) => Ok(map),
        _ => anyhow::bail!("metadata must serialize to an object"),
    }
}

/// Metadata under this integration's key.
#[derive(Serialize)]
struct Namespaced<T> {
    claude_plugin_eval: T,
}

#[derive(Serialize)]
struct DatasetMetadata<'a> {
    plugin: &'a str,
    schema_version: u32,
}

#[derive(Serialize)]
struct ExperimentMetadata<'a> {
    run_id: &'a str,
    arm: Arm,
    #[serde(skip_serializing_if = "Option::is_none")]
    started_at: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    claude_version: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    plugin: Option<&'a SuitePlugin>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ablation: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    judge_model: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    threshold: Option<f64>,
    partial: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    partial_reason: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cost_usd: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_seconds: Option<f64>,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    aggregates: Option<&'a SuiteAggregates>,
}

/// A case's input, shared by its dataset record and experiment rows.
#[derive(Serialize)]
struct CaseInput<'a> {
    case: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt: Option<&'a str>,
}

impl<'a> CaseInput<'a> {
    fn of(case: &'a Case) -> Self {
        Self {
            case: case.name(),
            prompt: case.prompt_markdown.as_deref(),
        }
    }
}

#[derive(Serialize)]
struct RunScoreOutput {
    score: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    passed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    threshold: Option<f64>,
}

#[derive(Serialize)]
struct CaseMetadata<'a> {
    case: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    case_dir: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    max_turns: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timeout_seconds: Option<u64>,
    graders: &'a [GraderDefinition],
}

/// Per-run facts. Suite-wide facts, such as the arm and Claude Code
/// version, are on the experiment.
#[derive(Serialize)]
struct RunMetadata<'a> {
    case: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    case_dir: Option<&'a str>,
    run_index: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    passed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cost_usd: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    judge_cost_usd: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    skipped_paid_graders: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    agent_trace_unavailable: Option<&'a str>,
}

#[derive(Serialize)]
struct SpanAttributes<'a> {
    name: &'a str,
    #[serde(rename = "type")]
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    purpose: Option<&'static str>,
}

#[derive(Serialize)]
struct Origin<'a> {
    object_type: &'static str,
    object_id: &'a str,
    id: String,
}

#[derive(Serialize)]
struct DatasetRow<'a> {
    id: String,
    dataset_id: &'a str,
    input: CaseInput<'a>,
    metadata: Namespaced<CaseMetadata<'a>>,
    created: &'a str,
}

/// A row's identity. Its row id is its span id, so re-syncs replace it.
#[derive(Serialize)]
struct SpanIds<'a> {
    id: &'a str,
    span_id: &'a str,
    root_span_id: &'a str,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    span_parents: Vec<&'a str>,
}

impl<'a> SpanIds<'a> {
    fn root(id: &'a str) -> Self {
        Self {
            id,
            span_id: id,
            root_span_id: id,
            span_parents: Vec::new(),
        }
    }
}

#[derive(Serialize)]
struct ExperimentRow<'a, I: Serialize, O: Serialize, M: Serialize> {
    /// Merge into an existing row, keeping fields this sync omits.
    #[serde(rename = "_is_merge", skip_serializing_if = "std::ops::Not::not")]
    is_merge: bool,
    #[serde(flatten)]
    ids: SpanIds<'a>,
    experiment_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    input: Option<I>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<O>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a str>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    scores: BTreeMap<&'a str, f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata: Option<M>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    metrics: BTreeMap<&'static str, f64>,
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    tags: &'a [String],
    span_attributes: SpanAttributes<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin: Option<Origin<'a>>,
    created: &'a str,
}
