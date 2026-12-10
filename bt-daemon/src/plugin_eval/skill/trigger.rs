//! skill-creator description trigger evals.
//!
//! skill-creator's `scripts/run_eval.py` runs each query of an eval set
//! through `claude -p` several times and reports how often the skill
//! triggered. `scripts/run_loop.py` repeats that while Claude rewrites the
//! skill's description, holding out part of the eval set as a test split:
//!
//! ```text
//! run_eval.py stdout       {skill_name, description, results: [query result], summary}
//! run_loop.py results.json {original_description, best_description, ...,
//!                           history: [{iteration, description,
//!                                      train_results, test_results}]}
//! query result             {query, should_trigger, trigger_rate, triggers, runs, pass}
//! ```
//!
//! Each evaluated description becomes an experiment with one row per query.
//! A loop's later iterations use its first, the original description, as
//! their comparison base. The `claude -p` runs are not recorded with their
//! queries, so these experiments carry no agent traces.

use super::{METADATA_KEY, TRIGGER_RESULTS_FILE};
use crate::ids::SEP;
use crate::plugin_eval::plan::PlanOptions;
use crate::plugin_eval::rows::{
    namespaced_metadata, DatasetRow, ExperimentRow, Origin, SpanAttributes, SpanIds,
};
use crate::plugin_eval::sync::{DatasetSpec, ExperimentSpec, SyncSource};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

const DEFAULT_PREFIX: &str = "claude-skill-trigger-eval";
/// Whether the query triggered the skill as often as it should have.
pub(crate) const PASSED_SCORE: &str = "trigger_passed";
/// The share of runs that behaved as expected: the trigger rate for queries
/// that should trigger, and its complement for those that should not.
pub(crate) const ACCURACY_SCORE: &str = "trigger_accuracy";

/// `run_eval.py` output.
#[derive(Debug, Clone, Deserialize)]
struct EvalOutput {
    skill_name: Option<String>,
    description: Option<String>,
    #[serde(default)]
    results: Vec<QueryResult>,
}

/// `run_loop.py` output.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct LoopOutput {
    exit_reason: Option<String>,
    original_description: Option<String>,
    best_description: Option<String>,
    best_score: Option<String>,
    best_train_score: Option<String>,
    best_test_score: Option<String>,
    iterations_run: Option<u64>,
    holdout: Option<f64>,
    train_size: Option<u64>,
    test_size: Option<u64>,
    #[serde(default)]
    history: Vec<LoopIteration>,
}

#[derive(Debug, Clone, Deserialize)]
struct LoopIteration {
    iteration: Option<u64>,
    description: Option<String>,
    #[serde(default)]
    train_results: Vec<QueryResult>,
    /// `null` when the loop ran without a holdout.
    #[serde(default)]
    test_results: Option<Vec<QueryResult>>,
}

/// One query's trigger result; logged as its row's output.
#[derive(Debug, Clone, Deserialize)]
struct QueryResult {
    query: Option<String>,
    should_trigger: Option<bool>,
    trigger_rate: Option<f64>,
    triggers: Option<u64>,
    runs: Option<u64>,
    pass: Option<bool>,
}

/// Which part of a loop's eval set a query was in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Split {
    Train,
    Test,
}

#[derive(Debug, Clone)]
struct EvaluatedQuery {
    split: Option<Split>,
    result: QueryResult,
}

impl EvaluatedQuery {
    fn query(&self) -> &str {
        self.result.query.as_deref().unwrap_or_default()
    }
}

/// One description and its queries' results.
#[derive(Debug, Clone)]
struct Iteration {
    /// One-based; `None` for a single `run_eval.py` result.
    number: Option<u64>,
    description: Option<String>,
    queries: Vec<EvaluatedQuery>,
}

/// A trigger eval result: one description, or a loop's iterations.
#[derive(Debug, Clone)]
pub(crate) struct TriggerResult {
    skill_name: Option<String>,
    iterations: Vec<Iteration>,
    summary: Option<LoopOutput>,
    /// Queries dropped because they have no text to identify them.
    skipped_queries: usize,
}

/// Which trigger eval output a document is.
#[derive(Deserialize)]
struct Probe {
    history: Option<serde::de::IgnoredAny>,
}

impl TriggerResult {
    /// The skill, as `run_eval.py` names it. `run_loop.py` does not.
    pub fn skill_name(&self) -> Option<&str> {
        self.skill_name.as_deref().filter(|name| !name.is_empty())
    }

    /// Read `run_eval.py` or `run_loop.py` output, or the `results.json` in
    /// a `run_loop.py --results-dir` directory, with the file it came from
    /// and its bytes.
    pub fn read(path: &Path) -> anyhow::Result<(Self, PathBuf, Vec<u8>)> {
        let file = if path.is_dir() {
            path.join(TRIGGER_RESULTS_FILE)
        } else {
            path.to_path_buf()
        };
        let bytes = std::fs::read(&file)
            .map_err(|error| anyhow::anyhow!("could not read {}: {error}", file.display()))?;
        Ok((Self::parse(&bytes, &file)?, file, bytes))
    }

    pub fn parse(bytes: &[u8], path: &Path) -> anyhow::Result<Self> {
        let invalid = |error: serde_json::Error| {
            anyhow::anyhow!(
                "{} is not a skill-creator trigger eval result: {error}",
                path.display()
            )
        };
        let probe: Probe = serde_json::from_slice(bytes).map_err(invalid)?;
        let mut result = if probe.history.is_some() {
            let output: LoopOutput = serde_json::from_slice(bytes).map_err(invalid)?;
            let iterations = output
                .history
                .iter()
                .enumerate()
                .map(|(index, iteration)| Iteration {
                    number: Some(iteration.iteration.unwrap_or(index as u64 + 1)),
                    description: iteration.description.clone(),
                    queries: tagged(&iteration.train_results, Split::Train)
                        .chain(tagged(
                            iteration.test_results.as_deref().unwrap_or_default(),
                            Split::Test,
                        ))
                        .collect(),
                })
                .collect();
            Self {
                skill_name: None,
                iterations,
                summary: Some(output),
                skipped_queries: 0,
            }
        } else {
            let output: EvalOutput = serde_json::from_slice(bytes).map_err(invalid)?;
            Self {
                skill_name: output.skill_name,
                iterations: vec![Iteration {
                    number: None,
                    description: output.description,
                    queries: output
                        .results
                        .into_iter()
                        .map(|result| EvaluatedQuery {
                            split: None,
                            result,
                        })
                        .collect(),
                }],
                summary: None,
                skipped_queries: 0,
            }
        };
        for iteration in &mut result.iterations {
            let total = iteration.queries.len();
            iteration.queries.retain(|query| !query.query().is_empty());
            result.skipped_queries += total - iteration.queries.len();
            let mut seen = HashSet::new();
            if let Some(query) = iteration
                .queries
                .iter()
                .find(|query| !seen.insert(query.query()))
            {
                anyhow::bail!(
                    "{} evaluates the query {:?} more than once in one iteration",
                    path.display(),
                    query.query()
                );
            }
        }
        Ok(result)
    }
}

fn tagged(results: &[QueryResult], split: Split) -> impl Iterator<Item = EvaluatedQuery> + '_ {
    results.iter().map(move |result| EvaluatedQuery {
        split: Some(split),
        result: result.clone(),
    })
}

pub(crate) struct TriggerSync<'a> {
    pub result: &'a TriggerResult,
    pub options: &'a PlanOptions,
    /// A stable id of the result, shared by everything it syncs.
    pub run_key: String,
}

impl<'a> TriggerSync<'a> {
    /// The result has no timestamp, so its bytes identify it.
    pub fn new(result: &'a TriggerResult, options: &'a PlanOptions, document: &[u8]) -> Self {
        Self {
            result,
            options,
            run_key: crate::ids::span_id(DEFAULT_PREFIX, &String::from_utf8_lossy(document)),
        }
    }

    /// The skill the result is for: as it names itself, else as the
    /// experiment prefix names it. `run_loop.py` results do not name theirs.
    fn skill_name(&self) -> Option<&str> {
        self.result
            .skill_name()
            .or(self.options.experiment_prefix.as_deref())
    }

    /// Queries are matched to dataset records within one dataset, so
    /// different skills' identical queries keep their own expectations.
    fn dataset_name(&self) -> String {
        self.options.dataset_name.clone().unwrap_or_else(|| {
            format!(
                "{DEFAULT_PREFIX} · {}",
                self.skill_name().unwrap_or("unnamed skill")
            )
        })
    }

    fn iteration(&self, index: usize) -> &'a Iteration {
        &self.result.iterations[index]
    }

    fn role(iteration: &Iteration) -> String {
        match iteration.number {
            Some(number) => format!("iteration-{number}"),
            None => "trigger".into(),
        }
    }

    pub fn experiment_name(&self, index: usize) -> String {
        let prefix = self
            .options
            .experiment_prefix
            .as_deref()
            .or(self.result.skill_name())
            .unwrap_or(DEFAULT_PREFIX);
        let key = &self.run_key[..8];
        match self.iteration(index).number {
            Some(number) => format!("{prefix} · trigger · iteration {number} · {key}"),
            None => format!("{prefix} · trigger · {key}"),
        }
    }

    /// An explicit `--base-experiment`, else a loop's original description.
    pub fn base_experiment(&self, index: usize) -> Option<String> {
        self.options
            .base_experiment
            .clone()
            .or_else(|| (index > 0).then(|| self.experiment_name(0)))
    }

    fn record_id(&self, query: &str) -> String {
        crate::ids::span_id(
            &format!("{DEFAULT_PREFIX}:dataset:{}", self.dataset_name()),
            query,
        )
    }

    pub fn root_span_id(&self, index: usize, query: &str) -> String {
        crate::ids::span_id(
            &format!("{DEFAULT_PREFIX}:{}", self.run_key),
            &format!("query{SEP}{index}{SEP}{query}"),
        )
    }

    /// Each query once, as first evaluated, for the dataset.
    fn distinct_queries(&self) -> Vec<&'a EvaluatedQuery> {
        let mut seen = HashSet::new();
        self.result
            .iterations
            .iter()
            .flat_map(|iteration| &iteration.queries)
            .filter(|query| seen.insert(query.query()))
            .collect()
    }
}

impl SyncSource for TriggerSync<'_> {
    type Arm = usize;

    fn kind(&self) -> &'static str {
        "skill-creator trigger eval"
    }

    fn is_empty(&self) -> bool {
        self.result
            .iterations
            .iter()
            .all(|iteration| iteration.queries.is_empty())
    }

    fn dataset(&self) -> anyhow::Result<Option<DatasetSpec>> {
        if self.options.no_dataset {
            return Ok(None);
        }
        Ok(Some(DatasetSpec {
            name: self.dataset_name(),
            metadata: namespaced_metadata(
                None,
                METADATA_KEY,
                &DatasetMetadata {
                    kind: "trigger",
                    skill: self.skill_name(),
                    schema_version: 1,
                },
            )?,
        }))
    }

    fn dataset_rows(&self, dataset_id: &str) -> anyhow::Result<Vec<Value>> {
        let created = chrono::Utc::now().to_rfc3339();
        self.distinct_queries()
            .into_iter()
            .map(|query| {
                serde_json::to_value(DatasetRow {
                    id: self.record_id(query.query()),
                    dataset_id,
                    input: QueryInput {
                        query: query.query(),
                    },
                    expected: query.result.should_trigger,
                    metadata: Namespaced {
                        claude_skill_eval: RecordMetadata { kind: "trigger" },
                    },
                    created: &created,
                })
                .map_err(Into::into)
            })
            .collect()
    }

    fn experiments(&self) -> anyhow::Result<Vec<ExperimentSpec<usize>>> {
        let summary = self.result.summary.as_ref();
        (0..self.result.iterations.len())
            .map(|index| {
                let iteration = self.iteration(index);
                let metadata = ExperimentMetadata {
                    kind: "trigger",
                    run_id: &self.run_key,
                    skill: self.result.skill_name(),
                    iteration: iteration.number,
                    description: iteration.description.as_deref(),
                    original: index == 0 && summary.is_some(),
                    best: summary.is_some_and(|summary| {
                        summary.best_description.is_some()
                            && summary.best_description == iteration.description
                    }),
                    summary: summary.map(LoopSummary::of),
                };
                Ok(ExperimentSpec {
                    arm: index,
                    role: Self::role(iteration),
                    label: Self::role(iteration).replace('-', " "),
                    name: self.experiment_name(index),
                    base_experiment: self.base_experiment(index),
                    metadata: namespaced_metadata(
                        self.options.additional_metadata.as_ref(),
                        METADATA_KEY,
                        &metadata,
                    )?,
                })
            })
            .collect()
    }

    fn experiment_rows(
        &self,
        index: &usize,
        experiment_id: &str,
        dataset_id: Option<&str>,
    ) -> anyhow::Result<Vec<Value>> {
        let created = chrono::Utc::now().to_rfc3339();
        self.iteration(*index)
            .queries
            .iter()
            .map(|query| {
                let root_id = self.root_span_id(*index, query.query());
                let result = &query.result;
                let mut scores = BTreeMap::new();
                if let Some(pass) = result.pass {
                    scores.insert(PASSED_SCORE, f64::from(u8::from(pass)));
                }
                if let (Some(should), Some(rate)) = (result.should_trigger, result.trigger_rate) {
                    scores.insert(ACCURACY_SCORE, if should { rate } else { 1.0 - rate });
                }
                serde_json::to_value(ExperimentRow {
                    is_merge: false,
                    ids: SpanIds::root(&root_id),
                    experiment_id,
                    input: Some(QueryInput {
                        query: query.query(),
                    }),
                    output: Some(QueryOutput {
                        // A pass means the query triggered as it should have.
                        triggered: result
                            .should_trigger
                            .zip(result.pass)
                            .map(|(should, pass)| should == pass),
                        trigger_rate: result.trigger_rate,
                        triggers: result.triggers,
                        runs: result.runs,
                    }),
                    expected: result.should_trigger,
                    error: None,
                    scores,
                    metadata: Some(Namespaced {
                        claude_skill_eval: QueryMetadata {
                            should_trigger: result.should_trigger,
                            split: query.split,
                        },
                    }),
                    metrics: BTreeMap::new(),
                    tags: &self.options.tags,
                    span_attributes: SpanAttributes::eval_root(),
                    origin: dataset_id.map(|dataset_id| {
                        Origin::dataset(dataset_id, self.record_id(query.query()))
                    }),
                    created: &created,
                })
                .map_err(Into::into)
            })
            .collect()
    }

    fn traces(&self, _index: &usize) -> Vec<(String, PathBuf)> {
        Vec::new()
    }

    fn warnings(&self) -> Vec<String> {
        let mut warnings = Vec::new();
        if self.result.skipped_queries > 0 {
            warnings.push(format!(
                "skipped {} query result(s) without query text",
                self.result.skipped_queries
            ));
        }
        if self.result.skill_name().is_none() && self.options.experiment_prefix.is_none() {
            warnings.push(
                "run_loop.py results do not name their skill; pass --experiment-prefix <SKILL> to name the experiments".into(),
            );
        }
        warnings
    }
}

#[derive(Serialize)]
struct Namespaced<T> {
    claude_skill_eval: T,
}

#[derive(Serialize)]
struct DatasetMetadata<'a> {
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    skill: Option<&'a str>,
    schema_version: u32,
}

#[derive(Serialize)]
struct RecordMetadata {
    kind: &'static str,
}

#[derive(Serialize)]
struct QueryInput<'a> {
    query: &'a str,
}

#[derive(Serialize)]
struct QueryOutput {
    #[serde(skip_serializing_if = "Option::is_none")]
    triggered: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    trigger_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    triggers: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    runs: Option<u64>,
}

#[derive(Serialize)]
struct QueryMetadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    should_trigger: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    split: Option<Split>,
}

#[derive(Serialize)]
struct ExperimentMetadata<'a> {
    kind: &'static str,
    run_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    skill: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    iteration: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<&'a str>,
    /// Whether this is a loop's starting description.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    original: bool,
    /// Whether the loop chose this description.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    best: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    summary: Option<LoopSummary<'a>>,
}

/// A loop's outcome, recorded on each of its experiments.
#[derive(Serialize)]
struct LoopSummary<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    exit_reason: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    original_description: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    best_description: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    best_score: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    best_train_score: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    best_test_score: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    iterations_run: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    holdout: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    train_size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    test_size: Option<u64>,
}

impl<'a> LoopSummary<'a> {
    fn of(output: &'a LoopOutput) -> Self {
        Self {
            exit_reason: output.exit_reason.as_deref(),
            original_description: output.original_description.as_deref(),
            best_description: output.best_description.as_deref(),
            best_score: output.best_score.as_deref(),
            best_train_score: output.best_train_score.as_deref(),
            best_test_score: output.best_test_score.as_deref(),
            iterations_run: output.iterations_run,
            holdout: output.holdout,
            train_size: output.train_size,
            test_size: output.test_size,
        }
    }
}
