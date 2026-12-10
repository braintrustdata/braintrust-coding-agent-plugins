//! One iteration of a skill-creator benchmark workspace.
//!
//! [skill-creator](https://code.claude.com/docs/en/skills#run-evals-with-skill-creator)
//! has Claude run each eval case as subagents in the user's session, with the
//! skill and without it (or with its previous version), grade each run, and
//! write the results to a workspace:
//!
//! ```text
//! <skill>-workspace/iteration-<n>/
//! ├── benchmark.json              aggregate_benchmark.py output, optional
//! └── <eval>/                     eval-<id> or a descriptive name
//!     ├── eval_metadata.json      eval_id, eval_name, prompt, assertions
//!     └── <configuration>/        with_skill, without_skill, old_skill, ...
//!         └── run-<k>/            one per run; or the run's files directly
//!             ├── grading.json    expectations [{text, passed, evidence}], summary
//!             ├── timing.json     total_tokens, duration_ms, executor_start/end
//!             └── outputs/        files the run produced
//! ```
//!
//! Claude writes every file by following the skill's instructions, so the
//! layout varies and every field is optional. Only the fields the sync reads
//! are modeled.

use crate::transcript_import::{self, SubagentLaunch};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashSet};
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime};

/// The aggregate file skill-creator writes in an iteration directory.
pub(crate) const BENCHMARK_FILE: &str = "benchmark.json";
const EVAL_METADATA_FILE: &str = "eval_metadata.json";
const GRADING_FILE: &str = "grading.json";
const TIMING_FILE: &str = "timing.json";
const OUTPUTS_DIR: &str = "outputs";
/// Directories in an eval directory that hold files, not configurations.
const NON_CONFIGURATION_DIRS: [&str; 3] = [OUTPUTS_DIR, "inputs", "files"];
/// Output file names recorded per run.
const MAX_OUTPUT_FILES: usize = 100;
/// The line of skill-creator's executor prompt that names a run's outputs.
const OUTPUTS_PROMPT_PREFIX: &str = "Save outputs to:";
/// How long before a run's files a matching subagent transcript may start.
const TRANSCRIPT_LOOKBACK: Duration = Duration::from_secs(24 * 60 * 60);

/// A benchmark iteration and every run found in it.
#[derive(Debug, Clone)]
pub(crate) struct Workspace {
    /// The iteration directory.
    pub dir: PathBuf,
    pub benchmark: Option<BenchmarkFile>,
    pub evals: Vec<Eval>,
    /// Files that exist but could not be read, with why.
    pub problems: Vec<String>,
}

/// One eval case of an iteration.
#[derive(Debug, Clone)]
pub(crate) struct Eval {
    /// The eval's directory name, unique within the iteration.
    pub dir_name: String,
    pub metadata: EvalMetadata,
    pub configurations: Vec<Configuration>,
}

impl Eval {
    /// The eval's stable identity across iterations: its name, which
    /// skill-creator also uses for its directory.
    pub fn name(&self) -> &str {
        self.metadata
            .eval_name
            .as_deref()
            .filter(|name| !name.is_empty())
            .unwrap_or(&self.dir_name)
    }
}

/// One configuration's runs of an eval, such as `with_skill`.
#[derive(Debug, Clone)]
pub(crate) struct Configuration {
    pub name: String,
    pub runs: Vec<BenchmarkRun>,
}

#[derive(Debug, Clone)]
pub(crate) struct BenchmarkRun {
    /// One-based, from `run-<k>`; 1 when the run's files sit directly in its
    /// configuration directory.
    pub number: u32,
    pub dir: PathBuf,
    pub grading: Option<Grading>,
    pub timing: Option<Timing>,
    /// Files in `outputs/`, relative to it.
    pub output_files: Vec<String>,
}

/// `eval_metadata.json`.
#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct EvalMetadata {
    pub eval_id: Option<EvalId>,
    pub eval_name: Option<String>,
    pub prompt: Option<String>,
    /// Claude writes assertions by hand, usually as strings; they are
    /// recorded verbatim.
    #[serde(default)]
    pub assertions: Vec<Value>,
}

/// skill-creator numbers evals, but Claude may also name them.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub(crate) enum EvalId {
    Number(u64),
    Text(String),
}

/// `grading.json`, written by the grader agent.
#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct Grading {
    #[serde(default)]
    pub expectations: Vec<Expectation>,
    pub summary: Option<GradingSummary>,
    pub execution_metrics: Option<ExecutionMetrics>,
    pub timing: Option<Timing>,
    /// Free-form notes the executor flagged; recorded verbatim.
    pub user_notes_summary: Option<Value>,
    /// Free-form critique of the assertions; recorded verbatim.
    pub eval_feedback: Option<Value>,
}

impl Grading {
    /// The run's share of passed expectations, as the grader summarized it or
    /// counted from its verdicts.
    pub fn pass_rate(&self) -> Option<f64> {
        if let Some(rate) = self.summary.as_ref().and_then(|summary| summary.pass_rate) {
            return Some(rate);
        }
        let verdicts = self
            .expectations
            .iter()
            .filter_map(|expectation| expectation.passed)
            .collect::<Vec<_>>();
        (!verdicts.is_empty()).then(|| {
            verdicts.iter().filter(|passed| **passed).count() as f64 / verdicts.len() as f64
        })
    }
}

/// One graded assertion; logged as its score span's output.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct Expectation {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub passed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evidence: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub(crate) struct GradingSummary {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub passed: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failed: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pass_rate: Option<f64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct ExecutionMetrics {
    pub total_tool_calls: Option<f64>,
    pub total_steps: Option<f64>,
    pub errors_encountered: Option<f64>,
    /// Calls per tool name; recorded verbatim.
    pub tool_calls: Option<Value>,
}

/// `timing.json`, or the `timing` a grader copied into `grading.json`.
#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct Timing {
    pub total_tokens: Option<f64>,
    pub duration_ms: Option<f64>,
    pub total_duration_seconds: Option<f64>,
    pub executor_start: Option<String>,
    pub executor_end: Option<String>,
    pub executor_duration_seconds: Option<f64>,
}

impl Timing {
    pub fn duration_seconds(&self) -> Option<f64> {
        self.executor_duration_seconds
            .or(self.total_duration_seconds)
            .or(self.duration_ms.map(|ms| ms / 1000.0))
    }

    /// Fill fields this timing lacks from `other`.
    fn or(self, other: Option<&Timing>) -> Self {
        let Some(other) = other else {
            return self;
        };
        Self {
            total_tokens: self.total_tokens.or(other.total_tokens),
            duration_ms: self.duration_ms.or(other.duration_ms),
            total_duration_seconds: self.total_duration_seconds.or(other.total_duration_seconds),
            executor_start: self.executor_start.or(other.executor_start.clone()),
            executor_end: self.executor_end.or(other.executor_end.clone()),
            executor_duration_seconds: self
                .executor_duration_seconds
                .or(other.executor_duration_seconds),
        }
    }
}

/// The parts of `benchmark.json` that describe the iteration.
/// `aggregate_benchmark.py` writes `<placeholder>` values for fields it was
/// not given; those read as absent.
#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct BenchmarkFile {
    #[serde(default)]
    pub metadata: BenchmarkMetadata,
    /// Statistics keyed by configuration, plus `delta`. Recorded verbatim on
    /// each configuration's experiment.
    #[serde(default)]
    pub run_summary: Map<String, Value>,
    /// Analyst observations; recorded verbatim.
    pub notes: Option<Value>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct BenchmarkMetadata {
    skill_name: Option<String>,
    skill_path: Option<String>,
    executor_model: Option<String>,
    analyzer_model: Option<String>,
    timestamp: Option<String>,
}

fn unless_placeholder(value: Option<&str>) -> Option<&str> {
    value.filter(|value| {
        let value = value.trim();
        !value.is_empty() && !(value.starts_with('<') && value.ends_with('>'))
    })
}

impl BenchmarkMetadata {
    pub fn skill_name(&self) -> Option<&str> {
        unless_placeholder(self.skill_name.as_deref())
    }

    pub fn skill_path(&self) -> Option<&str> {
        unless_placeholder(self.skill_path.as_deref())
    }

    pub fn executor_model(&self) -> Option<&str> {
        unless_placeholder(self.executor_model.as_deref())
    }

    pub fn analyzer_model(&self) -> Option<&str> {
        unless_placeholder(self.analyzer_model.as_deref())
    }

    pub fn timestamp(&self) -> Option<&str> {
        unless_placeholder(self.timestamp.as_deref())
    }
}

impl Workspace {
    /// Whether `dir` holds skill-creator eval results.
    pub fn is_iteration(dir: &Path) -> bool {
        dir.join(BENCHMARK_FILE).is_file()
            || eval_dirs(dir)
                .iter()
                .any(|eval| !configuration_dirs(eval).is_empty())
    }

    /// The iteration directories of a whole workspace, which are synced one
    /// at a time.
    pub fn iterations(dir: &Path) -> Vec<PathBuf> {
        let mut iterations = child_dirs(dir)
            .into_iter()
            .filter(|child| {
                child
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("iteration-"))
                    && Self::is_iteration(child)
            })
            .collect::<Vec<_>>();
        iterations.sort();
        iterations
    }

    /// Read an iteration directory, or the one containing `benchmark.json`.
    pub fn read(path: &Path) -> anyhow::Result<Self> {
        let dir = if path.is_file() {
            path.parent().unwrap_or(Path::new(".")).to_path_buf()
        } else {
            path.to_path_buf()
        };
        let mut problems = Vec::new();
        let benchmark = read_json::<BenchmarkFile>(&dir.join(BENCHMARK_FILE), &mut problems);
        let mut evals = Vec::new();
        let mut names = HashSet::new();
        for eval_dir in eval_dirs(&dir) {
            let configurations = configuration_dirs(&eval_dir)
                .into_iter()
                .map(|config| Configuration {
                    name: dir_name(&config),
                    runs: run_dirs(&config)
                        .into_iter()
                        .map(|(number, run)| BenchmarkRun::read(number, run, &mut problems))
                        .collect(),
                })
                .filter(|config| !config.runs.is_empty())
                .collect::<Vec<_>>();
            if configurations.is_empty() {
                continue;
            }
            let eval = Eval {
                dir_name: dir_name(&eval_dir),
                metadata: read_json(&eval_dir.join(EVAL_METADATA_FILE), &mut problems)
                    .unwrap_or_default(),
                configurations,
            };
            // Dataset records and rows are keyed by eval name.
            if !names.insert(eval.name().to_owned()) {
                anyhow::bail!(
                    "{} has more than one eval named {:?}",
                    dir.display(),
                    eval.name()
                );
            }
            evals.push(eval);
        }
        Ok(Self {
            dir,
            benchmark,
            evals,
            problems,
        })
    }

    /// The skill under test: as `benchmark.json` names it, or from the
    /// `<skill>-workspace` directory skill-creator puts iterations in.
    pub fn skill_name(&self) -> Option<String> {
        if let Some(name) = self
            .benchmark
            .as_ref()
            .and_then(|benchmark| benchmark.metadata.skill_name())
        {
            return Some(name.to_owned());
        }
        let dir = std::path::absolute(&self.dir).unwrap_or_else(|_| self.dir.clone());
        let workspace = dir.parent()?.file_name()?.to_str()?;
        workspace
            .strip_suffix("-workspace")
            .filter(|name| !name.is_empty())
            .map(str::to_owned)
    }

    /// The iteration's directory name, such as `iteration-2`.
    pub fn iteration(&self) -> String {
        let dir = std::path::absolute(&self.dir).unwrap_or_else(|_| self.dir.clone());
        dir_name(&dir)
    }

    pub fn runs(&self) -> impl Iterator<Item = (&Eval, &Configuration, &BenchmarkRun)> {
        self.evals.iter().flat_map(|eval| {
            eval.configurations
                .iter()
                .flat_map(move |config| config.runs.iter().map(move |run| (eval, config, run)))
        })
    }

    /// Configuration names, baselines first so they exist before they are
    /// a comparison base.
    pub fn configurations(&self) -> Vec<String> {
        let mut names = self
            .runs()
            .map(|(_, config, _)| config.name.clone())
            .collect::<Vec<_>>();
        names.sort_by_key(|name| (!is_baseline(name), name != "with_skill", name.clone()));
        names.dedup();
        names
    }

    /// The executor subagent transcript of each run, keyed by run directory,
    /// from the transcripts saved under the user's Claude config directory.
    pub fn find_transcripts(&self) -> BTreeMap<PathBuf, PathBuf> {
        let since = self
            .runs()
            .filter_map(|(_, _, run)| std::fs::metadata(&run.dir).ok()?.modified().ok())
            .min()
            .map_or(SystemTime::UNIX_EPOCH, |earliest| {
                earliest
                    .checked_sub(TRANSCRIPT_LOOKBACK)
                    .unwrap_or(SystemTime::UNIX_EPOCH)
            });
        self.match_transcripts(transcript_import::subagent_transcripts(
            &transcript_import::home_dir(),
            since,
        ))
    }

    /// Match subagent transcripts, newest first, to runs. Each run's executor
    /// was told `Save outputs to: <run>/outputs/`; the newest transcript
    /// launched that way wins.
    pub fn match_transcripts(&self, candidates: Vec<PathBuf>) -> BTreeMap<PathBuf, PathBuf> {
        let runs = self
            .runs()
            .filter_map(|(_, _, run)| Some((normalize(&run.dir)?, run.dir.clone())))
            .collect::<BTreeMap<_, _>>();
        let mut found = BTreeMap::new();
        for transcript in candidates {
            if found.len() == runs.len() {
                break;
            }
            let Ok(Some(launch)) = transcript_import::subagent_launch(&transcript) else {
                continue;
            };
            let Some(run) = launch_run_dir(&launch).and_then(|dir| runs.get(&dir)) else {
                continue;
            };
            found.entry(run.clone()).or_insert(transcript);
        }
        found
    }
}

impl BenchmarkRun {
    fn read(number: u32, dir: PathBuf, problems: &mut Vec<String>) -> Self {
        let grading = read_json::<Grading>(&dir.join(GRADING_FILE), problems);
        let timing = read_json::<Timing>(&dir.join(TIMING_FILE), problems)
            .map(|timing| timing.or(grading.as_ref().and_then(|grading| grading.timing.as_ref())))
            .or_else(|| grading.as_ref().and_then(|grading| grading.timing.clone()));
        let output_files = output_files(&dir.join(OUTPUTS_DIR));
        Self {
            number,
            dir,
            grading,
            timing,
            output_files,
        }
    }

    pub fn graded(&self) -> bool {
        self.grading.is_some()
    }
}

/// Configurations that measure the agent without the skill under test.
pub(crate) fn is_baseline(configuration: &str) -> bool {
    matches!(configuration, "without_skill" | "old_skill")
}

/// The run directory a skill-creator executor was told to save outputs in.
fn launch_run_dir(launch: &SubagentLaunch) -> Option<PathBuf> {
    let line = launch.prompt.lines().find_map(|line| {
        line.trim_start_matches([' ', '-', '*'])
            .strip_prefix(OUTPUTS_PROMPT_PREFIX)
    })?;
    let raw = line
        .trim()
        .trim_matches(['`', '"', '\''])
        .trim_end_matches('.');
    let path = match raw.strip_prefix("~/") {
        Some(rest) => transcript_import::home_dir().join(rest),
        None => PathBuf::from(raw),
    };
    let path = match (&launch.cwd, path.is_relative()) {
        (Some(cwd), true) => cwd.join(path),
        _ => path,
    };
    let path = if path.file_name().is_some_and(|name| name == OUTPUTS_DIR) {
        path.parent()?.to_path_buf()
    } else {
        path
    };
    normalize(&path)
}

/// An absolute path without `.` or `..`, resolving symbolic links when the
/// path exists, so prompts and directories that name one run compare equal.
fn normalize(path: &Path) -> Option<PathBuf> {
    if let Ok(path) = path.canonicalize() {
        return Some(path);
    }
    let absolute = std::path::absolute(path).ok()?;
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other),
        }
    }
    Some(normalized)
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path, problems: &mut Vec<String>) -> Option<T> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(error) => {
            problems.push(format!("could not read {}: {error}", path.display()));
            return None;
        }
    };
    match serde_json::from_slice(&bytes) {
        Ok(value) => Some(value),
        Err(error) => {
            problems.push(format!("could not parse {}: {error}", path.display()));
            None
        }
    }
}

fn dir_name(path: &Path) -> String {
    path.file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn child_dirs(dir: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut dirs = entries
        .flatten()
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .map(|entry| entry.path())
        .collect::<Vec<_>>();
    dirs.sort();
    dirs
}

/// Eval directories: those with `eval_metadata.json` or named `eval-*`,
/// directly in the iteration or in the older `runs/` subdirectory.
fn eval_dirs(dir: &Path) -> Vec<PathBuf> {
    let legacy = dir.join("runs");
    let search = if legacy.is_dir() {
        legacy
    } else {
        dir.to_path_buf()
    };
    child_dirs(&search)
        .into_iter()
        .filter(|child| {
            child.join(EVAL_METADATA_FILE).is_file() || dir_name(child).starts_with("eval-")
        })
        .collect()
}

/// Configuration directories of an eval: those holding run directories or
/// a run's files.
fn configuration_dirs(eval: &Path) -> Vec<PathBuf> {
    child_dirs(eval)
        .into_iter()
        .filter(|child| !NON_CONFIGURATION_DIRS.contains(&dir_name(child).as_str()))
        .filter(|child| !numbered_runs(child).is_empty() || holds_run(child))
        .collect()
}

fn holds_run(dir: &Path) -> bool {
    dir.join(GRADING_FILE).is_file()
        || dir.join(TIMING_FILE).is_file()
        || dir.join(OUTPUTS_DIR).is_dir()
}

fn numbered_runs(config: &Path) -> Vec<(u32, PathBuf)> {
    let mut runs = child_dirs(config)
        .into_iter()
        .filter_map(|child| {
            let number = dir_name(&child).strip_prefix("run-")?.parse().ok()?;
            Some((number, child))
        })
        .collect::<Vec<_>>();
    runs.sort();
    runs
}

fn run_dirs(config: &Path) -> Vec<(u32, PathBuf)> {
    let runs = numbered_runs(config);
    if runs.is_empty() && holds_run(config) {
        return vec![(1, config.to_path_buf())];
    }
    runs
}

fn output_files(dir: &Path) -> Vec<String> {
    fn walk(root: &Path, dir: &Path, files: &mut Vec<String>) {
        for child in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            if files.len() >= MAX_OUTPUT_FILES {
                return;
            }
            let Ok(kind) = child.file_type() else {
                continue;
            };
            let path = child.path();
            if kind.is_dir() {
                walk(root, &path, files);
            } else if let Ok(relative) = path.strip_prefix(root) {
                files.push(relative.to_string_lossy().replace('\\', "/"));
            }
        }
    }
    let mut files = Vec::new();
    walk(dir, dir, &mut files);
    files.sort();
    files
}
