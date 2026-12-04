//! The result document written by `claude plugin eval`.
//!
//! `aggregate-result.json` (and `--json` output) is a versioned, camelCase
//! document owned by Claude Code. Only the fields the sync reads are modeled,
//! all optional, so new fields and omitted ones never fail decoding. Types
//! that are logged to Braintrust serialize with snake_case keys.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::BufRead;
use std::path::{Path, PathBuf};

/// The only result schema version this integration understands.
const SUPPORTED_SCHEMA_VERSION: u64 = 1;

/// The file name Claude Code writes in its output directory.
pub(crate) const RESULT_FILE_NAME: &str = "aggregate-result.json";

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct EvalResult {
    pub schema_version: Option<u64>,
    pub claude_version: Option<String>,
    pub started_at: Option<String>,
    pub duration_seconds: Option<f64>,
    pub cost_usd: Option<f64>,
    #[serde(default)]
    pub partial: bool,
    pub partial_reason: Option<String>,
    pub suite: Option<Suite>,
    #[serde(default)]
    pub cases: Vec<Case>,
    pub aggregates: Option<SuiteAggregates>,
    /// Cases dropped while parsing because they have neither a name nor a
    /// directory to identify them.
    #[serde(skip)]
    pub skipped_cases: usize,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Suite {
    pub root: Option<String>,
    pub ablation: Option<String>,
    pub model_override: Option<String>,
    pub judge_model: Option<String>,
    pub threshold: Option<f64>,
    #[serde(default)]
    pub plugins: Vec<SuitePlugin>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct SuitePlugin {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all(deserialize = "camelCase"))]
pub(crate) struct SuiteAggregates {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cases_total: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cases_passed: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overall_score: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overall_pass_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mean_delta: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Case {
    name: Option<String>,
    /// The case directory relative to the plugin, such as `evals/greets`.
    pub dir: Option<String>,
    pub prompt_markdown: Option<String>,
    pub model: Option<String>,
    pub max_turns: Option<u64>,
    pub timeout_seconds: Option<u64>,
    #[serde(default)]
    pub graders: Vec<GraderDefinition>,
    #[serde(default)]
    pub arms: Arms,
}

impl Case {
    /// The stable identity of a case within its suite. Directory names are
    /// unique; display names repeat across nested groups. Parsing drops cases
    /// that have neither and rejects results where two cases share a key.
    pub fn key(&self) -> &str {
        self.dir
            .as_deref()
            .or(self.name.as_deref())
            .unwrap_or_default()
    }

    pub fn name(&self) -> &str {
        self.name
            .as_deref()
            .or(self.dir.as_deref())
            .unwrap_or_default()
    }

    fn is_identified(&self) -> bool {
        self.dir.is_some() || self.name.is_some()
    }

    pub fn grader(&self, name: &str) -> Option<&GraderDefinition> {
        self.graders
            .iter()
            .find(|grader| grader.name.as_deref() == Some(name))
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct GraderDefinition {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub weight: Option<f64>,
    /// Grader options vary by grader type (`regex`, `llm`, `tool_used`, ...)
    /// and gain new keys between Claude Code releases. They are logged
    /// verbatim as the score span's input, so they stay open-ended.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub config: Option<Value>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct Arms {
    #[serde(default)]
    pub with: Vec<Run>,
    #[serde(default)]
    pub without: Vec<Run>,
}

impl Arms {
    pub fn runs(&self, arm: Arm) -> &[Run] {
        match arm {
            Arm::WithPlugin => &self.with,
            Arm::Baseline => &self.without,
        }
    }
}

/// One agent run of a case in one arm.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Run {
    pub score: Option<f64>,
    pub passed: Option<bool>,
    pub turns: Option<u64>,
    pub cost_usd: Option<f64>,
    pub judge_cost_usd: Option<f64>,
    pub duration_seconds: Option<f64>,
    pub started_at: Option<String>,
    pub error: Option<String>,
    /// The run's stream-json session, inside its sandbox. Claude Code deletes
    /// the sandbox after the suite unless `--keep-temp` was passed.
    pub trace_path: Option<PathBuf>,
    pub skipped_paid_graders: Option<bool>,
    pub aborted: Option<Aborted>,
    #[serde(default)]
    pub graders: Vec<GraderResult>,
}

/// A mock that stopped the run.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct Aborted {
    pub server: Option<String>,
    pub tool: Option<String>,
    pub reason: Option<String>,
}

impl Aborted {
    pub fn describe(&self) -> String {
        let target = [self.server.as_deref(), self.tool.as_deref()]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join("/");
        match (target.is_empty(), self.reason.as_deref()) {
            (false, Some(reason)) => format!("aborted by mock {target}: {reason}"),
            (false, None) => format!("aborted by mock {target}"),
            (true, Some(reason)) => format!("aborted by mock: {reason}"),
            (true, None) => "aborted by mock".into(),
        }
    }
}

/// One grader's verdict on a run; logged as its score span's output.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all(deserialize = "camelCase"))]
pub(crate) struct GraderResult {
    /// Verdicts without a name cannot be matched to a score and are skipped.
    #[serde(skip_serializing)]
    pub name: Option<String>,
    pub passed: Option<bool>,
    /// Whether the verdict counts toward the run score. Claude Code excludes
    /// plugin-fired indicators, such as `tool_used: Skill`, in two-arm runs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scored: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub with_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub explanation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub evidence: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub judge_votes: Option<Vec<bool>>,
}

impl EvalResult {
    pub fn parse(bytes: &[u8], path: &Path) -> anyhow::Result<Self> {
        let mut result: Self = serde_json::from_slice(bytes).map_err(|error| {
            anyhow::anyhow!(
                "{} is not a claude plugin eval result: {error}",
                path.display()
            )
        })?;
        match result.schema_version {
            Some(SUPPORTED_SCHEMA_VERSION) => {
                let total = result.cases.len();
                result.cases.retain(Case::is_identified);
                result.skipped_cases = total - result.cases.len();
                let mut keys = std::collections::HashSet::new();
                if let Some(case) = result.cases.iter().find(|case| !keys.insert(case.key())) {
                    anyhow::bail!(
                        "{} has more than one case identified as {:?}",
                        path.display(),
                        case.key()
                    );
                }
                Ok(result)
            }
            Some(version) => anyhow::bail!(
                "{} has unsupported claude plugin eval schemaVersion {version}; expected {SUPPORTED_SCHEMA_VERSION}",
                path.display()
            ),
            None => anyhow::bail!(
                "{} has no schemaVersion; is it a claude plugin eval result?",
                path.display()
            ),
        }
    }

    /// Read a result document, or the one inside a results directory, with
    /// the file it came from and its bytes.
    pub fn read(path: &Path) -> anyhow::Result<(Self, PathBuf, Vec<u8>)> {
        let file = if path.is_dir() {
            path.join(RESULT_FILE_NAME)
        } else {
            path.to_path_buf()
        };
        let bytes = std::fs::read(&file)
            .map_err(|error| anyhow::anyhow!("could not read {}: {error}", file.display()))?;
        Ok((Self::parse(&bytes, &file)?, file, bytes))
    }

    /// The plugin under test, when the suite resolved one.
    pub fn plugin(&self) -> Option<&SuitePlugin> {
        self.suite.as_ref()?.plugins.first()
    }

    pub fn plugin_name(&self) -> Option<&str> {
        self.plugin()?.name.as_deref()
    }

    pub fn model_override(&self) -> Option<&str> {
        self.suite.as_ref()?.model_override.as_deref()
    }

    pub fn threshold(&self) -> Option<f64> {
        self.suite.as_ref()?.threshold
    }

    /// One arm's runs with their case and index within the arm.
    pub fn arm_runs(&self, arm: Arm) -> impl Iterator<Item = (&Case, usize, &Run)> {
        self.cases.iter().flat_map(move |case| {
            case.arms
                .runs(arm)
                .iter()
                .enumerate()
                .map(move |(index, run)| (case, index, run))
        })
    }

    /// Every run with its case, arm, and index within that arm.
    pub fn runs(&self) -> impl Iterator<Item = (&Case, Arm, usize, &Run)> {
        [Arm::WithPlugin, Arm::Baseline]
            .into_iter()
            .flat_map(move |arm| {
                self.arm_runs(arm)
                    .map(move |(case, index, run)| (case, arm, index, run))
            })
    }

    pub fn has_arm(&self, arm: Arm) -> bool {
        self.arm_runs(arm).next().is_some()
    }
}

/// The two arms of an ablation: the plugin loaded, and the no-plugin baseline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arm {
    WithPlugin,
    Baseline,
}

impl Arm {
    /// The arm's key in Claude Code's result document.
    pub fn result_key(self) -> &'static str {
        match self {
            Self::WithPlugin => "with",
            Self::Baseline => "without",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::WithPlugin => "with plugin",
            Self::Baseline => "baseline",
        }
    }
}

impl Serialize for Arm {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.result_key())
    }
}

/// The records of a run's stream-json session (`trace.jsonl`) that the sync
/// reads. Claude Code adds record types and fields between releases, so
/// everything else is skipped.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum StreamRecord {
    System {
        subtype: Option<String>,
        session_id: Option<String>,
    },
    Result {
        session_id: Option<String>,
        result: Option<String>,
    },
    #[serde(other)]
    Other,
}

/// What a run's stream-json session says about it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct StreamSummary {
    pub session_id: Option<String>,
    /// The agent's final response text.
    pub final_message: Option<String>,
}

impl StreamSummary {
    pub fn read(path: &Path) -> anyhow::Result<Self> {
        let file =
            std::fs::File::open(path).and_then(|file| Self::parse(std::io::BufReader::new(file)));
        file.map_err(|error| anyhow::anyhow!("could not read {}: {error}", path.display()))
    }

    /// Only `system` and `result` records are decoded; message records, the
    /// bulk of a session, are skipped unparsed. Unparseable lines (such as a
    /// final record cut off by a timeout) never carry the identity read here.
    pub fn parse(reader: impl BufRead) -> std::io::Result<Self> {
        let mut summary = Self::default();
        for line in reader.lines() {
            let line = line?;
            if !line.contains(r#""type":"system""#) && !line.contains(r#""type":"result""#) {
                continue;
            }
            match serde_json::from_str::<StreamRecord>(&line) {
                Ok(StreamRecord::System {
                    subtype,
                    session_id,
                }) if subtype.as_deref() == Some("init") => {
                    summary.session_id = summary.session_id.or(session_id);
                }
                Ok(StreamRecord::Result { session_id, result }) => {
                    summary.session_id = summary.session_id.or(session_id);
                    if result.is_some() {
                        summary.final_message = result;
                    }
                }
                _ => {}
            }
        }
        Ok(summary)
    }
}
