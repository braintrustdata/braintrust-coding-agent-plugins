use anyhow::{bail, ensure, Context, Result};
use chrono::{DateTime, FixedOffset};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead, Read};

const MAX_LINE_BYTES: usize = 16 * 1024 * 1024;
const MAX_DOCUMENT_BYTES: usize = 64 * 1024 * 1024;
const MAX_SPANS: usize = 50_000;
const MAX_REPEATED_FIELD_BYTES: usize = 1024;

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Record {
    Meta {
        meta: Header,
    },
    Session {
        session_id: String,
        #[serde(rename = "session")]
        _session: Map<String, Value>, // Producer-defined session metadata.
    },
    Trajectory {
        trajectory_id: String,
        session_id: Option<String>,
        trajectory: Trajectory,
    },
    Step {
        trajectory_id: String,
        session_id: Option<String>,
        step: Step,
    },
    Event,
    #[serde(other)]
    Extension,
}

#[derive(Deserialize)]
struct Header {
    schema_version: String,
    document_type: String,
}

pub(super) struct Document {
    pub schema_version: String,
    pub trajectories: BTreeMap<String, Trajectory>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Trajectory {
    #[serde(skip_deserializing, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(skip)]
    pub steps: BTreeMap<u64, Step>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<Agent>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_trajectory_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_action_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_event_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_step_id: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_steps_excluded: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    step_count: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    first_step_id: Option<Integer>,
    #[serde(flatten)]
    pub timing: Timing,
    #[serde(skip_serializing)]
    pub tags: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    final_metrics: Option<FinalMetrics>,
    #[serde(flatten)]
    extra: Map<String, Value>, // Producer metadata and future ATIF fields.
}

#[derive(Deserialize, Serialize)]
pub(super) struct Agent {
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    role: Option<String>,
    pub model: Option<Model>,
    #[serde(flatten)]
    extra: Map<String, Value>, // Agent descriptors can carry producer metadata.
}

#[derive(Deserialize, Serialize)]
pub(super) struct Model {
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(flatten)]
    extra: Map<String, Value>, // Additional model descriptors are metadata.
}

#[derive(Deserialize, Serialize)]
pub(super) struct Step {
    pub step_id: Integer,
    pub source: Source,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub original_trajectory_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    original_trajectory_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<Model>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<AtifError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_ids: Option<Vec<String>>,
    #[serde(skip_serializing)]
    pub content: Option<Vec<ContentPart>>,
    #[serde(skip_serializing)]
    pub actions: Option<Vec<Action>>,
    #[serde(flatten)]
    pub timing: Timing,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<Usage>,
    #[serde(flatten)]
    extra: Map<String, Value>, // Producer metadata and future ATIF fields.
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Source {
    User,
    System,
    Agent,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Action {
    pub action_id: String,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_action_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_ids: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<Model>,
    #[serde(skip_serializing)]
    pub arguments: Option<Value>, // Tool-defined input schema.
    #[serde(skip_serializing)]
    pub output: Option<Vec<ContentPart>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<AtifError>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub errored: bool,
    #[serde(flatten)]
    pub timing: Timing,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<Usage>,
    #[serde(flatten)]
    extra: Map<String, Value>, // Producer metadata and future ATIF fields.
}

#[derive(Deserialize, Serialize)]
pub(super) struct ContentPart {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    action_id: Option<String>,
    #[serde(flatten)]
    extra: Map<String, Value>, // Opaque data, media reference, or extension payload.
}

#[derive(Deserialize, Serialize)]
pub(super) struct AtifError {
    pub message: Option<String>,
    #[serde(flatten)]
    extra: Map<String, Value>, // Producer-defined error details.
}

#[derive(Deserialize, Serialize)]
pub(super) struct Timing {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_time: Option<DateTime<FixedOffset>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_time: Option<DateTime<FixedOffset>>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Usage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_to_first_token_ms: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    #[serde(flatten)]
    extra: Map<String, Value>, // Producer-defined metrics.
}

#[derive(Deserialize, Serialize)]
struct FinalMetrics {
    #[serde(skip_serializing_if = "Option::is_none")]
    total_input_tokens: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_output_tokens: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_cache_read_tokens: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_cache_write_tokens: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_reasoning_tokens: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_steps: Option<Integer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_llm_calls: Option<Integer>,
    #[serde(flatten)]
    extra: Map<String, Value>, // Producer-defined rollup metrics.
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(from = "IntegerRepr")]
pub(super) struct Integer(u64);

#[derive(Deserialize)]
#[serde(untagged)]
enum IntegerRepr {
    Number(u64),
    Decimal(#[serde(deserialize_with = "decimal")] u64),
}

fn decimal<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<u64, D::Error> {
    String::deserialize(d)?
        .parse()
        .map_err(serde::de::Error::custom)
}

impl From<IntegerRepr> for Integer {
    fn from(value: IntegerRepr) -> Self {
        match value {
            IntegerRepr::Number(value) | IntegerRepr::Decimal(value) => Self(value),
        }
    }
}

impl Integer {
    pub fn get(self) -> u64 {
        self.0
    }
}

impl Document {
    pub fn read(mut reader: impl BufRead) -> Result<Self> {
        let mut line = Vec::new();
        let mut remaining = MAX_DOCUMENT_BYTES;
        ensure!(
            read_line(&mut reader, &mut line, &mut remaining)? > 0,
            "missing ATIF header"
        );
        let Record::Meta { meta } =
            serde_json::from_slice(&line).context("invalid ATIF header on line 1")?
        else {
            bail!("line 1 must be an ATIF v2 meta record");
        };
        ensure!(
            meta.schema_version
                .strip_prefix("ATIF-v2.")
                .is_some_and(|minor| {
                    !minor.is_empty() && minor.bytes().all(|byte| byte.is_ascii_digit())
                }),
            "unsupported ATIF schema version '{}'. Expected ATIF-v2.x",
            meta.schema_version
        );
        match meta.document_type.as_str() {
            "trajectories" => {}
            "events" => {
                bail!("ATIF events are unsupported. Please consolidate to trajectories before importing")
            }
            kind => bail!("unsupported ATIF document type '{kind}'"),
        }

        let mut trajectories = BTreeMap::new();
        let mut sessions = HashSet::new();
        let mut steps = Vec::new();
        let mut span_count = 0;
        for number in 2.. {
            let location = || format!("ATIF line {number}");
            if read_line(&mut reader, &mut line, &mut remaining).with_context(location)? == 0 {
                break;
            }
            if line.iter().all(u8::is_ascii_whitespace) {
                continue;
            }
            (|| -> Result<()> {
                match serde_json::from_slice(&line)? {
                    Record::Trajectory {
                        trajectory_id,
                        session_id,
                        mut trajectory,
                    } => {
                        validate_identity(&trajectory_id, session_id.as_deref())?;
                        for parent in [
                            &trajectory.parent_trajectory_id,
                            &trajectory.parent_action_id,
                            &trajectory.parent_event_id,
                        ] {
                            ensure!(parent.as_deref() != Some(""), "empty parent identity");
                        }
                        if let Some(model) = trajectory.agent.as_ref().and_then(|agent| agent.model.as_ref()) {
                            for field in [&model.name, &model.provider].into_iter().flatten() {
                                ensure!(
                                    field.len() <= MAX_REPEATED_FIELD_BYTES,
                                    "trajectory model field exceeds {MAX_REPEATED_FIELD_BYTES} bytes"
                                );
                            }
                        }
                        trajectory.session_id = session_id;
                        ensure!(
                            !trajectories.contains_key(&trajectory_id),
                            "duplicate trajectory_id '{trajectory_id}'"
                        );
                        trajectories.insert(trajectory_id, trajectory);
                        span_count += 1;
                    }
                    Record::Step {
                        trajectory_id,
                        session_id,
                        step,
                    } => {
                        validate_identity(&trajectory_id, session_id.as_deref())?;
                        ensure!(step.step_id.get() > 0, "step_id must be a positive integer");
                        ensure!(
                            step.original_trajectory_id.as_deref() != Some(""),
                            "empty original_trajectory_id"
                        );
                        span_count += 1 + step.actions.as_ref().map_or(0, Vec::len);
                        steps.push((number, trajectory_id, session_id, step));
                    }
                    Record::Session { session_id, .. } => {
                        ensure!(!session_id.is_empty(), "empty session_id");
                        ensure!(
                            sessions.insert(session_id.clone()),
                            "duplicate session_id '{session_id}'"
                        );
                    }
                    Record::Meta { .. } | Record::Event => {
                        bail!("unexpected meta or event record in consolidated ATIF")
                    }
                    Record::Extension => {}
                }
                ensure!(
                    span_count <= MAX_SPANS,
                    "ATIF input exceeds {MAX_SPANS} spans"
                );
                Ok(())
            })()
            .with_context(location)?;
        }

        ensure!(
            !trajectories.is_empty(),
            "ATIF document has no trajectories"
        );
        for (line, id, session, step) in steps {
            let step_id = step.step_id.get();
            let trajectory = trajectories.get_mut(&id).with_context(|| {
                format!("ATIF line {line}: step {step_id} references unknown trajectory '{id}'")
            })?;
            ensure!(
                session.is_none() || session == trajectory.session_id,
                "ATIF line {line}: session_id mismatch on trajectory '{id}' step {step_id}"
            );
            ensure!(
                trajectory.steps.insert(step_id, step).is_none(),
                "ATIF line {line}: duplicate step_id {step_id} in trajectory '{id}'"
            );
        }
        Ok(Self {
            schema_version: meta.schema_version,
            trajectories,
        })
    }
}

fn validate_identity(trajectory_id: &str, session_id: Option<&str>) -> Result<()> {
    ensure!(!trajectory_id.is_empty(), "empty trajectory_id");
    ensure!(
        trajectory_id.len() <= MAX_REPEATED_FIELD_BYTES,
        "trajectory_id exceeds {MAX_REPEATED_FIELD_BYTES} bytes"
    );
    ensure!(session_id != Some(""), "empty session_id");
    Ok(())
}

fn read_line(
    reader: &mut impl BufRead,
    line: &mut Vec<u8>,
    remaining: &mut usize,
) -> Result<usize> {
    line.clear();
    let limit = (MAX_LINE_BYTES + 2).min(*remaining);
    let count = reader.take(limit as u64 + 1).read_until(b'\n', line)?;
    ensure!(
        count <= *remaining,
        "ATIF input exceeds {MAX_DOCUMENT_BYTES} bytes"
    );
    let payload = line.strip_suffix(b"\n").unwrap_or(line);
    let payload = payload.strip_suffix(b"\r").unwrap_or(payload);
    ensure!(
        payload.len() <= MAX_LINE_BYTES,
        "ATIF line exceeds {MAX_LINE_BYTES} bytes"
    );
    *remaining -= count;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_only_up_to_the_line_and_file_limits() {
        let mut reader = std::io::repeat(b'x').take(MAX_LINE_BYTES as u64 + 4);
        let mut remaining = MAX_DOCUMENT_BYTES;
        let mut line = Vec::new();
        let mut buffered = std::io::BufReader::new(&mut reader);
        let error = read_line(&mut buffered, &mut line, &mut remaining).unwrap_err();
        assert!(error.to_string().contains("ATIF line exceeds"));
        assert_eq!(line.len(), MAX_LINE_BYTES + 3);

        let mut reader = b"abcdef".as_slice();
        let mut remaining = 3;
        let error = read_line(&mut reader, &mut line, &mut remaining).unwrap_err();
        assert!(error.to_string().contains("ATIF input exceeds"));
        assert_eq!(reader, b"ef");
    }
}
