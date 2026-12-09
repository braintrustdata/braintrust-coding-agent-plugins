//! The subset of Devin's ATIF export used for local, post-session enrichment.

use anyhow::Context;
use chrono::{DateTime, FixedOffset};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::path::Path;
use tokio::io::AsyncReadExt;

const MAX_EXPORT_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Deserialize, Serialize)]
pub(crate) struct Atif {
    schema_version: Option<String>,
    session_id: Option<String>,
    agent: Option<Agent>,
    #[serde(default, deserialize_with = "optional_items")]
    pub(super) steps: Vec<Step>,
}

impl Atif {
    pub(crate) fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref().filter(|id| !id.is_empty())
    }

    pub(super) fn agent_version(&self) -> Option<&str> {
        self.agent.as_ref()?.version.as_deref()
    }

    pub(super) fn discard_prior_turns(&mut self, started_ms: i64) {
        // Devin's export includes the entire conversation even after resume.
        // Restrict recovery to the invocation that supplied this snapshot.
        let mut current = false;
        self.steps.retain(|step| {
            if step.source == Some(Source::User) {
                current = step
                    .timestamp
                    .is_none_or(|ts| ts.timestamp_millis() >= started_ms);
            }
            current
        });
    }
}

#[derive(Deserialize, Serialize)]
pub(super) struct Agent {
    pub(super) version: Option<String>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Step {
    pub(super) source: Option<Source>,
    pub(super) step_id: Option<u64>,
    pub(super) timestamp: Option<DateTime<FixedOffset>>,
    #[serde(default, deserialize_with = "text_message")]
    pub(super) message: Option<String>,
    pub(super) model_name: Option<String>,
    pub(super) extra: Option<StepExtra>,
    pub(super) metrics: Option<Usage>,
    pub(super) observation: Option<Observation>,
    #[serde(
        default,
        deserialize_with = "optional_items",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub(super) tool_calls: Vec<ToolCall>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct StepExtra {
    pub(super) generation_model: Option<String>,
    pub(super) committed_acu_cost: Option<f64>,
}

fn text_message<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Message {
        Text(String),
        Other(serde::de::IgnoredAny),
    }
    Ok(match Message::deserialize(deserializer)? {
        Message::Text(text) => Some(text),
        Message::Other(_) => None,
    })
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(super) enum Source {
    User,
    Agent,
    #[serde(other)]
    Other,
}

#[derive(Deserialize, Serialize)]
pub(super) struct ToolCall {
    tool_call_id: Option<String>,
    function_name: Option<String>,
    // Each tool defines its own argument schema.
    pub(super) arguments: Option<Value>,
}

impl ToolCall {
    pub(super) fn identity(&self) -> Option<(&str, &str)> {
        Some((
            self.tool_call_id.as_deref().filter(|id| !id.is_empty())?,
            self.function_name
                .as_deref()
                .filter(|name| !name.is_empty())?,
        ))
    }

    pub(super) fn as_message_call(&self) -> Option<Value> {
        let (id, name) = self.identity()?;
        Some(json!({
            "id": id,
            "type": "function",
            "function": {
                "name": name,
                "arguments": self.arguments.as_ref()?.to_string(),
            },
        }))
    }
}

fn optional_items<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Option::<Vec<Option<T>>>::deserialize(deserializer)?
        .unwrap_or_default()
        .into_iter()
        .flatten()
        .collect())
}

#[derive(Deserialize, Serialize)]
pub(super) struct Observation {
    #[serde(default, deserialize_with = "optional_items")]
    pub(super) results: Vec<ObservationResult>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct ObservationResult {
    pub(super) source_call_id: Option<String>,
    #[serde(default, deserialize_with = "text_message")]
    pub(super) content: Option<String>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Usage {
    prompt_tokens: Option<u64>,
    completion_tokens: Option<u64>,
    cached_tokens: Option<u64>,
}

impl Usage {
    pub(super) fn span_metrics(&self) -> Option<Value> {
        let metrics: Map<_, _> = [
            ("prompt_tokens", self.prompt_tokens),
            ("completion_tokens", self.completion_tokens),
            ("prompt_cached_tokens", self.cached_tokens),
            (
                "tokens",
                self.prompt_tokens
                    .zip(self.completion_tokens)
                    .and_then(|(prompt, completion)| prompt.checked_add(completion)),
            ),
        ]
        .into_iter()
        .filter_map(|(key, value)| value.map(|value| (key.into(), json!(value))))
        .collect();
        (!metrics.is_empty()).then_some(Value::Object(metrics))
    }
}

pub(crate) async fn snapshot(path: &Path, session_id: &str) -> anyhow::Result<Option<Value>> {
    let Some(export) = read(path).await? else {
        return Ok(None);
    };
    Ok((export.session_id() == Some(session_id))
        .then(|| serde_json::to_value(export))
        .transpose()?)
}

pub(crate) async fn read(path: &Path) -> anyhow::Result<Option<Atif>> {
    let file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    anyhow::ensure!(
        file.metadata().await?.is_file(),
        "ATIF export is not a regular file"
    );
    let mut bytes = Vec::new();
    file.take(MAX_EXPORT_BYTES + 1)
        .read_to_end(&mut bytes)
        .await?;
    anyhow::ensure!(
        bytes.len() as u64 <= MAX_EXPORT_BYTES,
        "ATIF export exceeds capture limit"
    );
    let mut export: Atif = serde_json::from_slice(&bytes).context("invalid Devin ATIF export")?;
    if export.schema_version.as_deref() != Some("ATIF-v1.7") || export.session_id().is_none() {
        return Ok(None);
    }
    // System prompts, tool schemas, reasoning, and vendor-specific extras are
    // outside this projection and must never enter the hook journal.
    export
        .steps
        .retain(|step| matches!(step.source, Some(Source::User | Source::Agent)));
    Ok(Some(export))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn accepts_missing_and_null_optional_fields_in_partial_exports() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trajectory.json");
        tokio::fs::write(&path, br#"{
            "schema_version":"ATIF-v1.7","session_id":"partial","agent":null,"steps":[
                null, {"source":null,"step_id":1},
                {"source":"user","step_id":null,"message":"Read"},
                {"source":"agent","step_id":3,"model_name":"swe","tool_calls":null,"observation":{"results":null}},
                {"source":"agent","step_id":4,"model_name":"swe","tool_calls":[
                    {"tool_call_id":null,"function_name":"read"},
                    {"tool_call_id":"read:1","function_name":"read","arguments":{}}
                ]}
            ]
        }"#).await.unwrap();
        let export = read(&path).await.unwrap().unwrap();
        assert_eq!(export.session_id(), Some("partial"));
        assert!(export.agent_version().is_none());
        assert_eq!(export.steps.len(), 3);
        assert_eq!(export.steps[0].step_id, None);
        assert!(export.steps[1].tool_calls.is_empty());
        assert_eq!(
            export.steps[2].tool_calls[1].identity(),
            Some(("read:1", "read"))
        );
    }

    #[tokio::test]
    async fn snapshot_validates_session_and_omits_unneeded_export_data() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trajectory.json");
        std::fs::write(
            &path,
            json!({
                "schema_version":"ATIF-v1.7",
                "session_id":"expected",
                "agent":{"version":"3000.16.16","tool_definitions":[{"private":"tool schema"}]},
                "steps":[
                    {"step_id":1,"source":"system","message":"system message"},
                    {"step_id":2,"source":"user","message":"user message"},
                    {"step_id":3,"source":"agent","message":"answer","reasoning_content":"reasoning"}
                ]
            }).to_string(),
        ).unwrap();

        assert!(snapshot(&path, "wrong").await.unwrap().is_none());
        let projected = snapshot(&path, "expected").await.unwrap().unwrap();
        assert_eq!(projected["steps"].as_array().unwrap().len(), 2);
        let encoded = projected.to_string();
        for omitted in ["system message", "tool schema", "reasoning"] {
            assert!(!encoded.contains(omitted), "{omitted}");
        }
    }
}
