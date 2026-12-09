//! The Devin event fields used to enrich a local trace.

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

pub(crate) const EVENT: &str = "DevinManagedCapture";

#[derive(Deserialize, Serialize)]
pub(crate) struct Capture {
    pub(crate) invocation: String,
    pub(crate) started_ms: Option<i64>,
    pub(crate) records: Vec<Record>,
    pub(crate) atif: Option<super::atif::Atif>,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub(crate) struct Record {
    #[serde(rename = "event.name")]
    pub kind: Kind,
    #[serde(rename = "event.sequence")]
    pub sequence: u64,
    #[serde(rename = "session.id")]
    pub session_id: String,
    #[serde(rename = "user.id")]
    pub user_id: Option<String>,
    #[serde(rename = "prompt.id")]
    pub prompt_id: Option<String>,
    #[serde(rename = "devin.agent_id")]
    pub agent_id: Option<String>,
    #[serde(rename = "devin.parent_agent_id")]
    pub parent_agent_id: Option<String>,
    pub timestamp_ms: Option<i64>,
    pub model: Option<String>,
    pub usage_model: Option<String>,
    pub provider: Option<String>,
    pub request_id: Option<String>,
    pub duration_ms: Option<i64>,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cache_creation_tokens: Option<u64>,
    #[serde(rename = "usage.acu")]
    pub acu: Option<f64>,
    #[serde(rename = "usage.agent_messages")]
    pub agent_messages: Option<f64>,
    pub tool_use_id: Option<String>,
    pub tool_name: Option<String>,
    pub decision: Option<String>,
    pub source: Option<String>,
    #[serde(default, deserialize_with = "native_success")]
    pub success: Option<bool>,
    pub error: Option<String>,
    pub error_type: Option<String>,
    pub error_kind: Option<String>,
    pub prompt: Option<String>,
    pub response: Option<String>,
    pub tool_input: Option<String>,
    pub tool_output: Option<String>,
    pub reason: Option<String>,
}

#[derive(Clone, Copy, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    SessionStart,
    UserPrompt,
    ApiRequest,
    ApiError,
    AssistantResponse,
    ToolDecision,
    ToolResult,
    SessionEnd,
    #[serde(other)]
    #[default]
    Other,
}

fn native_success<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<bool>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Success {
        Boolean(bool),
        Text(String),
    }
    Ok(match Option::<Success>::deserialize(deserializer)? {
        Some(Success::Boolean(value)) => Some(value),
        Some(Success::Text(value)) => value.parse().ok(),
        None => None,
    })
}

pub(super) struct SubagentLaunch<'a> {
    pub record: &'a Record,
    pub report: Option<&'a str>,
}

impl Record {
    pub(crate) fn local_session_id(&self) -> &str {
        // Current Devin CLI prefixes the local ID with its authenticated user
        // ID. Only strip an exact match to the separate user.id attribute.
        self.user_id
            .as_deref()
            .and_then(|user| self.session_id.strip_prefix(user))
            .and_then(|rest| rest.strip_prefix(':'))
            .unwrap_or(&self.session_id)
    }

    pub(super) fn subagent_launch(&self) -> Option<(&str, SubagentLaunch<'_>)> {
        if self.kind != Kind::ToolResult || self.tool_name.as_deref() != Some("run_subagent") {
            return None;
        }
        let output = self.tool_output.as_deref()?;
        if let Some(background) = output.strip_prefix("Background subagent started with agent_id=")
        {
            let (id, _) = background.split_once(". ")?;
            return Some((
                id,
                SubagentLaunch {
                    record: self,
                    report: None,
                },
            ));
        }
        let (header, report) = output.split_once(":\n\n")?;
        let id = header
            .strip_prefix("Subagent agent_id=")?
            .strip_suffix(" completed successfully")?;
        Some((
            id,
            SubagentLaunch {
                record: self,
                report: Some(report),
            },
        ))
    }

    pub(super) fn subagent_task(&self) -> Option<String> {
        #[derive(Deserialize)]
        struct Arguments {
            task: String,
        }
        Some(
            serde_json::from_str::<Arguments>(self.tool_input.as_deref()?)
                .ok()?
                .task,
        )
    }

    pub(super) fn tool_arguments(&self) -> Option<Value> {
        self.tool_input
            .as_deref()
            .map(|input| serde_json::from_str(input).unwrap_or_else(|_| json!(input)))
    }

    pub(super) fn start_ms(&self) -> Option<i64> {
        let end = self.timestamp_ms?;
        end.checked_sub(self.duration_ms.filter(|ms| *ms >= 0)?)
    }

    pub(super) fn metrics(&self) -> Map<String, Value> {
        [
            ("prompt_tokens", self.input_tokens),
            ("completion_tokens", self.output_tokens),
            ("prompt_cached_tokens", self.cache_read_tokens),
            ("prompt_cache_creation_tokens", self.cache_creation_tokens),
            (
                "tokens",
                self.input_tokens
                    .zip(self.output_tokens)
                    .and_then(|(a, b)| a.checked_add(b)),
            ),
        ]
        .into_iter()
        .filter_map(|(key, count)| count.map(|count| (key.into(), json!(count))))
        .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn associates_a_background_launch_with_its_native_agent_id() {
        let record = Record {
            kind: Kind::ToolResult,
            tool_name: Some("run_subagent".into()),
            tool_output: Some("Background subagent started with agent_id=538819f1. You can wait for this agent to finish using the read_subagent tool.".into()),
            ..Record::default()
        };
        let (id, launch) = record.subagent_launch().unwrap();
        assert_eq!(id, "538819f1");
        assert!(launch.report.is_none());
    }
}
