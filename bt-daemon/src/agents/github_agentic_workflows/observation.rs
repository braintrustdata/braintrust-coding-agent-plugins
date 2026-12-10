//! Projection of the GitHub Agentic Workflows agent artifact onto trace fields.
//! An event's native additions and unrelated extensions stay in the artifact.
use super::usage::Usage;
use crate::agents::schema::deserialize_present;
use anyhow::{bail, ensure, Context};
use serde::{Deserialize, Serialize};
use serde_json::{value::RawValue, Value};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Record<'a> {
    #[serde(rename = "type")]
    kind: String,
    #[serde(borrow)]
    data: &'a RawValue,
    id: Option<String>,
    parent_id: Option<String>,
    timestamp: Option<Timestamp>,
    message: Option<MessageClock>,
    provenance: Option<Provenance>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum MessageClock {
    Observed { timestamp: Option<Timestamp> },
    Unrecognized(serde::de::IgnoredAny),
}

impl MessageClock {
    fn millis(&self) -> Option<i64> {
        match self {
            Self::Observed { timestamp } => timestamp.as_ref()?.millis(),
            Self::Unrecognized(_) => None,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum Timestamp {
    DateTime(String),
    // The spec defines native agent clocks in Unix milliseconds.
    Milliseconds(f64),
    Unrecognized(serde::de::IgnoredAny),
}

impl Timestamp {
    fn millis(&self) -> Option<i64> {
        match self {
            Self::DateTime(value) => parse_timestamp(value),
            Self::Milliseconds(value) => timestamp_milliseconds(*value),
            Self::Unrecognized(_) => None,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Provenance {
    component: Option<String>,
    timestamp_ms: Option<f64>,
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Scope {
    pub session_id: Option<String>,
    parent_tool_call_id: Option<String>,
    parent_tool_use_id: Option<String>,
    #[serde(skip_serializing)]
    message_metadata: Option<MessageClock>,
}

impl Scope {
    pub(crate) fn parent_tool(&self) -> Option<&str> {
        self.parent_tool_call_id
            .as_deref()
            .or(self.parent_tool_use_id.as_deref())
            .filter(|id| !id.is_empty())
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct Observation {
    #[serde(flatten)]
    pub fields: ObservationFields,
    pub event: Event,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct ObservationFields {
    pub position: usize,
    pub timestamp_ms: Option<i64>,
    pub id: Option<String>,
    pub parent_id: Option<String>,
    pub scope: Scope,
}

impl Observation {
    pub(crate) fn parse(line: &str, position: usize) -> anyhow::Result<Option<Self>> {
        let record: Record<'_> = serde_json::from_str(line)?;
        ensure!(
            record.kind.contains('.') && record.data.get().starts_with('{'),
            "expected a namespaced GitHub Agentic Workflows event with an object data field"
        );
        let data = record.data.get();
        let event = match record.kind.as_str() {
            "session.init" => Event::Init(serde_json::from_str(data)?),
            "user.message" => Event::User(serde_json::from_str(data)?),
            "assistant.message" => Event::Assistant(serde_json::from_str(data)?),
            "assistant.reasoning" => Event::Reasoning(serde_json::from_str(data)?),
            "assistant.refusal" => Event::Refusal(serde_json::from_str(data)?),
            "tool.execution_start" => Event::ToolStart(serde_json::from_str(data)?),
            "tool.execution_complete" => Event::ToolComplete(serde_json::from_str(data)?),
            "context.inference" => Event::Inference(serde_json::from_str(data)?),
            "session.result" => Event::Result(serde_json::from_str(data)?),
            "session.error" => Event::Error(serde_json::from_str(data)?),
            "agent.execution" => Event::Execution(serde_json::from_str(data)?),
            "session.format"
                if record
                    .provenance
                    .as_ref()
                    .and_then(|provenance| provenance.component.as_deref())
                    == Some("collector") =>
            {
                bail!("use agent-session.jsonl from the GitHub Agentic Workflows agent artifact")
            }
            _ => return Ok(None),
        };
        let mut scope: Scope =
            serde_json::from_str(data).with_context(|| format!("decode {} scope", record.kind))?;
        let archival_clock = scope.message_metadata.take();
        Ok(Some(Self {
            fields: ObservationFields {
                position,
                timestamp_ms: record
                    .provenance
                    .and_then(|value| value.timestamp_ms)
                    .and_then(timestamp_milliseconds)
                    .or_else(|| record.timestamp.as_ref().and_then(Timestamp::millis))
                    .or_else(|| {
                        // Pi's message clocks survive in native or archival metadata.
                        [record.message, archival_clock]
                            .into_iter()
                            .flatten()
                            .find_map(|message| message.millis())
                    }),
                id: record.id,
                parent_id: record.parent_id,
                scope,
            },
            event,
        }))
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "type", content = "data")]
pub(crate) enum Event {
    Init(SessionInfo),
    User(Message),
    Assistant(Message),
    Reasoning(Message),
    Refusal(Refusal),
    ToolStart(ToolStart),
    ToolComplete(ToolComplete),
    Inference(Inference),
    Result(SessionResult),
    Error(SessionError),
    Execution(Execution),
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SessionInfo {
    pub source_engine: Option<String>,
    pub agent_version: Option<String>,
    pub claude_code_version: Option<String>,
    pub copilot_version: Option<String>,
    pub model: Option<String>,
    pub provider: Option<String>,
    pub cwd: Option<String>,
    pub start_time: Option<String>,
}

/// A completed artifact can establish identity and initialization metadata
/// before its first conversation event is sent to the daemon.
#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct SessionStart {
    pub native_session_id: Option<String>,
    pub start_ms: Option<i64>,
    pub info: SessionInfo,
}

impl SessionInfo {
    pub(crate) fn version(&self) -> Option<&str> {
        self.agent_version
            .as_deref()
            .or(self.claude_code_version.as_deref())
            .or(self.copilot_version.as_deref())
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct Message {
    // Native content can be a string or an engine-specific structured payload.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub content: Option<Value>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Refusal {
    pub reason: String,
    #[serde(flatten)]
    pub message: Message,
    pub policy_category: Option<String>,
    pub explanation: Option<String>,
}

#[derive(Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ToolStart {
    pub tool_call_id: Option<String>,
    pub tool_name: Option<String>,
    // Both fields accept arbitrary tool arguments. A present null input wins
    // over the legacy parameters field, just like any other explicit value.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub input: Option<Value>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub parameters: Option<Value>,
    pub command: Option<String>,
    pub mcp_server_name: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ToolComplete {
    pub tool_call_id: Option<String>,
    pub tool_name: Option<String>,
    pub success: Option<bool>,
    // Tool return values and error details may have arbitrary native shapes.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub output: Option<Value>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub result: Option<Value>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_present"
    )]
    pub structured_content: Option<Value>,
    pub error: Option<Value>,
    pub duration_ms: Option<f64>,
    pub exit_code: Option<i64>,
    pub status: Option<String>,
    #[serde(rename = "is_error")]
    pub snake_is_error: Option<bool>,
    pub is_error: Option<bool>,
    pub mcp_server_name: Option<String>,
    pub output_truncated: Option<bool>,
}

impl ToolComplete {
    pub(crate) fn failed(&self) -> bool {
        self.success == Some(false)
            || self.is_error == Some(true)
            || self.snake_is_error == Some(true)
            || self.exit_code.is_some_and(|code| code != 0)
            || self.status.as_deref().is_some_and(|status| {
                matches!(status, "error" | "failed" | "cancelled" | "canceled")
            })
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Inference {
    pub call_id: String,
    pub agent_id: String,
    pub conversation_id: String,
    pub model: Option<String>,
    pub provider: Option<String>,
    pub purpose: String,
    pub status: String,
    pub duration_ms: Option<f64>,
    pub usage: Usage,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SessionResult {
    pub num_turns: Option<u64>,
    pub duration_ms: Option<f64>,
    pub total_cost_usd: Option<f64>,
    pub status: Option<String>,
    pub usage: Option<Usage>,
    // The spec explicitly permits both text and provider-specific objects.
    pub errors: Option<Vec<Value>>,
    pub is_error: Option<bool>,
    #[serde(rename = "is_error")]
    pub snake_is_error: Option<bool>,
    // Claude can put its final answer here without a matching message.
    #[serde(default, deserialize_with = "deserialize_text")]
    pub result: Option<String>,
}

fn deserialize_text<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Text {
        String(String),
        Other(serde::de::IgnoredAny),
    }

    Ok(match Text::deserialize(deserializer)? {
        Text::String(text) => Some(text),
        Text::Other(_) => None,
    })
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SessionError {
    pub message: Option<String>,
    pub severity: Option<String>,
    pub error_type: Option<String>,
    // Native diagnostic values are open-ended.
    pub error: Option<Value>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Execution {
    pub exit_code: Option<u8>,
}

pub(crate) fn parse_timestamp(timestamp: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(timestamp)
        .ok()
        .map(|date| date.timestamp_millis())
}

pub(crate) fn milliseconds(value: f64) -> Option<i64> {
    (value.is_finite() && (0.0..=9_007_199_254_740_991.0).contains(&value))
        .then(|| value.round() as i64)
}

fn timestamp_milliseconds(value: f64) -> Option<i64> {
    (value.abs() <= 8_640_000_000_000_000.0).then(|| value.trunc() as i64)
}
