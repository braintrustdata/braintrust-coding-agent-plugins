//! Private invocation-local OTLP/HTTP protobuf receiver for Devin.

use crate::translate::devin::telemetry::{Kind, Record};
use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{header, StatusCode},
    routing::post,
    Router,
};
use opentelemetry_proto::tonic::{
    collector::logs::v1::ExportLogsServiceRequest, common::v1::any_value::Value,
    logs::v1::LogRecord,
};
use prost::Message;
use std::{collections::BTreeMap, sync::Arc};
use tokio::{net::TcpListener, sync::Mutex, task::JoinHandle};

const MAX_BATCH_BYTES: usize = 2 * 1024 * 1024;
const MAX_RUN_BYTES: usize = 16 * 1024 * 1024;

pub(super) struct Receiver {
    pub url: String,
    state: Arc<Mutex<Buffer>>,
    server: JoinHandle<std::io::Result<()>>,
}

#[derive(Default)]
struct Buffer {
    bytes: usize,
    records: Vec<Record>,
}

impl Receiver {
    pub async fn start() -> anyhow::Result<Self> {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let path = format!("/{}/v1/logs", uuid::Uuid::new_v4());
        let url = format!("http://{}{path}", listener.local_addr()?);
        let state = Arc::new(Mutex::new(Buffer::default()));
        let router = Router::new()
            .route(&path, post(collect))
            .layer(DefaultBodyLimit::max(MAX_BATCH_BYTES))
            .with_state(state.clone());
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        Ok(Self { url, state, server })
    }

    pub async fn take(&self) -> Vec<Record> {
        std::mem::take(&mut self.state.lock().await.records)
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn collect(
    State(state): State<Arc<Mutex<Buffer>>>,
    bytes: Bytes,
) -> (StatusCode, [(header::HeaderName, &'static str); 1]) {
    // The default ExportLogsServiceResponse has an empty protobuf encoding.
    let response = [(header::CONTENT_TYPE, "application/x-protobuf")];
    // Keep the parse boundary bounded even when called without Axum's extractor.
    if bytes.len() > MAX_BATCH_BYTES {
        return (StatusCode::PAYLOAD_TOO_LARGE, response);
    }
    let mut state = state.lock().await;
    if bytes.len() > MAX_RUN_BYTES - state.bytes {
        tracing::warn!("Devin local telemetry exceeded the capture limit");
        return (StatusCode::PAYLOAD_TOO_LARGE, response);
    }
    let Ok(batch) = ExportLogsServiceRequest::decode(bytes.as_ref()) else {
        return (StatusCode::BAD_REQUEST, response);
    };
    state.bytes += bytes.len();
    state.records.extend(records(batch));
    (StatusCode::OK, response)
}

fn records(batch: ExportLogsServiceRequest) -> impl Iterator<Item = Record> {
    batch
        .resource_logs
        .into_iter()
        .flat_map(|resource| resource.scope_logs)
        .filter(|scope| {
            scope
                .scope
                .as_ref()
                .is_some_and(|scope| scope.name == "ai.devin.local.events")
        })
        .flat_map(|scope| scope.log_records)
        .filter_map(decode_record)
}

fn decode_record(log: LogRecord) -> Option<Record> {
    let mut attributes: BTreeMap<_, _> = log
        .attributes
        .into_iter()
        .filter_map(|attribute| Some((attribute.key, attribute.value?.value?)))
        .collect();
    let mut take_text = |name| match attributes.remove(name) {
        Some(Value::StringValue(value)) if value.len() <= 128 * 1024 => Some(value),
        _ => None,
    };
    let kind = match take_text("event.name")?.as_str() {
        "session_start" => Kind::SessionStart,
        "user_prompt" => Kind::UserPrompt,
        "api_request" => Kind::ApiRequest,
        "api_error" => Kind::ApiError,
        "assistant_response" => Kind::AssistantResponse,
        "tool_decision" => Kind::ToolDecision,
        "tool_result" => Kind::ToolResult,
        "session_end" => Kind::SessionEnd,
        _ => return None,
    };
    let mut record = Record {
        kind,
        session_id: take_text("session.id")?,
        user_id: take_text("user.id"),
        prompt_id: take_text("prompt.id"),
        agent_id: take_text("devin.agent_id"),
        parent_agent_id: take_text("devin.parent_agent_id"),
        model: take_text("model"),
        usage_model: take_text("usage.model"),
        provider: take_text("gen_ai.provider.name").or_else(|| take_text("provider")),
        request_id: take_text("request_id"),
        tool_use_id: take_text("tool_use_id"),
        tool_name: take_text("tool_name"),
        decision: take_text("decision"),
        source: take_text("source"),
        error: take_text("error"),
        error_type: take_text("error_type"),
        error_kind: take_text("error_kind"),
        prompt: take_text("prompt"),
        response: take_text("response"),
        tool_input: take_text("tool_input"),
        tool_output: take_text("tool_output"),
        reason: take_text("reason"),
        timestamp_ms: (log.time_unix_nano != 0).then_some((log.time_unix_nano / 1_000_000) as i64),
        ..Record::default()
    };
    let integer = |name| match attributes.get(name)? {
        Value::IntValue(value) => Some(*value),
        _ => None,
    };
    let unsigned = |name| u64::try_from(integer(name)?).ok();
    let number = |name| match attributes.get(name)? {
        Value::DoubleValue(value) if value.is_finite() => Some(*value),
        Value::IntValue(value) => Some(*value as f64),
        _ => None,
    };

    record.sequence = unsigned("event.sequence")?;
    record.duration_ms = integer("duration_ms");
    record.input_tokens = unsigned("input_tokens");
    record.output_tokens = unsigned("output_tokens");
    record.cache_read_tokens = unsigned("cache_read_tokens");
    record.cache_creation_tokens = unsigned("cache_creation_tokens");
    record.acu = number("usage.acu");
    record.agent_messages = number("usage.agent_messages");
    record.success = match attributes.get("success") {
        Some(Value::BoolValue(value)) => Some(*value),
        Some(Value::StringValue(value)) => value.parse().ok(),
        _ => None,
    };
    (!record.local_session_id().is_empty()).then_some(record)
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::{
        common::v1::{AnyValue, InstrumentationScope, KeyValue},
        logs::v1::{ResourceLogs, ScopeLogs},
    };

    #[tokio::test]
    async fn enforces_batch_and_run_limits_before_decoding() {
        let state = Arc::new(Mutex::new(Buffer::default()));
        let oversized = Bytes::from(vec![0; MAX_BATCH_BYTES + 1]);
        assert_eq!(
            collect(State(state.clone()), oversized).await.0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        let valid = Bytes::from(
            ExportLogsServiceRequest {
                resource_logs: vec![ResourceLogs::default()],
            }
            .encode_to_vec(),
        );
        state.lock().await.bytes = MAX_RUN_BYTES - valid.len();
        assert_eq!(
            collect(State(state.clone()), valid.clone()).await.0,
            StatusCode::OK
        );
        assert_eq!(
            collect(State(state.clone()), valid).await.0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        assert_eq!(state.lock().await.bytes, MAX_RUN_BYTES);
    }

    #[tokio::test]
    async fn accepts_protobuf_and_preserves_devin_attributes() {
        fn attr(key: &str, value: Value) -> KeyValue {
            KeyValue {
                key: key.into(),
                value: Some(AnyValue { value: Some(value) }),
                ..KeyValue::default()
            }
        }
        let batch = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    scope: Some(InstrumentationScope {
                        name: "ai.devin.local.events".into(),
                        ..InstrumentationScope::default()
                    }),
                    log_records: vec![
                        LogRecord {
                            time_unix_nano: 1796752923294128000,
                            attributes: vec![
                                attr("event.name", Value::StringValue("api_request".into())),
                                attr("event.sequence", Value::IntValue(2)),
                                attr("session.id", Value::StringValue("test:session".into())),
                                attr("user.id", Value::StringValue("test".into())),
                                attr("duration_ms", Value::IntValue(7046)),
                                attr("usage.agent_messages", Value::DoubleValue(1.0)),
                                attr("usage.acu", Value::DoubleValue(0.0014)),
                                attr("usage.model", Value::StringValue("SWE-2 Medium".into())),
                                attr(
                                    "gen_ai.provider.name",
                                    Value::StringValue("cognition".into()),
                                ),
                            ],
                            ..LogRecord::default()
                        },
                        LogRecord {
                            time_unix_nano: 1796752924924503000,
                            attributes: vec![
                                attr("event.name", Value::StringValue("tool_result".into())),
                                attr("event.sequence", Value::IntValue(6)),
                                attr("session.id", Value::StringValue("session".into())),
                                attr("success", Value::StringValue("true".into())),
                            ],
                            ..LogRecord::default()
                        },
                    ],
                    ..ScopeLogs::default()
                }],
                ..ResourceLogs::default()
            }],
        };
        let state = Arc::new(Mutex::new(Buffer::default()));
        assert_eq!(
            collect(
                State(state.clone()),
                Bytes::from_static(br#"{"resourceLogs":[]}"#)
            )
            .await
            .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            collect(State(state.clone()), Bytes::from(batch.encode_to_vec()))
                .await
                .0,
            StatusCode::OK
        );
        let state = state.lock().await;
        let records = &state.records;
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].local_session_id(), "session");
        assert_eq!(records[0].duration_ms, Some(7046));
        assert_eq!(records[0].agent_messages, Some(1.0));
        assert_eq!(records[0].usage_model.as_deref(), Some("SWE-2 Medium"));
        assert_eq!(records[0].provider.as_deref(), Some("cognition"));
        assert_eq!(records[1].success, Some(true));
    }
}
