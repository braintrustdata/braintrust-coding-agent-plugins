//! Private invocation-local OTLP/HTTP JSON receiver for Devin.

use crate::translate::devin::telemetry::{Kind, Record};
use axum::{
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::StatusCode,
    routing::post,
    Router,
};
use serde::Deserialize;
use serde_json::{Map, Value};
use std::sync::Arc;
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
) -> (StatusCode, &'static str) {
    // Keep the parse boundary bounded even when called without Axum's extractor.
    if bytes.len() > MAX_BATCH_BYTES {
        return (StatusCode::PAYLOAD_TOO_LARGE, "{}");
    }
    let mut state = state.lock().await;
    if bytes.len() > MAX_RUN_BYTES - state.bytes {
        tracing::warn!("Devin local telemetry exceeded the capture limit");
        return (StatusCode::PAYLOAD_TOO_LARGE, "{}");
    }
    let Ok(batch) = serde_json::from_slice::<Batch>(&bytes) else {
        return (StatusCode::BAD_REQUEST, "{}");
    };
    state.bytes += bytes.len();
    state.records.extend(batch.records());
    (StatusCode::OK, "{}")
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Batch {
    resource_logs: Vec<ResourceLogs>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResourceLogs {
    scope_logs: Vec<ScopeLogs>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScopeLogs {
    scope: Scope,
    log_records: Vec<Log>,
}

#[derive(Deserialize)]
struct Scope {
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Log {
    time_unix_nano: Option<String>,
    attributes: Vec<Attribute>,
}

#[derive(Deserialize)]
struct Attribute {
    key: String,
    value: AnyValue,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
enum AnyValue {
    StringValue(String),
    IntValue(String),
    DoubleValue(f64),
    BoolValue(bool),
    #[serde(other)]
    Other,
}

impl Batch {
    fn records(self) -> impl Iterator<Item = Record> {
        self.resource_logs
            .into_iter()
            .flat_map(|resource| resource.scope_logs)
            .filter(|scope| scope.scope.name == "ai.devin.local.events")
            .flat_map(|scope| scope.log_records)
            .filter_map(Log::record)
    }
}

impl Log {
    fn record(self) -> Option<Record> {
        let mut attributes = Map::new();
        for Attribute { key, value } in self.attributes {
            let value = match value {
                AnyValue::StringValue(s) if s.len() <= 128 * 1024 => Value::String(s),
                AnyValue::IntValue(s) => Value::from(s.parse::<i64>().ok()?),
                AnyValue::DoubleValue(n) => Value::from(n),
                AnyValue::BoolValue(b) => Value::Bool(b),
                _ => continue,
            };
            attributes.insert(key, value);
        }
        let mut record: Record = serde_json::from_value(Value::Object(attributes)).ok()?;
        if record.kind == Kind::Other || record.local_session_id().is_empty() {
            return None;
        }
        record.timestamp_ms = self
            .time_unix_nano?
            .parse::<i64>()
            .ok()
            .map(|ns| ns / 1_000_000);
        Some(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn enforces_batch_and_run_limits_before_decoding() {
        let state = Arc::new(Mutex::new(Buffer::default()));
        let oversized = Bytes::from(vec![b' '; MAX_BATCH_BYTES + 1]);
        assert_eq!(
            collect(State(state.clone()), oversized).await.0,
            StatusCode::PAYLOAD_TOO_LARGE,
        );

        let valid = Bytes::from_static(br#"{"resourceLogs":[]}"#);
        state.lock().await.bytes = MAX_RUN_BYTES - valid.len();
        assert_eq!(
            collect(State(state.clone()), valid.clone()).await.0,
            StatusCode::OK
        );
        assert_eq!(
            collect(State(state.clone()), valid).await.0,
            StatusCode::PAYLOAD_TOO_LARGE,
        );
        assert_eq!(state.lock().await.bytes, MAX_RUN_BYTES);
    }

    #[test]
    fn decodes_observed_devin_model_and_tool_attribute_types() {
        let batch: Batch = serde_json::from_value(serde_json::json!({
            "resourceLogs":[{"scopeLogs":[{
                "scope":{"name":"ai.devin.local.events"},
                "logRecords":[
                    {"timeUnixNano":"1796752923294128000","attributes":[
                        {"key":"event.name","value":{"stringValue":"api_request"}},
                        {"key":"event.sequence","value":{"intValue":"2"}},
                        {"key":"session.id","value":{"stringValue":"test:session"}},
                        {"key":"user.id","value":{"stringValue":"test"}},
                        {"key":"duration_ms","value":{"intValue":"7046"}},
                        {"key":"usage.agent_messages","value":{"doubleValue":1.0}},
                        {"key":"usage.acu","value":{"doubleValue":0.0014}}
                    ]},
                    {"timeUnixNano":"1796752924924503000","attributes":[
                        {"key":"event.name","value":{"stringValue":"tool_result"}},
                        {"key":"event.sequence","value":{"intValue":"6"}},
                        {"key":"session.id","value":{"stringValue":"session"}},
                        {"key":"success","value":{"stringValue":"true"}}
                    ]}
                ]
            }]}]
        }))
        .unwrap();
        let records: Vec<_> = batch.records().collect();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].local_session_id(), "session");
        assert_eq!(records[0].duration_ms, Some(7046));
        assert_eq!(records[0].agent_messages, Some(1.0));
        assert_eq!(records[1].success, Some(true));
    }
}
