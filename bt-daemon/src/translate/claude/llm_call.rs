//! One native model request, including streamed output and monotonic usage.
use super::{decode, parse_timestamp_ms, string_field};
use crate::agents::usage::SnakeCaseUsage;
use crate::translate::{Exchange, Messages, SpanRow, SpanType};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

#[derive(Serialize, Deserialize)]
pub(super) struct LlmCall {
    pub(super) request_id: String,
    pub(super) inherited: bool,
    model: String,
    start_ms: Option<i64>,
    end_ms: Option<i64>,
    input: Messages,
    /// The response as the conversation holds it, for the next request.
    #[serde(skip)]
    history_output: Option<std::sync::Arc<Value>>,
    text: Vec<String>,
    #[serde(default)]
    thinking: Vec<String>,
    #[serde(default)]
    reasoning_tokens: Option<u64>,
    tool_calls: Vec<Value>,
    prompt_tokens: u64,
    completion_tokens: u64,
    cache_creation_tokens: u64,
    cache_creation_5m_tokens: u64,
    cache_creation_1h_tokens: u64,
    cache_read_tokens: u64,
    error: Option<String>,
    api_error_status: Option<u64>,
}

impl LlmCall {
    pub(super) fn new(
        request_id: String,
        start_ms: Option<i64>,
        input: Messages,
        inherited: bool,
    ) -> Self {
        Self {
            request_id,
            inherited,
            model: "claude".into(),
            start_ms,
            end_ms: start_ms,
            input,
            history_output: None,
            text: Vec::new(),
            thinking: Vec::new(),
            reasoning_tokens: None,
            tool_calls: Vec::new(),
            prompt_tokens: 0,
            completion_tokens: 0,
            cache_creation_tokens: 0,
            cache_creation_5m_tokens: 0,
            cache_creation_1h_tokens: 0,
            cache_read_tokens: 0,
            error: None,
            api_error_status: None,
        }
    }

    pub(super) fn observe(&mut self, record: &Value) {
        if let Some(timestamp) = parse_timestamp_ms(record) {
            self.start_ms.get_or_insert(timestamp);
            self.end_ms = self.end_ms.max(Some(timestamp));
        }
        if record
            .get("isApiErrorMessage")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            self.error = string_field(record, "error")
                .or_else(|| {
                    record
                        .pointer("/message/content")
                        .and_then(Value::as_array)
                        .and_then(|content| {
                            content.iter().find_map(|block| {
                                (block.get("type").and_then(Value::as_str) == Some("text"))
                                    .then(|| block.get("text").and_then(Value::as_str))
                                    .flatten()
                            })
                        })
                        .map(str::to_owned)
                })
                .or_else(|| Some("Claude API error".into()));
            self.api_error_status = record.get("apiErrorStatus").and_then(Value::as_u64);
        }
        let Some(message) = record.get("message") else {
            return;
        };
        if let Some(model) = string_field(message, "model") {
            self.model = model;
        }
        if let Some(content) = message.get("content").and_then(Value::as_array) {
            for block in content {
                match block.get("type").and_then(Value::as_str) {
                    Some("text") => {
                        if let Some(text) = block.get("text").and_then(Value::as_str) {
                            if !self.text.iter().any(|seen| seen == text) {
                                self.text.push(text.to_string());
                            }
                        }
                    }
                    Some("thinking") => {
                        #[derive(Deserialize)]
                        struct ThinkingBlock<'a> {
                            thinking: Option<&'a str>,
                        }
                        if let Some(text) = ThinkingBlock::deserialize(block)
                            .ok()
                            .and_then(|block| block.thinking)
                            .filter(|text| !text.is_empty())
                        {
                            if !self.thinking.iter().any(|seen| seen == text) {
                                self.thinking.push(text.to_owned());
                            }
                        }
                    }
                    Some("tool_use") => {
                        let arguments =
                            serde_json::to_string(block.get("input").unwrap_or(&Value::Null))
                                .unwrap_or_else(|_| "{}".into());
                        let call = json!({
                            "id": block.get("id").cloned().unwrap_or(Value::Null),
                            "type": "function",
                            "function": {
                                "name": block.get("name").cloned().unwrap_or(Value::Null),
                                "arguments": arguments
                            }
                        });
                        if !self.tool_calls.contains(&call) {
                            self.tool_calls.push(call);
                        }
                    }
                    _ => {}
                }
            }
        }
        #[derive(Deserialize)]
        struct UsageRecord {
            message: Option<UsageMessage>,
        }
        #[derive(Deserialize)]
        struct UsageMessage {
            usage: Option<SnakeCaseUsage>,
        }
        if let Some(usage) = decode::<UsageRecord>(record)
            .and_then(|record| record.message)
            .and_then(|message| message.usage)
        {
            self.prompt_tokens = self.prompt_tokens.max(usage.input_tokens.unwrap_or(0));
            self.completion_tokens = self.completion_tokens.max(usage.output_tokens.unwrap_or(0));
            if let Some(tokens) = usage
                .output_tokens_details
                .and_then(|details| details.thinking_tokens)
            {
                self.reasoning_tokens = Some(
                    self.reasoning_tokens
                        .map_or(tokens, |prev| prev.max(tokens)),
                );
            }
            self.cache_creation_tokens = self
                .cache_creation_tokens
                .max(usage.cache_creation_input_tokens.unwrap_or(0));
            self.cache_read_tokens = self
                .cache_read_tokens
                .max(usage.cache_read_input_tokens.unwrap_or(0));
            if let Some(cache) = usage.cache_creation {
                self.cache_creation_5m_tokens = self
                    .cache_creation_5m_tokens
                    .max(cache.ephemeral_5m_input_tokens.unwrap_or(0));
                self.cache_creation_1h_tokens = self
                    .cache_creation_1h_tokens
                    .max(cache.ephemeral_1h_input_tokens.unwrap_or(0));
            }
        }
    }

    pub(super) fn set_history_output(&mut self, message: std::sync::Arc<Value>) {
        self.history_output = Some(message);
    }

    pub(super) fn output_message(&self) -> Value {
        let mut output = json!({ "role": "assistant", "content": self.text.join("\n") });
        if !self.tool_calls.is_empty() {
            output["tool_calls"] = json!(self.tool_calls);
        }
        if !self.thinking.is_empty() {
            output["reasoning"] = json!([{"id":"reasoning","content":self.thinking.join("\n")}]);
        }
        output
    }

    pub(super) fn into_row(self, span_id: String, root_span_id: String, parent: String) -> SpanRow {
        let has_split = self.cache_creation_5m_tokens > 0 || self.cache_creation_1h_tokens > 0;
        let creation = if has_split {
            self.cache_creation_5m_tokens + self.cache_creation_1h_tokens
        } else {
            self.cache_creation_tokens
        };
        let prompt = self.prompt_tokens + self.cache_read_tokens + creation;
        let mut metrics = Map::new();
        metrics.insert("prompt_tokens".into(), json!(prompt));
        metrics.insert("completion_tokens".into(), json!(self.completion_tokens));
        metrics.insert("tokens".into(), json!(prompt + self.completion_tokens));
        if let Some(tokens) = self.reasoning_tokens {
            metrics.insert("completion_reasoning_tokens".into(), json!(tokens));
        }
        metrics.insert("prompt_cached_tokens".into(), json!(self.cache_read_tokens));
        if has_split {
            metrics.insert(
                "prompt_cache_creation_5m_tokens".into(),
                json!(self.cache_creation_5m_tokens),
            );
            metrics.insert(
                "prompt_cache_creation_1h_tokens".into(),
                json!(self.cache_creation_1h_tokens),
            );
        } else {
            metrics.insert(
                "prompt_cache_creation_tokens".into(),
                json!(self.cache_creation_tokens),
            );
        }
        let output = self.output_message();
        let mut metadata = Map::new();
        metadata.insert("model".into(), json!(self.model));
        metadata.insert("request_id".into(), json!(self.request_id));
        if let Some(status) = self.api_error_status {
            metadata.insert("api_error_status".into(), json!(status));
        }
        // A native assistant record is an observation of the response. A
        // single timestamp identifies when it occurred but gives no duration.
        let end_ms = self
            .start_ms
            .zip(self.end_ms)
            .and_then(|(start, end)| (end > start).then_some(end));
        SpanRow {
            span_id,
            root_span_id,
            parent_span_ids: vec![parent],
            name: self.model.clone(),
            span_type: SpanType::Llm,
            start_ms: self.start_ms,
            end_ms,
            finished_without_end: end_ms.is_none(),
            message_history: Some(Exchange::new(self.input).with_output(self.history_output)),
            output: Some(output),
            metadata: Some(Value::Object(metadata)),
            metrics: Some(Value::Object(metrics)),
            error: self.error,
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_call_keeps_its_event_time_without_a_measured_end() {
        let mut call = LlmCall::new("request".into(), Some(1000), Messages::default(), false);
        call.observe(&json!({
            "timestamp": "1970-01-01T00:00:01.000Z",
            "message": {"usage": {"output_tokens": 5}}
        }));
        let row = call.into_row("span".into(), "root".into(), "turn".into());
        assert_eq!(row.start_ms, Some(1000));
        assert_eq!(row.end_ms, None);
        assert!(row.is_finished());
        assert_eq!(row.metrics.unwrap()["completion_tokens"], 5);
    }

    #[test]
    fn completed_call_keeps_distinct_response_timestamps() {
        let mut call = LlmCall::new("request".into(), Some(1000), Messages::default(), false);
        call.observe(&json!({"timestamp": "1970-01-01T00:00:02.000Z"}));
        let row = call.into_row("span".into(), "root".into(), "turn".into());
        assert_eq!(row.start_ms, Some(1000));
        assert_eq!(row.end_ms, Some(2000));
        assert!(row.is_finished());
    }
}
