use super::{decode_json_body, json_response, raw_response, sse, MockReply, RequestContext};
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::Router;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct OpenAiRequest {
    pub body: Value,
}

impl OpenAiRequest {
    pub fn model(&self) -> Option<&str> {
        self.body["model"].as_str()
    }

    pub fn contains_text(&self, text: &str) -> bool {
        self.body.to_string().contains(text)
    }

    pub fn has_function_output(&self, call_id: &str) -> bool {
        self.body["input"].as_array().is_some_and(|items| {
            items
                .iter()
                .any(|item| item["type"] == "function_call_output" && item["call_id"] == call_id)
        })
    }

    pub fn tool_names(&self) -> Vec<&str> {
        self.body["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|tool| tool["name"].as_str())
            .collect()
    }
}

#[derive(Debug, Clone)]
pub enum OpenAiTurn {
    Text {
        text: String,
        input_tokens: u64,
        output_tokens: u64,
    },
    ToolCall {
        call_id: String,
        name: String,
        arguments: Value,
        input_tokens: u64,
        output_tokens: u64,
    },
    Events(Vec<Value>),
}

impl OpenAiTurn {
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text {
            text: text.into(),
            input_tokens: 10,
            output_tokens: 5,
        }
    }

    pub fn tool_call(
        call_id: impl Into<String>,
        name: impl Into<String>,
        arguments: Value,
    ) -> Self {
        Self::ToolCall {
            call_id: call_id.into(),
            name: name.into(),
            arguments,
            input_tokens: 10,
            output_tokens: 5,
        }
    }

    fn events(self, response_index: usize) -> Vec<Value> {
        let response_id = format!("resp_mock_{response_index}");
        let created = json!({
            "type": "response.created",
            "response": {"id": response_id}
        });
        match self {
            Self::Text {
                text,
                input_tokens,
                output_tokens,
            } => vec![
                created,
                json!({
                    "type": "response.output_item.added",
                    "output_index": 0,
                    "item": {
                        "type": "message",
                        "role": "assistant",
                        "id": format!("msg_mock_{response_index}"),
                        "status": "in_progress",
                        "content": []
                    }
                }),
                json!({
                    "type": "response.content_part.added",
                    "item_id": format!("msg_mock_{response_index}"),
                    "output_index": 0,
                    "content_index": 0,
                    "part": {"type": "output_text", "text": "", "annotations": []}
                }),
                json!({
                    "type": "response.output_text.delta",
                        "item_id": format!("msg_mock_{response_index}"),
                        "output_index": 0,
                        "content_index": 0,
                    "delta": text.clone()
                }),
                json!({
                    "type": "response.output_text.done",
                    "item_id": format!("msg_mock_{response_index}"),
                    "output_index": 0,
                    "content_index": 0,
                    "text": text.clone()
                }),
                json!({
                    "type": "response.content_part.done",
                    "item_id": format!("msg_mock_{response_index}"),
                    "output_index": 0,
                    "content_index": 0,
                    "part": {
                        "type": "output_text",
                        "text": text.clone(),
                        "annotations": []
                    }
                }),
                json!({
                    "type": "response.output_item.done",
                    "output_index": 0,
                    "item": {
                        "type": "message",
                        "role": "assistant",
                        "id": format!("msg_mock_{response_index}"),
                        "status": "completed",
                        "content": [{
                            "type": "output_text",
                            "text": text,
                            "annotations": []
                        }]
                    }
                }),
                completed(&response_id, input_tokens, output_tokens),
            ],
            Self::ToolCall {
                call_id,
                name,
                arguments,
                input_tokens,
                output_tokens,
            } => {
                let item_id = format!("fc_mock_{response_index}");
                let arguments = arguments.to_string();
                vec![
                    created,
                    json!({
                        "type": "response.output_item.added",
                        "output_index": 0,
                        "item": {
                            "type": "function_call",
                            "id": item_id,
                            "call_id": call_id,
                            "name": name,
                            "arguments": "",
                            "status": "in_progress"
                        }
                    }),
                    json!({
                        "type": "response.function_call_arguments.delta",
                        "item_id": item_id,
                        "output_index": 0,
                        "delta": arguments
                    }),
                    json!({
                        "type": "response.function_call_arguments.done",
                        "item_id": item_id,
                        "output_index": 0,
                        "arguments": arguments
                    }),
                    json!({
                        "type": "response.output_item.done",
                        "output_index": 0,
                        "item": {
                            "type": "function_call",
                            "id": item_id,
                            "call_id": call_id,
                            "name": name,
                            "arguments": arguments,
                            "status": "completed"
                        }
                    }),
                    completed(&response_id, input_tokens, output_tokens),
                ]
            }
            Self::Events(events) => events,
        }
    }
}

fn completed(id: &str, input_tokens: u64, output_tokens: u64) -> Value {
    json!({
        "type": "response.completed",
        "response": {
            "id": id,
            "usage": {
                "input_tokens": input_tokens,
                "input_tokens_details": {"cached_tokens": 0},
                "output_tokens": output_tokens,
                "output_tokens_details": {"reasoning_tokens": 0},
                "total_tokens": input_tokens + output_tokens
            }
        }
    })
}

type Handler =
    dyn Fn(RequestContext, OpenAiRequest) -> MockReply<OpenAiTurn> + Send + Sync + 'static;

struct MockState {
    handler: Arc<Handler>,
    requests: Mutex<Vec<OpenAiRequest>>,
    next_index: AtomicUsize,
    response_delays: Mutex<HashMap<usize, Duration>>,
}

pub struct OpenAiMock {
    state: Arc<MockState>,
}

impl OpenAiMock {
    pub fn new<H>(handler: H) -> Self
    where
        H: Fn(RequestContext, OpenAiRequest) -> MockReply<OpenAiTurn> + Send + Sync + 'static,
    {
        let state = Arc::new(MockState {
            handler: Arc::new(handler),
            requests: Mutex::new(Vec::new()),
            next_index: AtomicUsize::new(0),
            response_delays: Mutex::new(HashMap::new()),
        });
        Self { state }
    }

    /// Hold one response before it starts streaming, as a slow model
    /// generation would, without blocking the runtime other requests share.
    #[allow(dead_code, reason = "Only some integration test binaries use it.")]
    pub fn with_response_delay(self, request_index: usize, delay: Duration) -> Self {
        self.state
            .response_delays
            .lock()
            .expect("delay lock")
            .insert(request_index, delay);
        self
    }

    pub fn router(&self) -> Router {
        Self::inference_routes()
            .route("/v1/models", get(models))
            .route("/v1/responses", post(responses))
            .with_state(Arc::clone(&self.state))
    }

    pub fn grok_router(&self) -> Router {
        Self::inference_routes()
            .route("/", get(grok_models))
            .route("/v1/api-key", get(grok_models))
            .route("/v1/models", get(grok_models))
            .route("/v1/responses", post(complete_responses))
            .with_state(Arc::clone(&self.state))
    }

    fn inference_routes() -> Router<Arc<MockState>> {
        Router::new()
            .route("/muse-code/models", get(models))
            .route("/responses", post(complete_responses))
            .route("/v1/chat/completions", post(chat_completions))
            .route("/backend-api/plugins/featured", get(featured_plugins))
    }

    pub fn requests(&self) -> Vec<OpenAiRequest> {
        self.state.requests.lock().expect("request lock").clone()
    }
}

async fn models() -> axum::Json<Value> {
    axum::Json(json!({
        "object": "list",
        "data": [{"id": "mock-model", "object": "model", "owned_by": "mock",
            "metadata": {"muse-code": {"release_date": "2026-01-01", "is_hidden": false,
                "limit": {"context": 1000000, "output": 1024}}}}]
    }))
}

async fn grok_models() -> axum::Json<Value> {
    axum::Json(json!({
        "object": "list",
        "data": [{"id": "grok-4.1-fast", "object": "model", "owned_by": "xai"}]
    }))
}

async fn featured_plugins() -> axum::Json<Value> {
    axum::Json(json!([]))
}

// Muse and Grok use the complete Responses envelope, including sequence numbers.
// The default router still exercises the sparse response path.
async fn complete_responses(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    respond(state, headers, body, true).await
}

async fn responses(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    respond(state, headers, body, false).await
}

async fn respond(
    state: Arc<MockState>,
    headers: HeaderMap,
    body: Bytes,
    complete: bool,
) -> axum::response::Response {
    let body = match decode_json_body(&headers, &body) {
        Ok(body) => body,
        Err(error) => return json_response(StatusCode::BAD_REQUEST, json!({"error": error})),
    };
    let request = OpenAiRequest { body };
    state
        .requests
        .lock()
        .expect("request lock")
        .push(request.clone());
    let index = state.next_index.fetch_add(1, Ordering::SeqCst);
    let delay = state
        .response_delays
        .lock()
        .expect("delay lock")
        .get(&index)
        .copied();
    if let Some(delay) = delay {
        tokio::time::sleep(delay).await;
    }
    match (state.handler)(
        RequestContext {
            request_index: index,
        },
        request,
    ) {
        MockReply::Response(turn) => {
            let mut events = turn.events(index);
            if complete {
                for (sequence, event) in events.iter_mut().enumerate() {
                    event["sequence_number"] = json!(sequence + 1);
                    let completed = event["type"] == "response.completed";
                    if let Some(response) = event.get_mut("response").and_then(Value::as_object_mut)
                    {
                        response.entry("object").or_insert(json!("response"));
                        response.entry("model").or_insert(json!("mock-model"));
                        response.entry("status").or_insert(json!(if completed {
                            "completed"
                        } else {
                            "in_progress"
                        }));
                        response.entry("output").or_insert(json!([]));
                    }
                }
            }
            raw_response(StatusCode::OK, "text/event-stream", sse(&events))
        }
        MockReply::HttpError { status, body } => json_response(status, body),
        MockReply::Raw {
            status,
            content_type,
            body,
        } => raw_response(status, content_type, body),
    }
}

async fn chat_completions(
    State(state): State<Arc<MockState>>,
    headers: HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    let body = match decode_json_body(&headers, &body) {
        Ok(body) => body,
        Err(error) => return json_response(StatusCode::BAD_REQUEST, json!({"error": error})),
    };
    let request = OpenAiRequest { body };
    let streaming = request.body["stream"] == true;
    state
        .requests
        .lock()
        .expect("request lock")
        .push(request.clone());
    let index = state.next_index.fetch_add(1, Ordering::SeqCst);
    match (state.handler)(
        RequestContext {
            request_index: index,
        },
        request,
    ) {
        MockReply::Response(OpenAiTurn::Text {
            text,
            input_tokens,
            output_tokens,
        }) => {
            let id = format!("chatcmpl_mock_{index}");
            let chunks = [
                json!({
                    "id": id,
                    "object": "chat.completion.chunk",
                    "choices": [{"index": 0, "delta": {"role": "assistant", "content": text}}]
                }),
                json!({
                    "id": id,
                    "object": "chat.completion.chunk",
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                    "usage": {
                        "prompt_tokens": input_tokens,
                        "completion_tokens": output_tokens,
                        "total_tokens": input_tokens + output_tokens
                    }
                }),
            ];
            let mut body = chunks
                .iter()
                .map(|chunk| format!("data: {chunk}\n\n"))
                .collect::<String>();
            body.push_str("data: [DONE]\n\n");
            raw_response(StatusCode::OK, "text/event-stream", body.into_bytes())
        }
        MockReply::Response(OpenAiTurn::ToolCall {
            call_id,
            name,
            arguments,
            ..
        }) => {
            if streaming {
                let chunks = [
                    json!({"id":format!("chatcmpl_mock_{index}"),"object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":call_id,"type":"function","function":{"name":name,"arguments":arguments.to_string()}}]}}]}),
                    json!({"id":format!("chatcmpl_mock_{index}"),"object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}),
                ];
                let mut body = chunks
                    .iter()
                    .map(|chunk| format!("data: {chunk}\n\n"))
                    .collect::<String>();
                body.push_str("data: [DONE]\n\n");
                return raw_response(StatusCode::OK, "text/event-stream", body.into_bytes());
            }
            let body = json!({
                "id": format!("chatcmpl_mock_{index}"),
                "object": "chat.completion",
                "choices": [{
                    "index": 0,
                    "message": {
                        "role": "assistant",
                        "tool_calls": [{
                            "id": call_id,
                            "type": "function",
                            "function": {"name": name, "arguments": arguments.to_string()}
                        }]
                    },
                    "finish_reason": "tool_calls"
                }]
            });
            json_response(StatusCode::OK, body)
        }
        MockReply::Response(OpenAiTurn::Events(_)) => json_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            json!({"error": "raw response events are unsupported on chat completions"}),
        ),
        MockReply::HttpError { status, body } => json_response(status, body),
        MockReply::Raw {
            status,
            content_type,
            body,
        } => raw_response(status, content_type, body),
    }
}
