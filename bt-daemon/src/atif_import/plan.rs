use super::document::{Action, ContentPart, Document, Model, Source, Timing, Trajectory, Usage};
use crate::{SpanRow, SpanType};
use anyhow::{ensure, Context, Result};
use chrono::{DateTime, FixedOffset};
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

pub(super) struct Plan {
    pub schema_version: String,
    pub rows: Vec<Row>,
    pub root_span_ids: Vec<Uuid>,
    pub trajectory_count: usize,
    pub step_count: usize,
    pub action_count: usize,
}

pub(super) struct Row {
    id: Uuid,
    root_span_id: Uuid,
    span_parents: Vec<Uuid>,
    name: String,
    kind: SpanType,
    created: Option<DateTime<FixedOffset>>,
    input: Option<Value>,  // Native content or tool-defined arguments.
    output: Option<Value>, // Native content or projected model messages.
    error: Option<String>,
    metrics: Metrics,
    metadata: Metadata,
    tags: Vec<String>,
}

#[derive(Serialize)]
struct Metadata {
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider: Option<String>,
    atif: Value, // Serialized native metadata, including producer extensions.
}

#[derive(Serialize)]
#[serde(untagged)]
enum InputMessage<'a> {
    Content(ContentMessage<'a>),
    Assistant(ToolRequest<'a>),
}

#[derive(Serialize)]
struct ContentMessage<'a> {
    role: &'static str,
    content: Value, // A text or structured ATIF content payload.
    #[serde(skip_serializing_if = "Option::is_none")]
    tool_call_id: Option<&'a str>,
}

#[derive(Serialize)]
struct ModelChoice<'a> {
    finish_reason: &'static str,
    message: &'a ToolRequest<'a>,
}

#[derive(Serialize)]
struct ToolRequest<'a> {
    role: &'static str,
    content: Option<Value>, // A text or structured ATIF content payload.
    tool_calls: Vec<ToolCall<'a>>,
}

#[derive(Serialize)]
struct ToolCall<'a> {
    id: &'a str,
    #[serde(rename = "type")]
    kind: &'static str,
    function: FunctionCall<'a>,
}

#[derive(Serialize)]
struct FunctionCall<'a> {
    name: &'a str,
    arguments: String,
}

#[derive(Default, Serialize)]
struct Metrics {
    #[serde(skip_serializing_if = "Option::is_none")]
    start: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    end: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    completion_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt_cached_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt_cache_creation_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    completion_reasoning_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    time_to_first_token: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cost: Option<f64>,
}

impl Metrics {
    fn new(timing: &Timing, usage: Option<&Usage>) -> Result<Self> {
        if let (Some(start), Some(end)) = (timing.start_time, timing.end_time) {
            ensure!(start <= end, "end_time precedes start_time");
        }
        let mut metrics = Self {
            start: timing.start_time.map(seconds),
            end: timing.end_time.map(seconds),
            ..Self::default()
        };
        // ATIF prompt and completion counts already include cache and reasoning.
        if let Some(usage) = usage {
            metrics.prompt_tokens = usage.input_tokens.map(|n| n.get());
            metrics.completion_tokens = usage.output_tokens.map(|n| n.get());
            if let (Some(input), Some(output)) = (metrics.prompt_tokens, metrics.completion_tokens)
            {
                metrics.tokens = Some(
                    input
                        .checked_add(output)
                        .context("ATIF token count overflow")?,
                );
            }
            metrics.prompt_cached_tokens = usage.cache_read_tokens.map(|n| n.get());
            metrics.prompt_cache_creation_tokens = usage.cache_write_tokens.map(|n| n.get());
            metrics.completion_reasoning_tokens = usage.reasoning_tokens.map(|n| n.get());
            metrics.time_to_first_token = usage
                .time_to_first_token_ms
                .map(|n| n.get() as f64 / 1000.0);
            metrics.cost = usage.cost_usd;
        }
        Ok(metrics)
    }
}

fn seconds(time: DateTime<FixedOffset>) -> f64 {
    time.timestamp() as f64 + f64::from(time.timestamp_subsec_nanos()) / 1e9
}

impl Row {
    fn new(id: Uuid, name: &str, kind: SpanType, model: Option<&Model>, atif: Value) -> Self {
        Self {
            id,
            root_span_id: id,
            span_parents: Vec::new(),
            name: name.to_owned(),
            kind,
            created: None,
            input: None,
            output: None,
            error: None,
            metrics: Metrics::default(),
            metadata: Metadata {
                model: model.and_then(|model| model.name.clone()),
                provider: model.and_then(|model| model.provider.clone()),
                atif,
            },
            tags: Vec::new(),
        }
    }

    pub(super) fn into_span(self) -> Result<(SpanRow, Option<DateTime<FixedOffset>>)> {
        let row = SpanRow {
            span_id: self.id.to_string(),
            root_span_id: self.root_span_id.to_string(),
            parent_span_ids: self.span_parents.iter().map(Uuid::to_string).collect(),
            name: self.name,
            span_type: self.kind,
            start_ms: self.created.map(|time| time.timestamp_millis()),
            end_ms: self.metrics.end.map(|secs| (secs * 1000.0).round() as i64),
            input: self.input,
            output: self.output,
            error: self.error,
            metrics: Some(serde_json::to_value(self.metrics)?),
            metadata: Some(serde_json::to_value(self.metadata)?),
            tags: (!self.tags.is_empty()).then_some(self.tags),
            ..Default::default()
        };
        Ok((row, self.created))
    }

    fn set_timing(&mut self, timing: &Timing, usage: Option<&Usage>) -> Result<()> {
        self.metrics = Metrics::new(timing, usage)?;
        self.created = timing.start_time;
        Ok(())
    }
}

#[derive(Default)]
struct TrajectorySpans {
    actions: HashMap<String, Uuid>,
    steps: BTreeMap<u64, Uuid>,
    events: HashMap<String, Uuid>,
}

impl Document {
    pub(super) fn plan(self) -> Result<Plan> {
        let trajectory_count = self.trajectories.len();
        let mut spans = BTreeMap::new();
        let mut index = BTreeMap::new();
        let mut step_count = 0;
        for (source_id, trajectory) in &self.trajectories {
            let id = stable_id(&("atif-v2", &trajectory.session_id, source_id))?;
            step_count += trajectory.steps.len();
            let children = project_trajectory(id, source_id, trajectory, &mut spans)
                .with_context(|| format!("trajectory '{source_id}'"))?;
            index.insert(source_id, (id, children));
        }

        for (source_id, trajectory) in &self.trajectories {
            let Some((parent_id, parent)) = trajectory
                .parent_trajectory_id
                .as_ref()
                .and_then(|source| index.get(source))
            else {
                continue;
            };
            let child = index[source_id].0;
            let parent = trajectory
                .parent_action_id
                .as_ref()
                .and_then(|id| parent.actions.get(id))
                .or_else(|| {
                    trajectory
                        .parent_step_id
                        .and_then(|id| parent.steps.get(&id.get()))
                })
                .or_else(|| {
                    trajectory
                        .parent_event_id
                        .as_ref()
                        .and_then(|id| parent.events.get(id))
                })
                .unwrap_or(parent_id);
            spans
                .get_mut(&child)
                .context("missing trajectory span")?
                .span_parents
                .push(*parent);
        }
        let root_span_ids = spans
            .values()
            .filter(|row| row.span_parents.is_empty())
            .map(|row| row.id)
            .collect();
        let action_count = spans.len() - trajectory_count - step_count;
        Ok(Plan {
            schema_version: self.schema_version,
            rows: link_spans(spans)?,
            root_span_ids,
            trajectory_count,
            step_count,
            action_count,
        })
    }
}

fn project_trajectory(
    id: Uuid,
    source_id: &str,
    trajectory: &Trajectory,
    spans: &mut BTreeMap<Uuid, Row>,
) -> Result<TrajectorySpans> {
    let mut index = TrajectorySpans::default();
    let name = trajectory
        .title
        .as_deref()
        .or_else(|| trajectory.agent.as_ref()?.name.as_deref())
        .unwrap_or("ATIF trajectory");
    let default_model = trajectory
        .agent
        .as_ref()
        .and_then(|agent| agent.model.as_ref());
    let mut root = Row::new(
        id,
        name,
        SpanType::Task,
        None,
        source_metadata(source_id, trajectory)?,
    );
    root.set_timing(&trajectory.timing, None)?;
    root.tags = trajectory.tags.clone().unwrap_or_default();
    let mut first_start = None;
    let mut last_end = None;
    let mut next_input = Vec::new();
    let cancelled = trajectory.status.as_deref() == Some("cancelled");

    for (&step_id, step) in &trajectory.steps {
        (|| -> Result<()> {
            let sid = stable_id(&(id, "step", step_id))?;
            index.steps.insert(step_id, sid);
            for event in step.event_ids.as_deref().unwrap_or_default() {
                index.events.entry(event.clone()).or_insert(sid);
            }
            let (kind, name) = match step.source {
                Source::Agent if step.original_trajectory_id.is_none() => (SpanType::Llm, "agent"),
                Source::Agent => (SpanType::Task, "agent"),
                Source::User => (SpanType::Task, "user"),
                Source::System => (SpanType::Task, "system"),
            };
            let model = (step.source == Source::Agent)
                .then_some(step.model.as_ref().or(default_model))
                .flatten();
            let mut row = Row::new(sid, name, kind, model, source_metadata(source_id, step)?);
            row.span_parents.push(id);
            let native = step.original_trajectory_id.is_none();
            row.set_timing(&step.timing, step.metrics.as_ref().filter(|_| native))?;
            extend_window(&step.timing, &mut first_start, &mut last_end);
            row.error = step
                .error
                .as_ref()
                .map(|err| err.message.clone().unwrap_or_else(|| "ATIF error".into()));

            let content = render_content(step.content.as_deref().unwrap_or_default())?;
            let mut tool_calls = Vec::new();
            let mut tool_replies = Vec::new();
            if step.source == Source::Agent {
                if !next_input.is_empty() {
                    row.input = Some(serde_json::to_value(std::mem::take(&mut next_input))?);
                }
                if native
                    && !cancelled
                    && row.error.is_none()
                    && !matches!(
                        step.stop_reason.as_deref(),
                        Some("tools" | "cancelled" | "errored" | "timed_out")
                    )
                {
                    if let Some(content) = content.as_ref() {
                        root.output = Some(content.clone());
                    }
                }
            } else if let Some(content) = content.as_ref() {
                if step.source == Source::User && root.input.is_none() {
                    root.input = Some(content.clone());
                }
                next_input.push(InputMessage::Content(ContentMessage {
                    role: name,
                    content: content.clone(),
                    tool_call_id: None,
                }));
                row.input = Some(content.clone());
            }

            for action in step.actions.as_deref().unwrap_or_default() {
                let aid = project_action(id, sid, step_id, source_id, action, native, spans)?;
                ensure!(
                    index
                        .actions
                        .insert(action.action_id.clone(), aid)
                        .is_none(),
                    "duplicate action_id '{}'",
                    action.action_id
                );
                for event in action.event_ids.as_deref().unwrap_or_default() {
                    index.events.entry(event.clone()).or_insert(sid);
                }
                extend_window(&action.timing, &mut first_start, &mut last_end);
                if matches!(action.kind.as_deref(), Some("tool") | None) {
                    if let Some(name) = &action.name {
                        let arguments = action.arguments.as_ref().map_or_else(
                            || Ok("{}".to_owned()),
                            |value| match value {
                                Value::String(raw) => Ok(raw.clone()),
                                value => serde_json::to_string(value),
                            },
                        )?;
                        tool_calls.push(ToolCall {
                            id: &action.action_id,
                            kind: "function",
                            function: FunctionCall { name, arguments },
                        });
                        if let Some(output) = &spans[&aid].output {
                            tool_replies.push(InputMessage::Content(ContentMessage {
                                role: "tool",
                                tool_call_id: Some(&action.action_id),
                                content: output.clone(),
                            }));
                        }
                    }
                }
            }

            if step.source == Source::Agent {
                row.output = if tool_calls.is_empty() {
                    content
                } else {
                    let request = ToolRequest {
                        role: "assistant",
                        content,
                        tool_calls,
                    };
                    let output = serde_json::to_value([ModelChoice {
                        finish_reason: "tool_calls",
                        message: &request,
                    }])?;
                    next_input.push(InputMessage::Assistant(request));
                    next_input.extend(tool_replies);
                    Some(output)
                };
            }
            spans.insert(sid, row);
            Ok(())
        })()
        .with_context(|| format!("step {step_id}"))?;
    }
    root.created = root.created.or(first_start);
    root.metrics.start = root.metrics.start.or(first_start.map(seconds));
    root.metrics.end = root.metrics.end.or(last_end.map(seconds));
    spans.insert(id, root);
    Ok(index)
}

fn extend_window(
    timing: &Timing,
    start: &mut Option<DateTime<FixedOffset>>,
    end: &mut Option<DateTime<FixedOffset>>,
) {
    if let Some(value) = timing.start_time {
        *start = Some(start.map_or(value, |current| current.min(value)));
    }
    if let Some(value) = timing.end_time {
        *end = Some(end.map_or(value, |current| current.max(value)));
    }
}

fn project_action(
    trajectory: Uuid,
    step: Uuid,
    step_id: u64,
    source_id: &str,
    action: &Action,
    native: bool,
    spans: &mut BTreeMap<Uuid, Row>,
) -> Result<Uuid> {
    ensure!(!action.action_id.is_empty(), "empty action_id");
    let id = stable_id(&(trajectory, "action", &action.action_id))?;
    let parent = match &action.parent_action_id {
        Some(parent) => stable_id(&(trajectory, "action", parent))?,
        None => step,
    };
    let mut atif = source_metadata(source_id, action)?;
    atif["step_id"] = json!(step_id);
    let mut row = Row::new(
        id,
        action.name.as_deref().unwrap_or("ATIF action"),
        SpanType::Tool,
        action.model.as_ref(),
        atif,
    );
    row.span_parents.push(parent);
    row.set_timing(&action.timing, action.metrics.as_ref().filter(|_| native))?;
    row.input.clone_from(&action.arguments);
    row.output = render_content(action.output.as_deref().unwrap_or_default())?;
    row.error = action
        .error
        .as_ref()
        .and_then(|err| err.message.clone())
        .or_else(|| {
            (action.errored || action.error.is_some()).then(|| "ATIF action failed".into())
        });
    ensure!(
        spans.insert(id, row).is_none(),
        "duplicate action_id '{}'",
        action.action_id
    );
    Ok(id)
}

fn source_metadata(source_id: &str, native: &impl Serialize) -> Result<Value> {
    let mut data = serde_json::to_value(native)?;
    data["trajectory_id"] = json!(source_id);
    Ok(data)
}

fn render_content(parts: &[ContentPart]) -> Result<Option<Value>> {
    // Actions are represented by their own tool spans. Blob references stay
    // inline and are never opened or fetched.
    let visible: Vec<_> = parts.iter().filter(|part| part.kind != "action").collect();
    if visible.iter().all(|part| part.kind == "text") {
        let text: String = visible
            .iter()
            .filter_map(|part| part.text.as_deref())
            .collect();
        return Ok((!text.trim().is_empty()).then_some(Value::String(text)));
    }
    Ok(Some(serde_json::to_value(visible)?))
}

fn stable_id(key: &impl Serialize) -> Result<Uuid> {
    let hash = Sha256::digest(serde_json::to_vec(key)?);
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&hash[..16]);
    Ok(uuid::Builder::from_custom_bytes(bytes).into_uuid())
}

// Emit parents before children, including nested tool spans and branches.
fn link_spans(mut spans: BTreeMap<Uuid, Row>) -> Result<Vec<Row>> {
    let mut roots = HashMap::new();
    let mut rows = Vec::with_capacity(spans.len());
    while let Some(mut current) = spans.keys().next().copied() {
        let mut chain = Vec::new();
        let root = loop {
            if let Some(&root) = roots.get(&current) {
                break root;
            }
            let row = spans
                .remove(&current)
                .context("ATIF lineage contains a cycle or an unknown parent action")?;
            let parent = row.span_parents.first().copied();
            chain.push(row);
            match parent {
                Some(parent) => current = parent,
                None => break current,
            }
        };
        for mut row in chain.into_iter().rev() {
            roots.insert(row.id, root);
            row.root_span_id = root;
            rows.push(row);
        }
    }
    Ok(rows)
}
