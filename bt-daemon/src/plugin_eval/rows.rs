//! Braintrust experiment and dataset row shapes shared by every eval result
//! this module syncs.

use serde::Serialize;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// Root span name of every experiment row, matching Braintrust evals.
pub(crate) const ROOT_SPAN_NAME: &str = "eval";

#[derive(Serialize)]
pub(crate) struct SpanAttributes<'a> {
    pub name: &'a str,
    #[serde(rename = "type")]
    pub kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub purpose: Option<&'static str>,
}

impl<'a> SpanAttributes<'a> {
    /// The attributes of a run's root `eval` span.
    pub fn eval_root() -> Self {
        Self {
            name: ROOT_SPAN_NAME,
            kind: "eval",
            purpose: None,
        }
    }
}

/// The dataset record an experiment row was produced from.
#[derive(Serialize)]
pub(crate) struct Origin<'a> {
    pub object_type: &'static str,
    pub object_id: &'a str,
    pub id: String,
}

impl<'a> Origin<'a> {
    pub fn dataset(dataset_id: &'a str, record_id: String) -> Self {
        Self {
            object_type: "dataset",
            object_id: dataset_id,
            id: record_id,
        }
    }
}

/// A row's identity. Its row id is its span id, so re-syncs replace it.
#[derive(Serialize)]
pub(crate) struct SpanIds<'a> {
    pub id: &'a str,
    pub span_id: &'a str,
    pub root_span_id: &'a str,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub span_parents: Vec<&'a str>,
}

impl<'a> SpanIds<'a> {
    pub fn root(id: &'a str) -> Self {
        Self {
            id,
            span_id: id,
            root_span_id: id,
            span_parents: Vec::new(),
        }
    }
}

#[derive(Serialize)]
pub(crate) struct ExperimentRow<'a, I: Serialize, O: Serialize, M: Serialize> {
    /// Merge into an existing row, keeping fields this sync omits.
    #[serde(rename = "_is_merge", skip_serializing_if = "std::ops::Not::not")]
    pub is_merge: bool,
    #[serde(flatten)]
    pub ids: SpanIds<'a>,
    pub experiment_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input: Option<I>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output: Option<O>,
    /// Braintrust compares `output` against this. It is a known boolean for
    /// trigger evals and unset otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<&'a str>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub scores: BTreeMap<&'a str, f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metadata: Option<M>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub metrics: BTreeMap<&'static str, f64>,
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    pub tags: &'a [String],
    pub span_attributes: SpanAttributes<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub origin: Option<Origin<'a>>,
    pub created: &'a str,
}

/// One dataset record.
#[derive(Serialize)]
pub(crate) struct DatasetRow<'a, I: Serialize, M: Serialize> {
    pub id: String,
    pub dataset_id: &'a str,
    pub input: I,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected: Option<bool>,
    pub metadata: M,
    pub created: &'a str,
}

/// A `score` span below a run's root, written like Braintrust eval scorers.
pub(crate) struct ScoreSpan<'a, I: Serialize> {
    pub root_id: &'a str,
    /// Distinguishes the span among its root's score spans.
    pub key: &'a str,
    pub name: &'a str,
    pub input: Option<I>,
    pub output: Value,
    pub value: f64,
    /// Score spans are instantaneous at the end of the run.
    pub time: Option<f64>,
    pub experiment_id: &'a str,
    pub created: &'a str,
}

pub(crate) fn score_row<I: Serialize>(span: ScoreSpan<'_, I>) -> anyhow::Result<Value> {
    let id = crate::ids::span_id(span.root_id, span.key);
    let row = ExperimentRow::<_, _, ()> {
        is_merge: false,
        ids: SpanIds {
            id: &id,
            span_id: &id,
            root_span_id: span.root_id,
            span_parents: vec![span.root_id],
        },
        experiment_id: span.experiment_id,
        input: span.input,
        output: Some(span.output),
        expected: None,
        error: None,
        scores: BTreeMap::from([(span.name, span.value)]),
        metadata: None,
        metrics: span
            .time
            .map(|time| BTreeMap::from([("start", time), ("end", time)]))
            .unwrap_or_default(),
        tags: &[],
        span_attributes: SpanAttributes {
            name: span.name,
            kind: "score",
            purpose: Some("scorer"),
        },
        origin: None,
        created: span.created,
    };
    Ok(serde_json::to_value(row)?)
}

/// Experiment or dataset metadata: `additional` with this integration's
/// namespaced entry added under `key`.
pub(crate) fn namespaced_metadata(
    additional: Option<&Map<String, Value>>,
    key: &str,
    value: &impl Serialize,
) -> anyhow::Result<Map<String, Value>> {
    let mut map = additional.cloned().unwrap_or_default();
    map.insert(key.into(), serde_json::to_value(value)?);
    Ok(map)
}

/// Epoch seconds for an RFC 3339 timestamp.
pub(crate) fn epoch_seconds(timestamp: &str) -> Option<f64> {
    chrono::DateTime::parse_from_rfc3339(timestamp)
        .ok()
        .map(|time| time.timestamp_millis() as f64 / 1000.0)
}
