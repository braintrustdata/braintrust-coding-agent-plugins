use bt_daemon_core::trace::Metrics;
use serde::{Deserialize, Serialize};

/// Pi normalizes provider usage before forwarding events to the daemon.
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
#[derive(Serialize)]
pub(crate) struct PiUsage {
    #[serde(default)]
    pub input: i64,
    #[serde(default)]
    pub output: i64,
    // Pi reports `reasoning` as a subset of `output`, and only for providers
    // that expose the breakdown.
    #[serde(default)]
    pub reasoning: Option<i64>,
    #[serde(default)]
    pub cache_read: i64,
    // `cacheWrite1h` is the subset of `cacheWrite` written with 1h retention.
    #[serde(default)]
    pub cache_write: i64,
    #[serde(default)]
    pub cache_write1h: Option<i64>,
    #[serde(default)]
    pub total_tokens: Option<i64>,
    #[serde(default)]
    pub cost: Option<PiCost>,
}

#[derive(Default, Deserialize, Serialize)]
pub(crate) struct PiCost {
    #[serde(default)]
    pub total: Option<f64>,
}

impl PiUsage {
    /// Pi's counts as span metrics. Pi reports uncached input apart from
    /// cache reads and writes, so the prompt count is their sum.
    pub fn metrics(&self) -> Metrics {
        let count = |n: i64| Some(n.max(0).unsigned_abs());
        let prompt = self.input + self.cache_read + self.cache_write;
        Metrics {
            prompt_tokens: count(prompt),
            completion_tokens: count(self.output),
            completion_reasoning_tokens: self.reasoning.and_then(count),
            tokens: count(self.total_tokens.unwrap_or(prompt + self.output)),
            prompt_cached_tokens: count(self.cache_read),
            prompt_cache_creation_tokens: count(self.cache_write),
            prompt_cache_creation_5m_tokens: self
                .cache_write1h
                .and_then(|long| count(self.cache_write - long)),
            prompt_cache_creation_1h_tokens: self.cache_write1h.and_then(count),
            // Pi prices unknown models at zero, which would override the
            // backend's registry pricing, so only a positive estimate counts.
            estimated_cost: self
                .cost
                .as_ref()
                .and_then(|cost| cost.total)
                .filter(|total| total.is_finite() && *total > 0.0),
            ..Metrics::default()
        }
    }
}
