use bt_daemon_core::trace::Metrics;
use serde::{Deserialize, Serialize};

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct OpenCodeTokens {
    #[serde(default)]
    pub input: i64,
    #[serde(default)]
    pub output: i64,
    #[serde(default)]
    pub reasoning: i64,
    #[serde(default)]
    pub cache: OpenCodeCacheTokens,
}

impl OpenCodeTokens {
    /// OpenCode reports uncached input separately from cache reads and writes.
    pub fn prompt_tokens(&self) -> i64 {
        self.input + self.cache.read + self.cache.write
    }

    pub fn total_tokens(&self) -> i64 {
        self.prompt_tokens() + self.output + self.reasoning
    }

    /// Every count is reported, zeros included. OpenCode's reasoning count
    /// is in addition to its output count, so it is `reasoning_tokens`
    /// rather than the completion subset `completion_reasoning_tokens`.
    pub fn metrics(&self) -> Metrics {
        let count = |n: i64| Some(n.max(0).unsigned_abs());
        Metrics {
            prompt_tokens: count(self.prompt_tokens()),
            completion_tokens: count(self.output),
            tokens: count(self.total_tokens()),
            prompt_cached_tokens: count(self.cache.read),
            prompt_cache_creation_tokens: count(self.cache.write),
            reasoning_tokens: count(self.reasoning),
            ..Metrics::default()
        }
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct OpenCodeCacheTokens {
    #[serde(default)]
    pub read: i64,
    #[serde(default)]
    pub write: i64,
}
