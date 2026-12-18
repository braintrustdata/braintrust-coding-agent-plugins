use bt_daemon_core::trace::Metrics;
use serde::{Deserialize, Serialize};

/// GitHub Agentic Workflows preserves the source's input/cache accounting convention.
#[derive(Debug, Default, Deserialize, Serialize)]
pub(crate) struct Usage {
    input_tokens: Option<f64>,
    input_tokens_include_cache: Option<bool>,
    output_tokens: Option<f64>,
    total_tokens: Option<f64>,
    reasoning_output_tokens: Option<f64>,
    cache_creation_input_tokens: Option<f64>,
    cache_read_input_tokens: Option<f64>,
    #[serde(rename = "inputTokens")]
    camel_input_tokens: Option<f64>,
    #[serde(rename = "inputTokensIncludeCache")]
    camel_input_tokens_include_cache: Option<bool>,
    #[serde(rename = "outputTokens")]
    camel_output_tokens: Option<f64>,
    #[serde(rename = "totalTokens")]
    camel_total_tokens: Option<f64>,
    #[serde(rename = "reasoningOutputTokens")]
    camel_reasoning_output_tokens: Option<f64>,
    #[serde(rename = "cacheCreationInputTokens")]
    camel_cache_creation_input_tokens: Option<f64>,
    #[serde(rename = "cacheReadInputTokens")]
    camel_cache_read_input_tokens: Option<f64>,
}

impl Usage {
    /// Take the latest supplied count for each field. Result events are
    /// snapshots, so adding repeated result observations double counts usage.
    pub(crate) fn observe(&mut self, usage: Self) {
        self.input_tokens =
            count(usage.input_tokens.or(usage.camel_input_tokens)).or(self.input_tokens);
        self.output_tokens =
            count(usage.output_tokens.or(usage.camel_output_tokens)).or(self.output_tokens);
        self.total_tokens =
            count(usage.total_tokens.or(usage.camel_total_tokens)).or(self.total_tokens);
        self.reasoning_output_tokens = count(
            usage
                .reasoning_output_tokens
                .or(usage.camel_reasoning_output_tokens),
        )
        .or(self.reasoning_output_tokens);
        self.cache_creation_input_tokens = count(
            usage
                .cache_creation_input_tokens
                .or(usage.camel_cache_creation_input_tokens),
        )
        .or(self.cache_creation_input_tokens);
        self.cache_read_input_tokens = count(
            usage
                .cache_read_input_tokens
                .or(usage.camel_cache_read_input_tokens),
        )
        .or(self.cache_read_input_tokens);
        self.input_tokens_include_cache = usage
            .input_tokens_include_cache
            .or(usage.camel_input_tokens_include_cache)
            .or(self.input_tokens_include_cache);
    }

    pub(crate) fn metrics(&self) -> Metrics {
        let prompt_tokens = self
            .input_tokens
            .map(|input| {
                if self.input_tokens_include_cache == Some(false) {
                    input
                        + self.cache_read_input_tokens.unwrap_or_default()
                        + self.cache_creation_input_tokens.unwrap_or_default()
                } else {
                    input
                }
            })
            .and_then(|input| count(Some(input)));
        let tokens = self.total_tokens.or_else(|| {
            count(
                prompt_tokens
                    .zip(self.output_tokens)
                    .map(|(input, output)| input + output),
            )
        });
        // `observe` admits only whole, exactly representable counts.
        let whole = |value: Option<f64>| value.map(|value| value as u64);
        Metrics {
            prompt_tokens: whole(prompt_tokens),
            completion_tokens: whole(self.output_tokens),
            prompt_cached_tokens: whole(self.cache_read_input_tokens),
            prompt_cache_creation_tokens: whole(self.cache_creation_input_tokens),
            completion_reasoning_tokens: whole(self.reasoning_output_tokens),
            tokens: whole(tokens),
            ..Metrics::default()
        }
    }
}

fn count(value: Option<f64>) -> Option<f64> {
    value.filter(|value| (0.0..=9_007_199_254_740_991.0).contains(value) && value.fract() == 0.0)
}
