use serde::{Deserialize, Deserializer, Serialize};

macro_rules! metrics {
    (
        counts { $($(#[$count_doc:meta])* $count:ident,)* }
        amounts { $($(#[$amount_doc:meta])* $amount:ident,)* }
    ) => {
        /// The metrics on a span. Every agent decodes its own native usage
        /// shape into this one type.
        ///
        /// Token and call counts are whole numbers and serialize as JSON
        /// integers. Costs and durations are floats.
        #[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
        pub struct Metrics {
            $(
                $(#[$count_doc])*
                #[serde(
                    default,
                    skip_serializing_if = "Option::is_none",
                    deserialize_with = "count"
                )]
                pub $count: Option<u64>,
            )*
            $(
                $(#[$amount_doc])*
                #[serde(default, skip_serializing_if = "Option::is_none")]
                pub $amount: Option<f64>,
            )*
        }

        impl Metrics {
            pub fn is_empty(&self) -> bool {
                $(self.$count.is_none() &&)* $(self.$amount.is_none() &&)* true
            }

            /// Adds `other` to these metrics, field by field. A field either
            /// side lacks keeps the other side's value.
            pub fn add(&mut self, other: &Self) {
                $(
                    if let Some(value) = other.$count {
                        self.$count = Some(self.$count.unwrap_or(0).saturating_add(value));
                    }
                )*
                $(
                    if let Some(value) = other.$amount {
                        self.$amount = Some(self.$amount.unwrap_or(0.0) + value);
                    }
                )*
            }

            /// Each reported metric by its Braintrust name, as the float
            /// Braintrust stores.
            pub fn values(&self) -> impl Iterator<Item = (&'static str, f64)> {
                [
                    $((stringify!($count), self.$count.map(|value| value as f64)),)*
                    $((stringify!($amount), self.$amount),)*
                ]
                .into_iter()
                .filter_map(|(name, value)| Some((name, value?)))
            }

            /// Replaces each field `other` reports, for sources that report
            /// running totals instead of increments.
            pub fn observe(&mut self, other: &Self) {
                $(
                    if other.$count.is_some() {
                        self.$count = other.$count;
                    }
                )*
                $(
                    if other.$amount.is_some() {
                        self.$amount = other.$amount;
                    }
                )*
            }
        }
    };
}

metrics! {
    counts {
        prompt_tokens,
        completion_tokens,
        prompt_cached_tokens,
        prompt_cache_creation_tokens,
        completion_reasoning_tokens,
        tokens,
        /// Cache writes with five-minute retention, when the source splits them.
        prompt_cache_creation_5m_tokens,
        /// Cache writes with one-hour retention, when the source splits them.
        prompt_cache_creation_1h_tokens,
        /// OpenCode's reasoning count, which is in addition to
        /// `completion_tokens` rather than part of it.
        reasoning_tokens,
        thinking_tokens,
        model_calls,
    }
    amounts {
        time_to_first_token,
        cost,
        estimated_cost,
        api_duration_ms,
        cost_usd_ticks,
    }
}

impl Metrics {
    /// Fills `tokens` from the prompt and completion counts when the source
    /// did not report a total.
    #[must_use]
    pub fn with_total(mut self) -> Self {
        if self.tokens.is_none() {
            self.tokens = self
                .prompt_tokens
                .zip(self.completion_tokens)
                .map(|(prompt, completion)| prompt.saturating_add(completion));
        }
        self
    }
}

/// Counts written before metrics were typed may be floats (`10.0`) or, from
/// signed native fields, negative. Both still restore.
fn count<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u64>, D::Error> {
    let Some(number) = Option::<serde_json::Number>::deserialize(deserializer)? else {
        return Ok(None);
    };
    if let Some(value) = number.as_u64() {
        return Ok(Some(value));
    }
    if number.as_i64().is_some() {
        return Ok(Some(0));
    }
    match number.as_f64() {
        Some(value) if value.is_finite() => Ok(Some(value.max(0.0).round() as u64)),
        _ => Err(serde::de::Error::custom(format!("invalid count {number}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn counts_serialize_as_integers_and_amounts_as_floats() {
        let metrics = Metrics {
            tokens: Some(12),
            prompt_tokens: Some(10),
            completion_tokens: Some(2),
            estimated_cost: Some(0.25),
            ..Metrics::default()
        };
        assert_eq!(
            serde_json::to_string(&metrics).unwrap(),
            r#"{"prompt_tokens":10,"completion_tokens":2,"tokens":12,"estimated_cost":0.25}"#
        );
    }

    #[test]
    fn counts_saved_as_floats_or_negative_numbers_restore() {
        let metrics: Metrics = serde_json::from_value(json!({
            "prompt_tokens": 10.0, "completion_tokens": -1, "tokens": 12,
            "api_duration_ms": 1200
        }))
        .unwrap();
        assert_eq!(metrics.prompt_tokens, Some(10));
        assert_eq!(metrics.completion_tokens, Some(0));
        assert_eq!(metrics.tokens, Some(12));
        assert_eq!(metrics.api_duration_ms, Some(1200.0));
        assert!(serde_json::from_value::<Metrics>(json!({"tokens": "1"})).is_err());
    }

    #[test]
    fn add_sums_reported_fields_and_observe_replaces_them() {
        let mut total = Metrics {
            prompt_tokens: Some(1),
            cost: Some(0.5),
            ..Metrics::default()
        };
        let next = Metrics {
            prompt_tokens: Some(2),
            completion_tokens: Some(3),
            cost: Some(0.25),
            ..Metrics::default()
        };
        total.add(&next);
        assert_eq!(total.prompt_tokens, Some(3));
        assert_eq!(total.completion_tokens, Some(3));
        assert_eq!(total.cost, Some(0.75));
        total.observe(&next);
        assert_eq!(total, next);
        assert!(Metrics::default().is_empty());
        assert_eq!(next.with_total().tokens, Some(5));
        assert_eq!(
            next.values().collect::<Vec<_>>(),
            [
                ("prompt_tokens", 2.0),
                ("completion_tokens", 3.0),
                ("cost", 0.25)
            ]
        );
    }
}
