use serde::Deserialize;

/// Grok's `<session>/summary.json` is small session metadata. A larger file is
/// treated as unreadable rather than buffered into the daemon.
pub(crate) const MAX_SESSION_SUMMARY_BYTES: u64 = 1024 * 1024;

/// The session title fields of Grok's `summary.json`.
///
/// Grok rewrites this file in place when it auto-titles a session, regenerates
/// that title, or applies `/rename`. Grok owns the schema, so only the field we
/// read is modeled and Serde skips the rest. `title_is_manual` is deliberately
/// not read: the most recent title wins whatever its source, and Grok itself
/// stops regenerating once a title is pinned.
#[derive(Deserialize)]
pub(crate) struct SessionSummary {
    #[serde(default)]
    generated_title: Option<String>,
}

impl SessionSummary {
    pub fn decode(bytes: &[u8]) -> serde_json::Result<Self> {
        serde_json::from_slice(bytes)
    }

    /// The current auto-generated or manual title. Grok's `session_summary`
    /// display fallback is a first-prompt summary rather than a title, so it
    /// is not used.
    pub fn title(&self) -> Option<&str> {
        self.generated_title
            .as_deref()
            .map(str::trim)
            .filter(|title| !title.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_trimmed_generated_title_and_ignores_other_fields() {
        let summary = SessionSummary::decode(
            br#"{"info":{"id":"s"},"session_summary":"first prompt","generated_title":"  Fix the parser  ","title_is_manual":true,"future":[1]}"#,
        )
        .unwrap();
        assert_eq!(summary.title(), Some("Fix the parser"));
    }

    #[test]
    fn missing_null_or_blank_titles_are_absent() {
        for bytes in [
            &br#"{"session_summary":"first prompt"}"#[..],
            br#"{"generated_title":null}"#,
            br#"{"generated_title":"   "}"#,
        ] {
            assert_eq!(SessionSummary::decode(bytes).unwrap().title(), None);
        }
    }

    #[test]
    fn garbled_summaries_fail_to_decode() {
        assert!(SessionSummary::decode(b"{not json").is_err());
        assert!(SessionSummary::decode(br#"{"generated_title":7}"#).is_err());
    }
}
