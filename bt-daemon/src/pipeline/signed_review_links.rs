use regex::Regex;
use serde_json::Value;
use std::sync::LazyLock;

static RETRIGGER_URL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i:https://app\.greptile\.com)/api/retrigger\?[^\s<>"'\x60)\]}]+"#)
        .expect("valid Greptile URL pattern")
});

/// A signed retrigger URL grants access to a review action. Keep it out of
/// exported prompts and their copies in model input history.
pub(super) fn redact(input: &mut Value) {
    match input {
        Value::String(text) => {
            let redacted = RETRIGGER_URL.replace_all(text, |captures: &regex::Captures<'_>| {
                let url = &captures[0];
                let query = url.split_once('?').map_or("", |(_, query)| query);
                let signed = query.split('&').any(|parameter| {
                    parameter
                        .strip_prefix("amp;")
                        .unwrap_or(parameter)
                        .starts_with("sig=")
                });
                if signed {
                    "[redacted Greptile review link]".to_owned()
                } else {
                    url.to_owned()
                }
            });
            if let std::borrow::Cow::Owned(redacted) = redacted {
                *text = redacted;
            }
        }
        Value::Array(values) => values.iter_mut().for_each(redact),
        Value::Object(fields) => fields.values_mut().for_each(redact),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn strips_signed_review_links_from_prompts_and_model_history() {
        let mut input = json!([
            "See [retrigger](https://app.greptile.com/api/retrigger?id=123&sig=fake).",
            {
                "content": "<a href=\"https://app.greptile.com/api/retrigger?id=123&amp;sig=fake\">Review</a>"
            },
            "https://app.greptile.com/api/retrigger?id=123",
            "https://app.greptile.com/reviews/123",
            "https://app.greptile.com.example.test/api/retrigger?id=123&sig=fake"
        ]);

        redact(&mut input);

        assert_eq!(
            input,
            json!([
                "See [retrigger]([redacted Greptile review link]).",
                {"content": "<a href=\"[redacted Greptile review link]\">Review</a>"},
                "https://app.greptile.com/api/retrigger?id=123",
                "https://app.greptile.com/reviews/123",
                "https://app.greptile.com.example.test/api/retrigger?id=123&sig=fake"
            ])
        );
    }
}
