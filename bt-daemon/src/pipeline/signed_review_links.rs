use regex::Regex;
use serde_json::Value;
use std::sync::LazyLock;

static RETRIGGER_URL: LazyLock<Result<Regex, regex::Error>> = LazyLock::new(|| {
    Regex::new(r#"(?i:https://app\.greptile\.com)/api/retrigger\?[^\s<>"'\x60)\]}\\]+"#)
});

/// Keep Greptile's review action URL out of prompts and model input history.
/// Match the action endpoint itself so HTML and URL encoding cannot hide the
/// query parameters from redaction.
pub(super) fn redact(input: &mut Value) -> Result<(), regex::Error> {
    let pattern = RETRIGGER_URL.as_ref().map_err(Clone::clone)?;
    redact_value(pattern, input);
    Ok(())
}

fn redact_value(pattern: &Regex, input: &mut Value) {
    match input {
        Value::String(text) => {
            let redacted = pattern.replace_all(text, "[redacted Greptile review link]");
            if let std::borrow::Cow::Owned(redacted) = redacted {
                *text = redacted;
            }
        }
        Value::Array(values) => values
            .iter_mut()
            .for_each(|value| redact_value(pattern, value)),
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|value| redact_value(pattern, value)),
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
            "https://app.greptile.com/api/retrigger?id=123&#38;sig=fake",
            "https://app.greptile.com/api/retrigger?id=123&#x26;sig=fake",
            "https://app.greptile.com/reviews/123",
            "https://app.greptile.com.example.test/api/retrigger?id=123&sig=fake"
        ]);

        redact(&mut input).unwrap();

        assert_eq!(
            input,
            json!([
                "See [retrigger]([redacted Greptile review link]).",
                {"content": "<a href=\"[redacted Greptile review link]\">Review</a>"},
                "[redacted Greptile review link]",
                "[redacted Greptile review link]",
                "https://app.greptile.com/reviews/123",
                "https://app.greptile.com.example.test/api/retrigger?id=123&sig=fake"
            ])
        );
    }

    #[test]
    fn keeps_json_encoded_tool_arguments_valid() {
        let args = json!({
            "command": r#"Read "https://app.greptile.com/api/retrigger?id=123&sig=fake" and continue"#
        });
        let mut input = json!({"function": {"arguments": args.to_string()}});
        redact(&mut input).unwrap();
        let args: Value =
            serde_json::from_str(input["function"]["arguments"].as_str().unwrap()).unwrap();
        assert_eq!(
            args["command"],
            r#"Read "[redacted Greptile review link]" and continue"#
        );
    }
}
