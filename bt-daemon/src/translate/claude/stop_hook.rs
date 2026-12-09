use crate::json::Field;
use serde::Deserialize;
use serde_json::Value;

#[derive(Default, Deserialize)]
pub(super) struct StopHook {
    #[serde(default)]
    last_assistant_message: Field<Reply>,
    #[serde(default)]
    output: Field<Reply>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Reply {
    Text(String),
    // Some producers supply JSON output with an open-ended schema.
    Structured(Value),
}

impl Reply {
    fn into_value(self) -> Value {
        match self {
            Self::Text(text) => Value::String(text),
            Self::Structured(value) => value,
        }
    }
}

impl StopHook {
    pub(super) fn into_output(self, report: Option<Value>) -> Option<Value> {
        if let Some(report) = report {
            return [self.last_assistant_message, self.output]
                .into_iter()
                .find_map(|reply| match reply {
                    Field::Value(Reply::Text(text)) if text.trim().is_empty() => None,
                    Field::Value(reply) => Some(reply.into_value()),
                    Field::Missing | Field::Null => None,
                })
                .or(Some(report));
        }

        let reply = if self.last_assistant_message.is_missing() {
            self.output
        } else {
            self.last_assistant_message
        };
        match reply {
            Field::Missing => None,
            Field::Null => Some(Value::Null),
            Field::Value(reply) => Some(reply.into_value()),
        }
    }
}
