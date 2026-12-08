//! A Codex thread name captured with a hook or import envelope.
//!
//! Codex keeps thread names only in its shared, mutable index. Capture reads
//! the current name when the envelope is built and journals it in the payload,
//! so translation and journal replay never consult the index themselves.

use serde::{Deserialize, Serialize};
use std::path::Path;

/// Payload field that carries the captured name.
const FIELD: &str = "_bt_codex_thread_name";

/// The name a Codex thread had when its envelope was captured.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ThreadName {
    /// The Codex thread the name belongs to.
    pub thread_id: String,
    pub name: String,
    /// When Codex recorded the name. Repeating an earlier name gets a new
    /// timestamp, so its envelope is not mistaken for the earlier capture.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
}

/// The capture field within an envelope payload.
#[derive(Deserialize)]
struct Captured {
    #[serde(rename = "_bt_codex_thread_name")]
    thread_name: Option<ThreadName>,
}

impl ThreadName {
    /// Look up `thread_id`'s current name in the index at `index`.
    pub(crate) fn capture(index: &Path, thread_id: &str) -> Option<Self> {
        super::session_index::latest_thread_name(index, thread_id).map(|entry| Self {
            thread_id: thread_id.to_owned(),
            name: entry.name,
            updated_at: entry.updated_at,
        })
    }

    /// Look up the current name of `thread_id` and, when it has one, record
    /// it in `payload`. Capture is best-effort: any failure leaves the
    /// payload unchanged.
    pub(crate) fn stamp(payload: &mut serde_json::Value, index: &Path, thread_id: &str) {
        let Some(captured) = Self::capture(index, thread_id) else {
            return;
        };
        let (Some(object), Ok(value)) = (payload.as_object_mut(), serde_json::to_value(captured))
        else {
            return;
        };
        object.insert(FIELD.into(), value);
    }

    /// The name captured in `payload`, if any.
    pub(crate) fn decode(payload: &serde_json::Value) -> Option<Self> {
        Captured::deserialize(payload).ok()?.thread_name
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn stamp_round_trips_the_latest_name_and_fails_open() {
        let dir = tempfile::tempdir().unwrap();
        let index = super::super::session_index::path_in(dir.path());
        let mut payload = json!({"session_id": "thread-a"});
        ThreadName::stamp(&mut payload, &index, "thread-a");
        assert_eq!(payload, json!({"session_id": "thread-a"}));
        assert_eq!(ThreadName::decode(&payload), None);

        std::fs::write(
            &index,
            concat!(
                "{\"id\":\"thread-a\",\"thread_name\":\"Placeholder\"}\n",
                "{\"id\":\"thread-a\",\"thread_name\":\"Generated title\"}\n",
            ),
        )
        .unwrap();
        ThreadName::stamp(&mut payload, &index, "thread-a");
        assert_eq!(
            payload[FIELD],
            json!({"thread_id": "thread-a", "name": "Generated title"})
        );
        assert_eq!(
            ThreadName::decode(&payload),
            Some(ThreadName {
                thread_id: "thread-a".into(),
                name: "Generated title".into(),
                updated_at: None,
            })
        );

        let mut not_object = json!("raw");
        ThreadName::stamp(&mut not_object, &index, "thread-a");
        assert_eq!(not_object, json!("raw"));
        assert_eq!(
            ThreadName::decode(&json!({"_bt_codex_thread_name": "garbled"})),
            None
        );
    }
}
