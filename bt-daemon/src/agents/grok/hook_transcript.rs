use crate::transcript_mirror::GrokReferences;
use serde::Deserialize;
use std::path::Path;

/// Newer Grok versions send both path keys in one hook. Deserialize them
/// separately so sending both spellings does not invalidate the event.
#[derive(Deserialize)]
pub(crate) struct HookTranscript {
    #[serde(rename = "transcriptPath")]
    camel_case_path: Option<String>,
    transcript_path: Option<String>,
    #[serde(rename = "_bt_grok_transcript_mirrors")]
    pub mirrors: Option<GrokReferences>,
    /// Session title frozen from `summary.json` when the hook was captured.
    #[serde(rename = "_bt_grok_session_title")]
    pub session_title: Option<String>,
}

impl HookTranscript {
    pub fn decode(payload: &serde_json::Value) -> serde_json::Result<Self> {
        Self::deserialize(payload)
    }

    pub fn path(&self) -> Option<&Path> {
        self.camel_case_path
            .as_deref()
            .filter(|path| !path.is_empty())
            .or(self.transcript_path.as_deref())
            .filter(|path| !path.is_empty())
            .map(Path::new)
    }

    pub fn is_agent_host(&self) -> bool {
        // The unified CLI writes agent-transcripts/<session>/<session>.jsonl.
        // Legacy Grok reports updates.jsonl or chat_history.jsonl instead.
        self.path().is_some_and(|path| {
            path.extension()
                .is_some_and(|extension| extension == "jsonl")
                && path.parent().is_some_and(|dir| {
                    dir.file_name() == path.file_stem()
                        && dir.parent().and_then(Path::file_name)
                            == Some(std::ffi::OsStr::new("agent-transcripts"))
                })
        })
    }
}
