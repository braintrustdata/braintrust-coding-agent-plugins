pub(crate) mod setup;
pub(crate) mod translate;
use super::{Agent, Identity, Register, Registrar};
use std::sync::Arc;

mod hook_transcript;
mod session_summary;
pub(crate) use hook_transcript::HookTranscript;
pub(crate) use session_summary::{SessionSummary, MAX_SESSION_SUMMARY_BYTES};

pub(crate) struct Grok;

pub(crate) const IDENTITY: Identity = Identity {
    id: "grok",
    source: "grok",
    aliases: &[],
    display_name: "Grok Build TUI",
};

impl Agent for Grok {
    fn identity(&self) -> &'static Identity {
        &IDENTITY
    }
}

impl Register for Grok {
    fn register(self: Arc<Self>, registrar: &mut Registrar) {
        registrar.setup.insert(self.clone());
        registrar.translate.insert(self);
    }
}
