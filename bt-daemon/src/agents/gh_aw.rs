use super::{Agent, Identity, Register, Registrar};
use std::sync::Arc;

pub(crate) mod observation;
pub(crate) mod usage;

pub(crate) struct GhAw;

impl Agent for GhAw {
    fn identity(&self) -> &'static Identity {
        static IDENTITY: Identity = Identity {
            id: "gh-aw",
            source: "gh-aw",
            aliases: &[],
            display_name: "GitHub Agentic Workflows",
        };
        &IDENTITY
    }
}

impl Register for GhAw {
    fn register(self: Arc<Self>, registrar: &mut Registrar) {
        registrar.translate.insert(self);
    }
}
