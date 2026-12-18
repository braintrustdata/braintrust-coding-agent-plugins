pub(crate) mod import;
pub(crate) mod translate;
use super::{Agent, Identity, Register, Registrar};
use std::sync::Arc;

pub(crate) mod observation;
pub(crate) mod usage;

pub(crate) struct GitHubAgenticWorkflows;

impl Agent for GitHubAgenticWorkflows {
    fn identity(&self) -> &'static Identity {
        static IDENTITY: Identity = Identity {
            id: "github-agentic-workflows",
            source: "github-agentic-workflows",
            aliases: &["gh-aw"],
            display_name: "GitHub Agentic Workflows",
        };
        &IDENTITY
    }
}

impl Register for GitHubAgenticWorkflows {
    fn register(self: Arc<Self>, registrar: &mut Registrar) {
        registrar.translate.insert(self);
    }
}
