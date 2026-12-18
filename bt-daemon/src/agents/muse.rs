//! Native Muse contracts. MSP, hooks, exports, and settings have separate wire
//! schemas; only hooks and exports normalize into the same tracing events.
pub(crate) mod config;
pub(crate) mod export_v1;
pub(crate) mod hooks;
pub(crate) mod ids;
pub(crate) mod images;
pub(crate) mod messages;
pub(crate) mod metadata;
pub(crate) mod msp;
pub(crate) mod outcome;
pub(crate) mod usage;

pub(crate) mod import;
pub(crate) mod provider_options;
pub(crate) mod run;
pub(crate) mod setup;
pub(crate) mod translate;
use super::{Agent, Identity, Register, Registrar};
use std::sync::Arc;

pub(crate) struct Muse;

pub(crate) const IDENTITY: Identity = Identity {
    id: "muse",
    source: "muse",
    aliases: &["muse-code"],
    display_name: "Muse Code",
};

impl Agent for Muse {
    fn identity(&self) -> &'static Identity {
        &IDENTITY
    }
}

impl Register for Muse {
    fn register(self: Arc<Self>, registrar: &mut Registrar) {
        registrar.setup.insert(self.clone());
        registrar.run.insert(self.clone());
        registrar.translate.insert(self);
    }
}
