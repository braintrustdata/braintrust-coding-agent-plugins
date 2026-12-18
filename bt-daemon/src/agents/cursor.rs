pub(crate) mod import;
pub(crate) mod run;
pub(crate) mod schema;
pub(crate) mod setup;
pub(crate) mod translate;
use super::{Agent, Identity, Register, Registrar};
use std::sync::Arc;

pub(crate) struct Cursor;

pub(crate) const IDENTITY: Identity = Identity {
    id: "cursor",
    source: "cursor",
    aliases: &[],
    display_name: "Grok Build desktop",
};

impl Agent for Cursor {
    fn identity(&self) -> &'static Identity {
        &IDENTITY
    }
}

impl Register for Cursor {
    fn register(self: Arc<Self>, registrar: &mut Registrar) {
        registrar.setup.insert(self.clone());
        registrar.run.insert(self.clone());
        registrar.translate.insert(self.clone());
        registrar.import.insert(self);
    }
}
