//! The data model and helpers shared by the Braintrust coding-agent daemon and
//! its agent integrations: the wire protocol, span model and translator
//! traits, transcript mirrors and attachments. It depends on no runtime,
//! storage or agent code, and the compiler keeps it that way.

pub mod attachments;
pub mod ids;
pub mod json;
pub mod subprocess;
pub mod trace;
pub mod transcript_mirror;
pub mod translate;
pub mod wire;
