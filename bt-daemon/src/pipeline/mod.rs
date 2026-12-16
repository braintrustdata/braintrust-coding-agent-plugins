//! Typed stage contracts and completion-preserving channel messages.

pub(crate) mod delivery;
pub(crate) mod input;
pub(crate) mod live;
pub(crate) mod plugins;
pub(crate) mod prepare;
pub(crate) mod roots;
pub(crate) mod routing;
pub(crate) mod submission;

pub(crate) use delivery::{Completion, Delivery};

// async_trait adds a redundant must_use annotation to its boxed futures.
#[allow(clippy::double_must_use)]
#[async_trait::async_trait]
pub(crate) trait Stage: Send {
    type Input: Sync;
    type Outcome: Send;

    async fn process(&mut self, input: &Self::Input) -> Self::Outcome;
}

pub(crate) mod cursor;
mod signed_review_links;
pub(crate) mod translation;

pub(crate) mod consumer;

pub(crate) mod recovery;

#[cfg(test)]
mod attachment_tests;
