//! The route-local sink adapter is one stage in the routing container.
use super::{recovery::RetryCondition, Stage};
use crate::{
    sink::{AttachmentFailure, Sink},
    wire::SessionConfig,
};
use braintrust_sdk_rust::api::backend::HttpError;

pub(crate) enum Operation {
    Emit(Vec<crate::translate::CowSpanOp>),
    Flush,
}

pub(crate) struct Input {
    pub config: SessionConfig,
    pub operation: Operation,
}

#[derive(Default)]
pub(crate) struct State {
    pub pending: bool,
    pub pending_span_ids: Option<Vec<String>>,
    pub permalink: Option<String>,
}

pub(crate) enum Outcome {
    Emitted {
        result: Result<u64, Failure>,
        state: State,
    },
    Flushed {
        result: Result<(), Failure>,
        state: State,
    },
}

pub(crate) struct Failure {
    pub cause: anyhow::Error,
    pub retry: RetryCondition,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.cause.fmt(f)
    }
}
impl std::fmt::Debug for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubmissionFailure")
            .field("cause", &self.cause.to_string())
            .field("retry", &self.retry)
            .finish()
    }
}
impl std::error::Error for Failure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause.as_ref())
    }
}

impl Failure {
    fn classify(cause: anyhow::Error) -> Self {
        use braintrust_sdk_rust::BraintrustError;

        // A reserved key says nothing about delivery configuration. The sink
        // will recheck the object before referencing it on resubmission.
        let attachment_status = match cause.downcast_ref::<AttachmentFailure>() {
            Some(AttachmentFailure::Http(status)) => Some(*status),
            Some(
                AttachmentFailure::Reserved(_)
                | AttachmentFailure::Replacement(_)
                | AttachmentFailure::Transfer,
            ) => {
                return Self {
                    cause,
                    retry: RetryCondition::Transient,
                };
            }
            None => None,
        };
        let sdk_error = cause
            .chain()
            .find_map(|error| error.downcast_ref::<BraintrustError>());
        // Delivery rejections carry the API status. Attachment uploads fail
        // with the API client's HTTP error, which carries the same status.
        let status = attachment_status.or_else(|| match sdk_error {
            Some(BraintrustError::Api { status, .. }) => Some(*status),
            _ => cause
                .chain()
                .find_map(|error| error.downcast_ref::<HttpError>())
                .map(|error| error.status.as_u16()),
        });
        let retry = match (status, sdk_error) {
            (Some(401), _) => RetryCondition::Credentials,
            (Some(403 | 404), _) => RetryCondition::Configuration { recheck: true },
            (Some(408 | 429 | 500..=599), _)
            | (
                _,
                Some(
                    BraintrustError::Http(_)
                    | BraintrustError::Network(_)
                    | BraintrustError::ChannelClosed,
                ),
            )
            | (None, None) => RetryCondition::Transient,
            _ => RetryCondition::Configuration { recheck: false },
        };
        Self { cause, retry }
    }
}

pub(crate) struct Submission {
    sink: Box<dyn Sink>,
}

impl Submission {
    pub fn new(sink: Box<dyn Sink>) -> Self {
        Self { sink }
    }

    pub(super) fn state(&self) -> State {
        State {
            pending: self.sink.has_pending_delivery(),
            pending_span_ids: self.sink.pending_delivery_span_ids(),
            permalink: self.sink.permalink(),
        }
    }
}

#[async_trait::async_trait]
impl Stage for Submission {
    type Input = Input;
    type Outcome = Outcome;

    async fn process(&mut self, input: &Self::Input) -> Self::Outcome {
        self.sink.configure(&input.config);
        match &input.operation {
            Operation::Emit(ops) => {
                let result = if ops.is_empty() {
                    Ok(0)
                } else {
                    self.sink.emit_shared(ops).await.map_err(Failure::classify)
                };
                Outcome::Emitted {
                    result,
                    state: self.state(),
                }
            }
            Operation::Flush => {
                let result = self.sink.flush().await.map_err(Failure::classify);
                Outcome::Flushed {
                    result,
                    state: self.state(),
                }
            }
        }
    }
}
