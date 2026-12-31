//! A reservation alone does not make an attachment safe to reference.
use crate::translate::recent::RecentSet;
use braintrust_sdk_rust::api::backend::{
    extensions::{AttachmentRequest, AttachmentUploadStatus},
    BackendClient, HttpError,
};
use serde::Deserialize;
use thiserror::Error;
use uuid::Uuid;

// Give a concurrent uploader the first three delivery attempts. The consumer
// schedules these with its persisted exponential backoff, never a polling loop.
const REPLACEMENT_ATTEMPT: u32 = 3;

#[derive(Deserialize)]
struct AttachmentConflict {
    #[serde(rename = "Message")]
    message: String,
}

impl AttachmentConflict {
    fn duplicate(&self) -> bool {
        self.message.starts_with("Attachment key already exists")
    }
}

/// Older SDK diagnostics include the HTTP body twice in the error chain.
/// Decode only the first body, and only for a reservation conflict.
pub(crate) fn legacy_attachment_conflict(reason: &str) -> bool {
    let body = reason
        .strip_prefix("API error (409): request failed (409 Conflict): ")
        .or_else(|| {
            let (attempts, body) = reason
                .strip_prefix("POST /attachment failed after ")?
                .split_once(" attempt(s): request failed (409 Conflict): ")?;
            attempts.parse::<u32>().ok()?;
            Some(body)
        });
    body.is_some_and(|body| {
        AttachmentConflict::deserialize(&mut serde_json::Deserializer::from_str(body))
            .is_ok_and(|body| body.duplicate())
    })
}

#[derive(Debug, Error)]
pub(crate) enum Unverified {
    #[error("upload still in progress")]
    Uploading,
    #[error("upload failed")]
    Failed,
    #[error("missing byte count")]
    MissingLength,
    #[error("byte count mismatch")]
    WrongLength,
    #[error("unknown upload status")]
    Unknown,
}

/// Only these diagnostics reach the cursor, status and logs. SDK errors can
/// contain signed URLs, request parameters, or arbitrary response bodies.
#[derive(Debug, Error)]
pub(crate) enum AttachmentFailure {
    #[error("Attachment key already exists ({0})")]
    Reserved(Unverified),
    #[error("replacement attachment unavailable ({0}). If this persists, contact Braintrust support to repair the attachment reservations")]
    Replacement(Unverified),
    #[error("attachment request failed (HTTP {0})")]
    Http(u16),
    #[error("attachment transfer failed. Check connectivity to attachment storage")]
    Transfer,
}

impl AttachmentFailure {
    fn request(error: anyhow::Error) -> Self {
        match error.downcast_ref::<HttpError>() {
            Some(http) => Self::Http(http.status.as_u16()),
            None => Self::Transfer,
        }
    }
}

pub(super) struct AttachmentUploads {
    pub backend: BackendClient,
    // Only completed keys are retained, never attachment bytes.
    pub completed: RecentSet<String>,
}

impl AttachmentUploads {
    pub async fn upload(
        &mut self,
        mut request: AttachmentRequest,
        data: &[u8],
        session_id: &str,
        attempt: u32,
    ) -> Result<String, AttachmentFailure> {
        // The primary key already scopes the digest to the API and org. One
        // deterministic spare per session survives replay without creating
        // unbounded reservations during an object store outage.
        let replacement = Uuid::new_v5(
            &Uuid::NAMESPACE_URL,
            format!("{}/recovery/{session_id}", request.key).as_bytes(),
        )
        .to_string();
        if self.completed.contains(&request.key) {
            return Ok(request.key);
        }
        if self.completed.contains(&replacement) {
            return Ok(replacement);
        }
        match self.try_key(&request, data).await {
            Err(AttachmentFailure::Reserved(reason))
                if attempt >= REPLACEMENT_ATTEMPT
                    || matches!(reason, Unverified::Failed | Unverified::WrongLength) =>
            {
                request.key = replacement;
                self.try_key(&request, data)
                    .await
                    .map_err(|error| match error {
                        AttachmentFailure::Reserved(reason) => {
                            AttachmentFailure::Replacement(reason)
                        }
                        other => other,
                    })?;
            }
            result => result?,
        }
        self.completed.insert(request.key.clone());
        Ok(request.key)
    }

    async fn try_key(
        &self,
        request: &AttachmentRequest,
        data: &[u8],
    ) -> Result<(), AttachmentFailure> {
        let Err(error) = self.backend.upload_attachment(request, data.to_vec()).await else {
            return Ok(());
        };
        let duplicate = error.downcast_ref::<HttpError>().is_some_and(|http| {
            http.status.as_u16() == 409
                && serde_json::from_str::<AttachmentConflict>(&http.body)
                    .is_ok_and(|body| body.duplicate())
        });
        if !duplicate {
            return Err(AttachmentFailure::request(error));
        }
        let metadata = self
            .backend
            .get_attachment(request)
            .await
            .map_err(AttachmentFailure::request)?;
        let reason = match metadata.status {
            AttachmentUploadStatus::Done => match metadata.content_length {
                Some(length) if length == data.len() as u64 => return Ok(()),
                Some(_) => Unverified::WrongLength,
                None => Unverified::MissingLength,
            },
            AttachmentUploadStatus::Uploading => Unverified::Uploading,
            AttachmentUploadStatus::Error { .. } => Unverified::Failed,
            _ => Unverified::Unknown,
        };
        Err(AttachmentFailure::Reserved(reason))
    }
}
