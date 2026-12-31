//! Error types and retryability classification for Temporal activities and workflows.

use temporalio_sdk::ApplicationFailure;
use temporalio_sdk::activities::ActivityError;
use thiserror::Error;
use xberg::XbergError;
use xberg::core::config::ExtractionErrorItem;

const STORAGE_ERROR_TYPE: &str = "XbergStorageError";
const CODEC_ERROR_TYPE: &str = "XbergCodecError";
const TEMPORAL_ERROR_TYPE: &str = "XbergTemporalError";

pub(crate) fn is_service_error_type(type_name: &str) -> bool {
    [STORAGE_ERROR_TYPE, CODEC_ERROR_TYPE, TEMPORAL_ERROR_TYPE].contains(&type_name)
}

/// Result alias for `xberg-temporal`.
pub type TemporalResult<T> = std::result::Result<T, TemporalPipelineError>;

/// Classification of whether a failure should be retried by Temporal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retryability {
    /// Transient error: Temporal should retry according to the stage's retry policy.
    Retryable,
    /// Permanent error: Temporal should fail the activity immediately without retrying.
    NonRetryable,
    /// Cooperative cancellation: map directly to `ActivityError::cancelled()`.
    Cancelled,
}

/// Top-level error type for the Temporal pipeline and S3/MinIO storage layer.
#[derive(Debug, Error)]
pub enum TemporalPipelineError {
    /// Invalid or missing configuration (non-retryable).
    #[error("configuration error: {0}")]
    Config(String),

    /// Invalid input or S3 URI (non-retryable).
    #[error("invalid input: {0}")]
    InvalidInput(String),

    /// Object not found in S3/MinIO (non-retryable for missing user input).
    #[error("object not found in storage: {0}")]
    ObjectNotFound(String),

    /// The execution does not exist or is not an Xberg extraction job.
    #[error("extraction job not found: {0}")]
    JobNotFound(String),

    /// Transient or transport-level S3/MinIO error (retryable).
    #[error("object storage error: {0}")]
    Storage(String),

    /// Snapshot or payload serialization/compression error (non-retryable).
    #[error("snapshot codec error: {0}")]
    Codec(String),

    /// Underlying Xberg extraction/pipeline error.
    #[error(transparent)]
    Xberg(#[from] XbergError),

    /// Temporal client or worker runtime error.
    #[error("temporal runtime error: {0}")]
    Temporal(String),

    /// A workflow ran but could not process its input.
    #[error("workflow '{workflow_id}' failed: {reason}")]
    WorkflowFailed { workflow_id: String, reason: String },
}

impl TemporalPipelineError {
    /// Classify whether Temporal should retry this error.
    pub fn retryability(&self) -> Retryability {
        match self {
            Self::Config(_)
            | Self::InvalidInput(_)
            | Self::ObjectNotFound(_)
            | Self::JobNotFound(_)
            | Self::Codec(_)
            | Self::WorkflowFailed { .. } => Retryability::NonRetryable,
            Self::Storage(_) | Self::Temporal(_) => Retryability::Retryable,
            Self::Xberg(err) => classify_xberg_error(err),
        }
    }

    /// Stable machine-readable Temporal application failure type name.
    pub fn error_type_name(&self) -> &'static str {
        match self {
            Self::Config(_) => "XbergConfigError",
            Self::InvalidInput(_) => "XbergInvalidInput",
            Self::ObjectNotFound(_) => "XbergObjectNotFound",
            Self::JobNotFound(_) => "XbergJobNotFound",
            Self::Storage(_) => STORAGE_ERROR_TYPE,
            Self::Codec(_) => CODEC_ERROR_TYPE,
            Self::Temporal(_) => TEMPORAL_ERROR_TYPE,
            Self::WorkflowFailed { .. } => "XbergWorkflowFailed",
            Self::Xberg(err) => xberg_error_type_name(err),
        }
    }

    /// Convert into a Temporal [`ActivityError`] with accurate retryability and type metadata.
    pub fn into_activity_error(self) -> ActivityError {
        let retryability = self.retryability();
        let type_name = self.error_type_name().to_string();
        tracing::warn!(
            error = %self,
            retryability = ?retryability,
            error_type = %type_name,
            "Temporal activity failed"
        );
        match retryability {
            Retryability::Cancelled => ActivityError::cancelled(),
            Retryability::NonRetryable => {
                let failure = ApplicationFailure::builder(self)
                    .type_name(type_name)
                    .non_retryable(true)
                    .build();
                ActivityError::application(failure)
            }
            Retryability::Retryable => {
                let failure = ApplicationFailure::builder(self)
                    .type_name(type_name)
                    .non_retryable(false)
                    .build();
                ActivityError::application(failure)
            }
        }
    }
}

pub(crate) fn workflow_error_item(index: usize, source: String, message: String) -> ExtractionErrorItem {
    ExtractionErrorItem {
        index,
        code: 1017,
        error_type: "workflow_error".to_owned(),
        source,
        message,
    }
}

/// Classify an [`XbergError`] into retryable, non-retryable, or cancelled for Temporal.
pub fn classify_xberg_error(err: &XbergError) -> Retryability {
    match err {
        XbergError::Cancelled => Retryability::Cancelled,

        // Permanent input / config / security / format failures: retrying won't help.
        XbergError::Validation { .. }
        | XbergError::UnsupportedFormat(_)
        | XbergError::Parsing { .. }
        | XbergError::Security { .. }
        | XbergError::MissingDependency(_)
        | XbergError::Serialization { .. } => Retryability::NonRetryable,

        // Transient I/O, timeouts, locks, external model/API/OCR/embedding/transcription failures:
        // worth retrying on another worker or after backoff.
        XbergError::Io(_)
        | XbergError::Timeout { .. }
        | XbergError::LockPoisoned(_)
        | XbergError::Cache { .. }
        | XbergError::Ocr { .. }
        | XbergError::ImageProcessing { .. }
        | XbergError::Embedding { .. }
        | XbergError::Reranking { .. }
        | XbergError::Transcription { .. }
        | XbergError::Plugin { .. }
        | XbergError::Other(_) => Retryability::Retryable,
    }
}

/// Stable Temporal `ApplicationFailure` type name for an [`XbergError`].
pub fn xberg_error_type_name(err: &XbergError) -> &'static str {
    match err {
        XbergError::Io(_) => "XbergIoError",
        XbergError::Parsing { .. } => "XbergParsingError",
        XbergError::Ocr { .. } => "XbergOcrError",
        XbergError::Validation { .. } => "XbergValidationError",
        XbergError::Cache { .. } => "XbergCacheError",
        XbergError::ImageProcessing { .. } => "XbergImageProcessingError",
        XbergError::Serialization { .. } => "XbergSerializationError",
        XbergError::MissingDependency(_) => "XbergMissingDependency",
        XbergError::Plugin { .. } => "XbergPluginError",
        XbergError::LockPoisoned(_) => "XbergLockPoisoned",
        XbergError::UnsupportedFormat(_) => "XbergUnsupportedFormat",
        XbergError::Embedding { .. } => "XbergEmbeddingError",
        XbergError::Reranking { .. } => "XbergRerankingError",
        XbergError::Transcription { .. } => "XbergTranscriptionError",
        XbergError::Timeout { .. } => "XbergTimeoutError",
        XbergError::Cancelled => "XbergCancelled",
        XbergError::Security { .. } => "XbergSecurityError",
        XbergError::Other(_) => "XbergOtherError",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_retryable_xberg_errors_map_to_non_retryable_activity_error() {
        let err = TemporalPipelineError::Xberg(XbergError::validation("bad config".to_string()));
        assert_eq!(err.retryability(), Retryability::NonRetryable);
        match err.into_activity_error() {
            ActivityError::Application(app) => {
                assert!(app.is_non_retryable());
                assert_eq!(app.type_name(), Some("XbergValidationError"));
            }
            other => panic!("expected application error, got {other:?}"),
        }
    }

    #[test]
    fn io_and_storage_errors_are_retryable() {
        let err = TemporalPipelineError::Storage("minio 503".to_string());
        assert_eq!(err.retryability(), Retryability::Retryable);
        match err.into_activity_error() {
            ActivityError::Application(app) => {
                assert!(!app.is_non_retryable());
                assert_eq!(app.type_name(), Some("XbergStorageError"));
            }
            other => panic!("expected application error, got {other:?}"),
        }
    }

    #[test]
    fn cancelled_xberg_error_maps_to_activity_cancelled() {
        let err = TemporalPipelineError::Xberg(XbergError::Cancelled);
        assert_eq!(err.retryability(), Retryability::Cancelled);
        assert!(matches!(err.into_activity_error(), ActivityError::Cancelled { .. }));
    }
}
