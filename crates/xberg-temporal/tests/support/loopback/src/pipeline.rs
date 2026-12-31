//! Runs the stages of the production workflows in order, without a Temporal worker.

use std::sync::Arc;

use bytes::Bytes;
use futures::stream::{self, StreamExt};
use prost::Message;
use serde::Serialize;
use serde::de::DeserializeOwned;
use temporalio_common::protos::temporal::api::common::v1::{Payload, Payloads};
use temporalio_common::protos::temporal::api::enums::v1::EventType;
use temporalio_common::protos::temporal::api::failure::v1::failure::FailureInfo;
use temporalio_common::protos::temporal::api::failure::v1::{ApplicationFailureInfo, Failure};
use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes;
use temporalio_common::protos::temporal::api::history::v1::{
    WorkflowExecutionCompletedEventAttributes, WorkflowExecutionFailedEventAttributes,
};
use temporalio_common::protos::temporal::api::workflowservice::v1::StartWorkflowExecutionRequest;
use uuid::Uuid;
use xberg_temporal::activities::XbergActivities;
use xberg_temporal::types::{
    BatchExtractionWorkflowInput, BatchExtractionWorkflowOutput, BatchItemOutcome, EmbeddedImageOcrActivityInput,
    ExtractFormatActivityInput, ExtractionWorkflowInput, ExtractionWorkflowOutput, FinalizeActivityInput,
    IngestPlanActivityInput, PostProcessActivityInput, SpecializedActivityInput, SpecializedWorkflowInput,
};
use xberg_temporal::{BlobStore, TemporalPipelineError, TemporalResult};

const OFFLOADED_PAYLOAD_ENCODING: &[u8] = b"binary/xberg-s3-reference-v1";

pub async fn run(
    store: Arc<dyn BlobStore>,
    request: StartWorkflowExecutionRequest,
    run_id: String,
) -> (EventType, Attributes) {
    match dispatch(store, request, run_id).await {
        Ok(output) => (
            EventType::WorkflowExecutionCompleted,
            Attributes::WorkflowExecutionCompletedEventAttributes(WorkflowExecutionCompletedEventAttributes {
                result: Some(Payloads { payloads: vec![output] }),
                ..Default::default()
            }),
        ),
        Err(error) => (
            EventType::WorkflowExecutionFailed,
            Attributes::WorkflowExecutionFailedEventAttributes(WorkflowExecutionFailedEventAttributes {
                failure: Some(Failure {
                    message: error.to_string(),
                    failure_info: Some(FailureInfo::ApplicationFailureInfo(ApplicationFailureInfo {
                        r#type: error.error_type_name().to_owned(),
                        non_retryable: true,
                        ..Default::default()
                    })),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        ),
    }
}

async fn dispatch(
    store: Arc<dyn BlobStore>,
    request: StartWorkflowExecutionRequest,
    run_id: String,
) -> TemporalResult<Payload> {
    let workflow_id = request.workflow_id;
    let workflow = request.workflow_type.unwrap_or_default().name;
    let input = request
        .input
        .and_then(|input| input.payloads.into_iter().next())
        .ok_or_else(|| TemporalPipelineError::InvalidInput(format!("{workflow} started without input")))?;
    let activities = XbergActivities::new(Arc::clone(&store));
    match workflow.as_str() {
        "xberg.DocumentExtractionWorkflow" => {
            let input = decode(&store, input).await?;
            encode(&extract_document(&activities, workflow_id, run_id, input).await?)
        }
        "xberg.BatchExtractionWorkflow" => {
            let input = decode(&store, input).await?;
            encode(&extract_batch(&activities, workflow_id, input).await)
        }
        "xberg.SpecializedExtractionWorkflow" => {
            let request: SpecializedWorkflowInput = decode(&store, input).await?;
            let input = SpecializedActivityInput { workflow_id, request };
            encode(&activities.extract_specialized_inner(input).await?)
        }
        _ => Err(TemporalPipelineError::InvalidInput(format!(
            "the loopback has no {workflow}"
        ))),
    }
}

async fn extract_document(
    activities: &XbergActivities,
    workflow_id: String,
    run_id: String,
    input: ExtractionWorkflowInput,
) -> TemporalResult<ExtractionWorkflowOutput> {
    let ExtractionWorkflowInput {
        input_s3_uri,
        declared_mime,
        filename,
        config,
        layout_pages,
        ..
    } = input;
    let ingest = activities
        .ingest_and_plan_inner(IngestPlanActivityInput {
            workflow_id: workflow_id.clone(),
            input_s3_uri: input_s3_uri.clone(),
            declared_mime,
            filename: filename.clone(),
            layout_pages: layout_pages.clone(),
            config: config.clone(),
        })
        .await?;
    let plan = ingest.plan;
    if let Some(result_s3_uri) = ingest.cached_result_s3_uri {
        return Ok(ExtractionWorkflowOutput {
            workflow_id,
            result_s3_uri,
            cache_hit: true,
            mime_type: plan.mime_type,
            content_hash: plan.content_hash,
            warnings_count: ingest.cached_warnings_count,
        });
    }
    if plan.is_archive_fanout || plan.needs_structured_llm {
        return Err(TemporalPipelineError::InvalidInput(
            "the loopback runs neither archive nor LLM stages".to_owned(),
        ));
    }

    let extracted = activities
        .extract_format_inner(ExtractFormatActivityInput {
            workflow_id: workflow_id.clone(),
            run_id: run_id.clone(),
            input_s3_uri,
            mime_type: plan.mime_type.clone(),
            config: config.clone(),
            layout_pages,
            filename,
            expected_content_hash: Some(plan.content_hash.clone()),
            pdf_layout_s3_keys: Vec::new(),
        })
        .await?;
    let snapshot_s3_key = if extracted.needs_embedded_image_ocr {
        activities
            .process_embedded_images_inner(EmbeddedImageOcrActivityInput {
                workflow_id: workflow_id.clone(),
                run_id: run_id.clone(),
                snapshot_s3_key: extracted.snapshot_s3_key,
                config: config.clone(),
            })
            .await?
            .snapshot_s3_key
    } else {
        extracted.snapshot_s3_key
    };
    let processed = activities
        .postprocess_redact_render_inner(PostProcessActivityInput {
            workflow_id: workflow_id.clone(),
            run_id,
            snapshot_s3_key,
            config: config.clone(),
        })
        .await?;
    let finalized = activities
        .chunk_embed_finalize_inner(FinalizeActivityInput {
            workflow_id: workflow_id.clone(),
            postprocess_s3_key: processed.postprocess_s3_key,
            llm_output_s3_key: None,
            cache_key: plan.cache_key,
            cacheable: plan.cacheable,
            config,
        })
        .await?;
    Ok(ExtractionWorkflowOutput {
        workflow_id,
        result_s3_uri: finalized.result_s3_uri,
        cache_hit: false,
        mime_type: plan.mime_type,
        content_hash: plan.content_hash,
        warnings_count: finalized.warnings_count,
    })
}

async fn extract_batch(
    activities: &XbergActivities,
    workflow_id: String,
    input: BatchExtractionWorkflowInput,
) -> BatchExtractionWorkflowOutput {
    let BatchExtractionWorkflowInput {
        items,
        config,
        max_concurrency,
        queues,
    } = input;
    let children = items.into_iter().enumerate().map(|(index, item)| {
        let child_id = format!("{workflow_id}-item-{index}");
        let source = item.source;
        let document = ExtractionWorkflowInput {
            input_s3_uri: item.input_s3_uri,
            declared_mime: item.declared_mime,
            filename: item.filename,
            config: item.config_override.unwrap_or_else(|| config.clone()),
            layout_pages: item.layout_pages,
            archive_plan_s3_key: None,
            queues: queues.clone(),
        };
        async move {
            let outcome = match item.preparation_error {
                Some(error) => Err(error),
                None => extract_document(activities, child_id.clone(), Uuid::new_v4().to_string(), document)
                    .await
                    .map_err(|error| error.to_string()),
            };
            let (output, error) = match outcome {
                Ok(output) => (Some(output), None),
                Err(error) => (None, Some(error)),
            };
            BatchItemOutcome {
                index,
                workflow_id: child_id,
                output,
                url_output: None,
                error,
                source,
            }
        }
    });
    let items: Vec<_> = stream::iter(children).buffered(max_concurrency.max(1)).collect().await;
    let succeeded = items.iter().filter(|item| item.output.is_some()).count();
    BatchExtractionWorkflowOutput {
        failed: items.len() - succeeded,
        workflow_id,
        items,
        succeeded,
        result_s3_uri: None,
    }
}

fn codec_error(error: impl std::fmt::Display) -> TemporalPipelineError {
    TemporalPipelineError::Codec(error.to_string())
}

async fn decode<T: DeserializeOwned>(store: &Arc<dyn BlobStore>, payload: Payload) -> TemporalResult<T> {
    let offloaded = payload
        .metadata
        .get("encoding")
        .is_some_and(|encoding| encoding == OFFLOADED_PAYLOAD_ENCODING);
    let data = if offloaded {
        let id = std::str::from_utf8(&payload.data).map_err(codec_error)?;
        let stored = store.get_bytes(&format!("payloads/v1/{id}")).await?;
        Payload::decode(stored).map_err(codec_error)?.data
    } else {
        payload.data
    };
    serde_json::from_slice(&Bytes::from(data)).map_err(codec_error)
}

fn encode(value: &impl Serialize) -> TemporalResult<Payload> {
    Ok(Payload {
        metadata: [("encoding".to_owned(), b"json/plain".to_vec())].into(),
        data: serde_json::to_vec(value).map_err(codec_error)?,
        ..Default::default()
    })
}
