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
use temporalio_common::protos::temporal::api::failure::v1::{ActivityFailureInfo, ApplicationFailureInfo, Failure};
use temporalio_common::protos::temporal::api::history::v1::history_event::Attributes;
use temporalio_common::protos::temporal::api::history::v1::{
    WorkflowExecutionCompletedEventAttributes, WorkflowExecutionFailedEventAttributes,
    WorkflowExecutionTimedOutEventAttributes,
};
use temporalio_common::protos::temporal::api::workflowservice::v1::StartWorkflowExecutionRequest;
use uuid::Uuid;
use xberg_temporal::activities::XbergActivities;
use xberg_temporal::types::{
    BatchExtractionWorkflowInput, BatchExtractionWorkflowOutput, BatchItemOutcome, EmbeddedImageOcrActivityInput,
    ExtractFormatActivityInput, ExtractionWorkflowInput, ExtractionWorkflowOutput, FetchUrlActivityInput,
    FinalizeActivityInput, IngestPlanActivityInput, MergeUrlResultsActivityInput, PostProcessActivityInput,
    SpecializedActivityInput, SpecializedWorkflowInput, UrlChildOutcome, UrlIngestionWorkflowInput,
    UrlIngestionWorkflowOutput,
};
use xberg_temporal::{BlobStore, TemporalPipelineError, TemporalResult};

const OFFLOADED_PAYLOAD_ENCODING: &[u8] = b"binary/xberg-s3-reference-v1";
const CHILD_WORKFLOW_FAILED: &str = "Child workflow failed: Child Workflow execution failed";

fn activity_failure(error: &TemporalPipelineError) -> Failure {
    let cause = Failure {
        message: error.to_string(),
        failure_info: Some(FailureInfo::ApplicationFailureInfo(ApplicationFailureInfo {
            r#type: error.error_type_name().to_owned(),
            non_retryable: true,
            ..Default::default()
        })),
        ..Default::default()
    };
    Failure {
        message: "Activity task failed".to_owned(),
        cause: Some(Box::new(cause)),
        failure_info: Some(FailureInfo::ActivityFailureInfo(ActivityFailureInfo::default())),
        ..Default::default()
    }
}

pub fn failed(error: &TemporalPipelineError) -> (EventType, Attributes) {
    (
        EventType::WorkflowExecutionFailed,
        Attributes::WorkflowExecutionFailedEventAttributes(WorkflowExecutionFailedEventAttributes {
            failure: Some(activity_failure(error)),
            ..Default::default()
        }),
    )
}

pub fn timed_out() -> (EventType, Attributes) {
    (
        EventType::WorkflowExecutionTimedOut,
        Attributes::WorkflowExecutionTimedOutEventAttributes(WorkflowExecutionTimedOutEventAttributes::default()),
    )
}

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
        Err(error) => failed(&error),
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
        "xberg.UrlIngestionWorkflow" => {
            let input = decode(&store, input).await?;
            encode(&ingest_url(&activities, workflow_id, input).await?)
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

async fn ingest_url(
    activities: &XbergActivities,
    workflow_id: String,
    input: UrlIngestionWorkflowInput,
) -> TemporalResult<UrlIngestionWorkflowOutput> {
    let UrlIngestionWorkflowInput {
        url, config, queues, ..
    } = input;
    let fetched = activities
        .fetch_url_inner(FetchUrlActivityInput {
            url: url.clone(),
            config: config.clone(),
        })
        .await?;
    let mut children = Vec::with_capacity(fetched.items.len());
    for (index, item) in fetched.items.into_iter().enumerate() {
        let document = ExtractionWorkflowInput {
            input_s3_uri: item.input_s3_uri,
            declared_mime: item.mime_type,
            filename: item.filename,
            config: config.clone(),
            layout_pages: None,
            archive_plan_s3_key: None,
            queues: queues.clone(),
        };
        let child_id = format!("{workflow_id}-url-{index}");
        let output = extract_document(activities, child_id, Uuid::new_v4().to_string(), document).await;
        children.push(UrlChildOutcome {
            index,
            source_url: item.source_url,
            is_downloaded_document: item.is_downloaded_document,
            status_code: item.status_code,
            error: output.is_err().then(|| CHILD_WORKFLOW_FAILED.to_owned()),
            result_s3_uri: output.ok().map(|output| output.result_s3_uri),
        });
    }
    let merged = activities
        .merge_url_results_inner(MergeUrlResultsActivityInput {
            workflow_id: workflow_id.clone(),
            source_url: url,
            children,
            crawl_final_urls: fetched.crawl_final_urls,
            crawl_redirect_count: fetched.crawl_redirect_count,
            crawl_unique_normalized_urls: fetched.crawl_unique_normalized_urls,
            pages_crawled: fetched.pages_crawled,
            documents_downloaded: fetched.documents_downloaded,
            crawl_error: fetched.crawl_error,
        })
        .await?;
    Ok(UrlIngestionWorkflowOutput {
        workflow_id,
        result_s3_uri: merged.result_s3_uri,
        succeeded: merged.succeeded,
        failed: merged.failed,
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
        let config = item.config_override.unwrap_or_else(|| config.clone());
        let queues = queues.clone();
        async move {
            let mut outcome = BatchItemOutcome {
                index,
                workflow_id: child_id.clone(),
                output: None,
                url_output: None,
                error: item.preparation_error,
                source: item.source,
            };
            if outcome.error.is_some() {
                return outcome;
            }
            let is_url = item.input_s3_uri.starts_with("http://") || item.input_s3_uri.starts_with("https://");
            if is_url {
                let url = UrlIngestionWorkflowInput {
                    url: item.input_s3_uri,
                    config,
                    max_concurrency,
                    queues,
                };
                outcome.url_output = ingest_url(activities, child_id, url).await.ok();
            } else {
                let document = ExtractionWorkflowInput {
                    input_s3_uri: item.input_s3_uri,
                    declared_mime: item.declared_mime,
                    filename: item.filename,
                    config,
                    layout_pages: item.layout_pages,
                    archive_plan_s3_key: None,
                    queues,
                };
                outcome.output = extract_document(activities, child_id, Uuid::new_v4().to_string(), document)
                    .await
                    .ok();
            }
            if outcome.output.is_none() && outcome.url_output.is_none() {
                outcome.error = Some(CHILD_WORKFLOW_FAILED.to_owned());
            }
            outcome
        }
    });
    let items: Vec<_> = stream::iter(children).buffered(max_concurrency.max(1)).collect().await;
    let succeeded = items.iter().filter(|item| item.error.is_none()).count();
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
