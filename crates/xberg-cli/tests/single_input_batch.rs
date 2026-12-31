//! A one-input batch reports a failed input the way a larger batch does.

mod cli;

use std::future::Future;

use cli::xberg;
use xberg::cancellation::CancellationToken;
use xberg::core::config::{ExtractionErrorItem, ExtractionResult};
use xberg::engine::seams::PipelineExecutor;
use xberg::{ExtractInput, ExtractInputKind, ExtractInputWithOptions, ExtractionConfig, XbergError};
use xberg_temporal::{RuntimeConfig, TemporalPipelineError, XbergTemporalClient};
use xberg_temporal_loopback::LoopbackServices;

const CORRUPT_PDF: &[u8] = b"%PDF-1.7\nnot a document";

fn run<T>(future: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build a runtime")
        .block_on(future)
}

async fn connect(settings: &RuntimeConfig) -> XbergTemporalClient {
    XbergTemporalClient::connect(settings)
        .await
        .expect("connect to the loopback services")
}

async fn extract_batch(
    client: &XbergTemporalClient,
    inputs: Vec<ExtractInput>,
    config: &ExtractionConfig,
) -> xberg::Result<ExtractionResult> {
    let inputs = inputs.into_iter().map(ExtractInputWithOptions::new).collect();
    PipelineExecutor::extract_batch(client, inputs, config).await
}

fn corrupt_pdf() -> ExtractInput {
    ExtractInput::from_bytes(CORRUPT_PDF, "application/pdf", Some("corrupt.pdf".to_owned()))
}

fn readable_text() -> ExtractInput {
    ExtractInput::from_bytes(*b"readable", "text/plain", Some("readable.txt".to_owned()))
}

fn only_error(result: &ExtractionResult) -> &ExtractionErrorItem {
    assert_eq!(result.errors.len(), 1, "{:?}", result.errors);
    assert_eq!(result.summary.errors, 1);
    &result.errors[0]
}

fn failure_alone_and_in_a_pair(
    input: ExtractInput,
    config: &ExtractionConfig,
) -> (ExtractionErrorItem, ExtractionErrorItem) {
    let services = LoopbackServices::start();
    run(async {
        let client = connect(&services.runtime_config()).await;
        let alone = extract_batch(&client, vec![input.clone()], config)
            .await
            .expect("a one-input batch reports the failed input");
        let pair = extract_batch(&client, vec![input, readable_text()], config)
            .await
            .expect("a two-input batch reports the failed input");
        assert!(alone.results.is_empty());
        assert_eq!((alone.summary.inputs, alone.summary.results), (1, 0));
        assert_eq!((pair.summary.inputs, pair.summary.results), (2, 1));

        let (alone, pair) = (only_error(&alone).clone(), only_error(&pair).clone());
        assert_eq!(
            (alone.index, alone.code, &alone.error_type, &alone.source),
            (pair.index, pair.code, &pair.error_type, &pair.source)
        );
        (alone, pair)
    })
}

#[test]
fn a_document_that_fails_in_its_workflow_is_reported_with_its_cause() {
    let (alone, _) = failure_alone_and_in_a_pair(corrupt_pdf(), &ExtractionConfig::default());

    assert_eq!(alone.source, "corrupt.pdf");
    assert!(alone.message.contains("Parsing error"), "{}", alone.message);
    assert!(!alone.message.contains("Activity task failed"), "{}", alone.message);
}

#[test]
fn a_url_that_cannot_be_fetched_is_reported_with_its_cause() {
    let url = "http://127.0.0.1:1/report.pdf";
    let (alone, _) = failure_alone_and_in_a_pair(ExtractInput::from_uri(url), &ExtractionConfig::default());

    assert_eq!(alone.source, url);
    assert!(alone.message.contains("URL scrape failed"), "{}", alone.message);
}

#[test]
fn an_input_that_cannot_be_prepared_is_reported_like_in_a_larger_batch() {
    let mut without_local_files = ExtractionConfig::default();
    without_local_files.url.allow_local_file_inputs = false;
    let default = ExtractionConfig::default();
    let without_payload = ExtractInput {
        kind: ExtractInputKind::Bytes,
        ..Default::default()
    };
    let cases = [
        (ExtractInput::from_uri("/definitely/missing.txt"), &default),
        (ExtractInput::from_uri("/etc/hostname"), &without_local_files),
        (ExtractInput::from_uri("ftp://example.com/report.pdf"), &default),
        (ExtractInput::from_uri("s3://another-bucket/report.pdf"), &default),
        (without_payload, &default),
    ];
    for (input, config) in cases {
        let (alone, pair) = failure_alone_and_in_a_pair(input, config);
        assert_eq!(alone.message, pair.message);
    }
}

#[test]
fn a_document_that_exceeds_its_extraction_timeout_is_reported() {
    let services = LoopbackServices::start_without_worker();
    let config = ExtractionConfig {
        extraction_timeout_secs: Some(1),
        ..Default::default()
    };
    let result = run(async {
        let client = connect(&services.runtime_config()).await;
        extract_batch(&client, vec![readable_text()], &config).await
    })
    .expect("a one-input batch reports the timeout");

    let error = only_error(&result);
    assert_eq!((error.index, error.code), (0, 1017));
    assert_eq!(error.error_type, "workflow_error");
    assert_eq!(error.source, "readable.txt");
    assert!(error.message.contains("timed out"), "{}", error.message);
}

#[test]
fn a_cancelled_call_fails_as_cancelled() {
    let services = LoopbackServices::start_without_worker();
    let token = CancellationToken::new();
    token.cancel();
    let config = ExtractionConfig {
        cancel_token: Some(token),
        ..Default::default()
    };
    let error = run(async {
        let client = connect(&services.runtime_config()).await;
        extract_batch(&client, vec![readable_text()], &config).await
    })
    .expect_err("a cancelled call fails");

    assert!(matches!(error, XbergError::Cancelled), "{error:?}");
}

#[test]
fn a_service_failure_fails_the_call() {
    let services = LoopbackServices::start();
    let mut without_bucket = services.runtime_config();
    without_bucket.storage.bucket = "missing".to_owned();
    let mut without_namespace = services.runtime_config();
    without_namespace.temporal.namespace = "missing".to_owned();

    for settings in [without_bucket, without_namespace] {
        let outcome = run(async {
            let client = connect(&settings).await;
            extract_batch(&client, vec![readable_text()], &ExtractionConfig::default()).await
        });
        assert!(matches!(outcome, Err(XbergError::Other(_))), "{outcome:?}");
    }
}

#[test]
fn a_worker_that_fails_for_another_reason_than_its_input_fails_the_call() {
    let failures: [fn() -> TemporalPipelineError; 3] = [
        || TemporalPipelineError::Storage("the object store is unavailable".to_owned()),
        || TemporalPipelineError::Codec("a stored result cannot be decoded".to_owned()),
        || TemporalPipelineError::Temporal("a worker task was aborted".to_owned()),
    ];
    for failure in failures {
        let services = LoopbackServices::start_with_failing_worker(failure);
        let outcome = run(async {
            let client = connect(&services.runtime_config()).await;
            extract_batch(&client, vec![readable_text()], &ExtractionConfig::default()).await
        });
        assert!(matches!(outcome, Err(XbergError::Other(_))), "{outcome:?}");
    }
}

#[test]
fn a_successful_batch_keeps_its_output_and_metadata() {
    let services = LoopbackServices::start();
    let result = run(async {
        let client = connect(&services.runtime_config()).await;
        extract_batch(&client, vec![readable_text()], &ExtractionConfig::default()).await
    })
    .expect("extract a readable document");

    assert!(result.errors.is_empty());
    assert_eq!((result.summary.inputs, result.summary.results), (1, 1));
    let metadata = &result.results[0].metadata;
    assert_eq!(metadata.additional["source_index"], 0);
    assert!(metadata.extraction_duration_ms.is_some());
}

#[test]
fn a_single_extraction_still_fails_for_a_failed_document() {
    let services = LoopbackServices::start();
    let error = run(async {
        let client = connect(&services.runtime_config()).await;
        client.extract_single(corrupt_pdf(), &ExtractionConfig::default()).await
    })
    .expect_err("a single extraction fails");

    assert!(matches!(error, XbergError::Other(_)), "{error:?}");
}

#[test]
fn the_cli_exits_with_an_error_when_the_only_file_fails() {
    let directory = tempfile::tempdir().expect("create an input directory");
    let input = directory.path().join("corrupt.pdf");
    std::fs::write(&input, CORRUPT_PDF).expect("write a corrupt document");
    let input = input.to_str().expect("a UTF-8 path");

    let batch = xberg()
        .args(["batch", input, "--format", "json"])
        .output()
        .expect("run xberg batch");
    assert!(!batch.status.success());
    let envelope: serde_json::Value = serde_json::from_slice(&batch.stdout).expect("a JSON envelope on stdout");
    assert_eq!(envelope["results"], serde_json::json!([]));
    assert_eq!(envelope["errors"][0]["index"], 0);
    assert_eq!(envelope["errors"][0]["source"], input);

    let extract = xberg().args(["extract", input]).output().expect("run xberg extract");
    assert!(!extract.status.success());
}
