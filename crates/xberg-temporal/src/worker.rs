//! Scalable multi-queue Temporal Worker host for Xberg.
//!
//! A single `xberg worker` process can listen on all task queues (`--queues all`,
//! ideal for single-node or dev deployments) or specialize on a subset such as
//! `--queues cpu`, `--queues ocr` (GPU nodes), `--queues llm`, or `--queues embed`.

use std::sync::Arc;

use futures::future::try_join_all;
use temporalio_sdk::{Runtime, Worker, WorkerOptions};

use crate::activities::XbergActivities;
use crate::client::connect_temporal_client_with_store;
use crate::config::{RuntimeConfig, env_var, load_dotenv_map};
use crate::error::{TemporalPipelineError, TemporalResult};
use crate::storage::{BlobStore, ObjectStoreBlobStore};
use crate::workflows::{
    BatchExtractionWorkflow, ChunkTextWorkflow, DocumentExtractionWorkflow, EmbedTextWorkflow,
    SpecializedExtractionWorkflow, UrlIngestionWorkflow,
};

/// Options controlling worker queue subscriptions and concurrency.
#[derive(Debug, Clone)]
pub struct WorkerRunOptions {
    /// Queue selector (`"all"` or comma-separated aliases/names such as `"cpu,ocr"`).
    pub queue_selector: String,
}

impl WorkerRunOptions {
    /// Select queues from `queue_override`, then `XBERG_TEMPORAL_QUEUES` in the environment or
    /// `.env`, then `"all"`. Blank values count as unset.
    pub fn from_env(queue_override: Option<String>) -> Self {
        Self {
            queue_selector: queue_override
                .filter(|selector| !selector.trim().is_empty())
                .or_else(|| env_var("XBERG_TEMPORAL_QUEUES", &load_dotenv_map()))
                .unwrap_or_else(|| "all".to_string()),
        }
    }
}

impl Default for WorkerRunOptions {
    fn default() -> Self {
        Self::from_env(None)
    }
}

/// Start and run Temporal worker(s) until Ctrl-C / SIGTERM or a fatal error.
pub async fn run_worker(cfg: &RuntimeConfig, opts: WorkerRunOptions) -> TemporalResult<()> {
    if let Err(err) = crate::deepseek_ocr::register_deepseek_api_ocr_backend() {
        tracing::warn!(error = %err, "Failed to register built-in deepseek-api OCR backend");
    }
    if let Err(err) = crate::aws_textract::register_aws_textract_ocr_backend() {
        tracing::warn!(error = %err, "Failed to register built-in aws-textract OCR backend");
    }
    if let Err(err) = crate::gcp_documentai::register_gcp_documentai_ocr_backend() {
        tracing::warn!(error = %err, "Failed to register built-in gcp-documentai OCR backend");
    }

    let store: Arc<dyn BlobStore> = Arc::new(ObjectStoreBlobStore::from_s3_config(&cfg.storage)?);
    let queues = cfg.temporal.queues.resolve_worker_queues(&opts.queue_selector);
    let cpu_queue = cfg.temporal.queues.cpu.clone();

    tracing::info!(
        temporal_address = %cfg.temporal.address,
        namespace = %cfg.temporal.namespace,
        bucket = %cfg.storage.bucket,
        queues = ?queues,
        "Starting Xberg Temporal worker"
    );

    let client = connect_temporal_client_with_store(&cfg.temporal, Arc::clone(&store)).await?;
    let runtime = Runtime::from_current_tokio(Default::default())
        .map_err(|e| TemporalPipelineError::Temporal(format!("failed to init Temporal runtime: {e}")))?;

    let mut workers = Vec::with_capacity(queues.len());
    let mut shutdown_handles = Vec::with_capacity(queues.len());

    for queue in queues {
        let is_workflow_queue = queue == cpu_queue;
        let activities = XbergActivities::new(Arc::clone(&store));

        let mut builder = WorkerOptions::new(queue.clone()).register_activities(activities);
        if is_workflow_queue {
            builder = builder
                .register_workflow::<DocumentExtractionWorkflow>()
                .map_err(|e| TemporalPipelineError::Temporal(format!("register DocumentExtractionWorkflow: {e}")))?
                .register_workflow::<SpecializedExtractionWorkflow>()
                .map_err(|e| TemporalPipelineError::Temporal(format!("register SpecializedExtractionWorkflow: {e}")))?
                .register_workflow::<BatchExtractionWorkflow>()
                .map_err(|e| TemporalPipelineError::Temporal(format!("register BatchExtractionWorkflow: {e}")))?
                .register_workflow::<UrlIngestionWorkflow>()
                .map_err(|e| TemporalPipelineError::Temporal(format!("register UrlIngestionWorkflow: {e}")))?
                .register_workflow::<ChunkTextWorkflow>()
                .map_err(|e| TemporalPipelineError::Temporal(format!("register ChunkTextWorkflow: {e}")))?
                .register_workflow::<EmbedTextWorkflow>()
                .map_err(|e| TemporalPipelineError::Temporal(format!("register EmbedTextWorkflow: {e}")))?;
        }
        let worker_opts = builder.build();

        let worker = Worker::new(&runtime, client.clone(), worker_opts).map_err(|e| {
            TemporalPipelineError::Temporal(format!("failed to create worker for queue '{queue}': {e}"))
        })?;

        shutdown_handles.push((queue.clone(), worker.shutdown_handle()));
        workers.push((queue, is_workflow_queue, worker));
    }

    // Single signal handler gracefully drains every queue worker on Ctrl-C.
    let signal_task = tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        for (queue, shutdown) in shutdown_handles {
            tracing::info!(queue = %queue, "Received shutdown signal; draining Temporal worker");
            shutdown();
        }
    });

    // `Worker::run` is `!Send` (workflows execute on a local task set); `try_join_all`
    // polls all queue workers concurrently while activities still execute across Tokio threads.
    let res = try_join_all(
        workers
            .into_iter()
            .map(|(queue, is_workflow_queue, mut worker)| async move {
                tracing::info!(queue = %queue, workflow_host = is_workflow_queue, "Temporal worker polling");
                worker
                    .run()
                    .await
                    .map_err(|e| TemporalPipelineError::Temporal(format!("worker '{queue}' exited with error: {e}")))
            }),
    )
    .await;

    signal_task.abort();
    res.map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use xberg_child_test::{child_test_root, run_child_test};

    const CHILD: &str = "worker::tests::queue_selector_child";
    const EXPECTED: &str = "XBERG_TEST_EXPECTED_QUEUES";
    const OVERRIDE: &str = "XBERG_TEST_QUEUE_OVERRIDE";
    const QUEUES: &str = "XBERG_TEMPORAL_QUEUES";

    #[derive(Default)]
    struct Sources {
        queue_override: Option<&'static str>,
        environment: Option<&'static str>,
        dotenv: Option<&'static str>,
    }

    fn assert_selects(sources: Sources, expected: &str) {
        let dir = tempfile::tempdir().expect("create a working directory");
        let dotenv = sources.dotenv.map(|value| format!("{QUEUES}={value}\n"));
        std::fs::write(dir.path().join(".env"), dotenv.unwrap_or_default()).expect("write .env");
        run_child_test(CHILD, EXPECTED, expected, |command| {
            command.current_dir(dir.path()).env_remove(QUEUES).env_remove(OVERRIDE);
            if let Some(value) = sources.queue_override {
                command.env(OVERRIDE, value);
            }
            if let Some(value) = sources.environment {
                command.env(QUEUES, value);
            }
        });
    }

    #[test]
    #[ignore = "run with an isolated environment by its parent tests"]
    fn queue_selector_child() {
        let Some(expected) = child_test_root(EXPECTED) else {
            return;
        };
        let options = WorkerRunOptions::from_env(std::env::var(OVERRIDE).ok());
        assert_eq!(Some(options.queue_selector.as_str()), expected.to_str());
    }

    #[test]
    fn override_beats_environment_and_dotenv() {
        let sources = Sources {
            queue_override: Some("cpu"),
            environment: Some("ocr"),
            dotenv: Some("llm"),
        };
        assert_selects(sources, "cpu");
    }

    #[test]
    fn environment_beats_dotenv() {
        let sources = Sources {
            environment: Some("ocr"),
            dotenv: Some("llm"),
            ..Sources::default()
        };
        assert_selects(sources, "ocr");
    }

    #[test]
    fn dotenv_beats_the_default() {
        let sources = Sources {
            dotenv: Some("llm"),
            ..Sources::default()
        };
        assert_selects(sources, "llm");
    }

    #[test]
    fn all_queues_are_the_default() {
        assert_selects(Sources::default(), "all");
    }

    #[test]
    fn blank_override_falls_through_to_the_environment() {
        let sources = Sources {
            queue_override: Some("  "),
            environment: Some("ocr"),
            ..Sources::default()
        };
        assert_selects(sources, "ocr");
    }

    #[test]
    fn blank_environment_falls_through_to_dotenv() {
        let sources = Sources {
            environment: Some("  "),
            dotenv: Some("llm"),
            ..Sources::default()
        };
        assert_selects(sources, "llm");
    }

    #[test]
    fn blank_values_everywhere_select_all_queues() {
        let sources = Sources {
            queue_override: Some(""),
            environment: Some(""),
            dotenv: Some("  "),
        };
        assert_selects(sources, "all");
    }
}
