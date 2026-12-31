//! Loopback Temporal frontend and S3 endpoint for tests that must run a real extraction.
//!
//! The process under test talks to both over its normal clients. Workflows run in the test process,
//! on the production activities, against an in-memory object store. ~keep

mod frontend;
mod object_store;
mod pipeline;

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::routing::{post, put};
use temporalio_common::protos::temporal::api::history::v1::HistoryEvent;
use tokio::runtime::Runtime;
use tokio::sync::watch;
use xberg_temporal::{
    BlobStore, ObjectStoreBlobStore, RuntimeConfig, StorageConfig, TaskQueueConfig, TemporalConfig,
    TemporalPipelineError,
};

const BUCKET: &str = "xberg-loopback";
const NAMESPACE: &str = "default";
const REGION: &str = "us-east-1";
const CREDENTIAL: &str = "loopback";
const WORKER_STACK_SIZE_BYTES: usize = 16 * 1024 * 1024;

type ClosingEvent = watch::Receiver<Option<HistoryEvent>>;

#[derive(Clone, Copy)]
enum Worker {
    Running,
    Absent,
    FailingWith(fn() -> TemporalPipelineError),
}

struct Services {
    store: Arc<dyn BlobStore>,
    executions: Mutex<HashMap<String, ClosingEvent>>,
    worker: Worker,
}

/// Temporal and S3 stand-ins on one loopback port, stopped on drop.
pub struct LoopbackServices {
    address: SocketAddr,
    runtime: Option<Runtime>,
}

impl LoopbackServices {
    pub fn start() -> Self {
        Self::launch(Worker::Running)
    }

    /// Accepts workflows that no worker ever picks up, so they stay open until they time out.
    pub fn start_without_worker() -> Self {
        Self::launch(Worker::Absent)
    }

    /// Fails every workflow with this activity error.
    pub fn start_with_failing_worker(error: fn() -> TemporalPipelineError) -> Self {
        Self::launch(Worker::FailingWith(error))
    }

    fn launch(worker: Worker) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind a loopback port");
        listener.set_nonblocking(true).expect("make the listener non-blocking");
        let address = listener.local_addr().expect("read the loopback address");
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_stack_size(WORKER_STACK_SIZE_BYTES)
            .enable_all()
            .build()
            .expect("build the loopback runtime");
        let services = Arc::new(Services {
            store: Arc::new(ObjectStoreBlobStore::in_memory(BUCKET)),
            executions: Mutex::default(),
            worker,
        });
        let router = Router::new()
            .route(
                "/temporal.api.workflowservice.v1.WorkflowService/{method}",
                post(frontend::call),
            )
            .route(
                "/{bucket}/{*key}",
                put(object_store::put)
                    .get(object_store::get)
                    .delete(object_store::delete),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(services);
        runtime.spawn(async move {
            let listener = tokio::net::TcpListener::from_std(listener).expect("register the loopback listener");
            axum::serve(listener, router).await.expect("serve loopback requests");
        });
        Self {
            address,
            runtime: Some(runtime),
        }
    }

    pub fn runtime_config(&self) -> RuntimeConfig {
        let endpoint = format!("http://{}", self.address);
        RuntimeConfig {
            temporal: TemporalConfig {
                address: endpoint.clone(),
                namespace: NAMESPACE.to_owned(),
                tls_enabled: false,
                api_key: None,
                queues: TaskQueueConfig::default(),
            },
            storage: StorageConfig {
                endpoint: Some(endpoint),
                bucket: BUCKET.to_owned(),
                region: REGION.to_owned(),
                access_key_id: Some(CREDENTIAL.to_owned()),
                secret_access_key: Some(CREDENTIAL.to_owned()),
                allow_http: true,
                prefix: None,
            },
        }
    }

    /// The same settings as [`Self::runtime_config`], for a child process.
    pub fn environment(&self) -> [(&'static str, String); 7] {
        let endpoint = format!("http://{}", self.address);
        [
            ("TEMPORAL_ADDRESS", endpoint.clone()),
            ("TEMPORAL_NAMESPACE", NAMESPACE.to_owned()),
            ("S3_ENDPOINT", endpoint),
            ("S3_BUCKET", BUCKET.to_owned()),
            ("S3_REGION", REGION.to_owned()),
            ("S3_ACCESS_KEY_ID", CREDENTIAL.to_owned()),
            ("S3_SECRET_ACCESS_KEY", CREDENTIAL.to_owned()),
        ]
    }
}

impl Drop for LoopbackServices {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
