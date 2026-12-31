//! Routes this test process's extractions through loopback Temporal and S3 services.

use std::sync::{Arc, OnceLock};

use xberg::core::runtime::block_on_shared_runtime;
use xberg::engine::seams::set_global_pipeline_executor;
use xberg_temporal::XbergTemporalClient;
use xberg_temporal_loopback::LoopbackServices;

pub(crate) fn install_loopback_executor() {
    static SERVICES: OnceLock<LoopbackServices> = OnceLock::new();
    SERVICES.get_or_init(|| {
        let services = LoopbackServices::start();
        let settings = services.runtime_config();
        let client = block_on_shared_runtime(XbergTemporalClient::connect(&settings), None)
            .expect("start the shared runtime")
            .expect("connect to the loopback services");
        set_global_pipeline_executor(Arc::new(client));
        services
    });
}
