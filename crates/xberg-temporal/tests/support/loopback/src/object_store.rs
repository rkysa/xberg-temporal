//! The part of the S3 API that `ObjectStoreBlobStore` uses for single objects.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use xberg_temporal::TemporalPipelineError;

use crate::{BUCKET, Services};

const ENTITY_TAG: (header::HeaderName, &str) = (header::ETAG, "\"loopback\"");
const LAST_MODIFIED: (header::HeaderName, &str) = (header::LAST_MODIFIED, "Thu, 01 Jan 1970 00:00:00 GMT");

fn internal_error(error: TemporalPipelineError) -> Response {
    (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response()
}

pub async fn put(
    State(services): State<Arc<Services>>,
    Path((bucket, key)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    if bucket != BUCKET {
        return StatusCode::NOT_FOUND.into_response();
    }
    match services.store.put_bytes(&key, body).await {
        Ok(_) => [ENTITY_TAG].into_response(),
        Err(error) => internal_error(error),
    }
}

pub async fn get(State(services): State<Arc<Services>>, Path((bucket, key)): Path<(String, String)>) -> Response {
    if bucket != BUCKET {
        return StatusCode::NOT_FOUND.into_response();
    }
    match services.store.get_bytes_optional(&key).await {
        Ok(Some(bytes)) => ([ENTITY_TAG, LAST_MODIFIED], bytes).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => internal_error(error),
    }
}

pub async fn delete(State(services): State<Arc<Services>>, Path((_, key)): Path<(String, String)>) -> Response {
    match services.store.delete(&key).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => internal_error(error),
    }
}
