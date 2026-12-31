//! The part of the Temporal frontend that a client needs to start a workflow and await its result.

use std::io::Read;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, HeaderValue, header};
use axum::response::Response;
use bytes::{BufMut, Bytes, BytesMut};
use futures::stream;
use http_body_util::StreamBody;
use http_body_util::combinators::BoxBody;
use prost::Message;
use temporalio_common::protos::temporal::api::history::v1::{History, HistoryEvent};
use temporalio_common::protos::temporal::api::workflowservice::v1::{
    GetSystemInfoResponse, GetWorkflowExecutionHistoryRequest, GetWorkflowExecutionHistoryResponse,
    RequestCancelWorkflowExecutionRequest, RequestCancelWorkflowExecutionResponse, StartWorkflowExecutionRequest,
    StartWorkflowExecutionResponse,
};
use tokio::sync::watch;
use uuid::Uuid;

use crate::{NAMESPACE, Services, Worker, pipeline};

const FRAME_HEADER_BYTES: usize = 5;

enum RpcError {
    InvalidArgument(String),
    NotFound(String),
    Unimplemented(String),
}

impl RpcError {
    fn code(&self) -> u8 {
        match self {
            Self::InvalidArgument(_) => 3,
            Self::NotFound(_) => 5,
            Self::Unimplemented(_) => 12,
        }
    }

    fn message(&self) -> &str {
        match self {
            Self::InvalidArgument(message) | Self::NotFound(message) | Self::Unimplemented(message) => message,
        }
    }
}

pub async fn call(State(services): State<Arc<Services>>, Path(method): Path<String>, body: Bytes) -> Response {
    let reply = match method.as_str() {
        "GetSystemInfo" => Ok(GetSystemInfoResponse::default().encode_to_vec()),
        "StartWorkflowExecution" => decode(&body)
            .and_then(|request| start(services, request))
            .map(|reply| reply.encode_to_vec()),
        "RequestCancelWorkflowExecution" => decode(&body)
            .and_then(|request| request_cancel(&services, request))
            .map(|reply| reply.encode_to_vec()),
        "GetWorkflowExecutionHistory" => match decode(&body) {
            Ok(request) => closing_history(&services, request)
                .await
                .map(|reply| reply.encode_to_vec()),
            Err(error) => Err(error),
        },
        _ => Err(RpcError::Unimplemented(format!("the loopback has no {method}"))),
    };
    respond(reply)
}

fn start(
    services: Arc<Services>,
    request: StartWorkflowExecutionRequest,
) -> Result<StartWorkflowExecutionResponse, RpcError> {
    if request.namespace != NAMESPACE {
        return Err(RpcError::NotFound(format!(
            "Namespace {} is not found.",
            request.namespace
        )));
    }
    let run_id = Uuid::new_v4().to_string();
    let (sender, receiver) = watch::channel(None);
    services
        .executions
        .lock()
        .expect("execution table lock")
        .insert(request.workflow_id.clone(), receiver);
    let store = Arc::clone(&services.store);
    let worker = services.worker;
    let execution_run_id = run_id.clone();
    let execution_timeout = request
        .workflow_execution_timeout
        .and_then(|timeout| Duration::try_from(timeout).ok())
        .filter(|timeout| !timeout.is_zero());
    tokio::spawn(async move {
        let execution = async {
            match worker {
                Worker::Running => pipeline::run(store, request, execution_run_id).await,
                Worker::Absent => std::future::pending().await,
                Worker::FailingWith(error) => pipeline::failed(&error()),
            }
        };
        let (event_type, attributes) = match execution_timeout {
            Some(timeout) => tokio::time::timeout(timeout, execution)
                .await
                .unwrap_or_else(|_| pipeline::timed_out()),
            None => execution.await,
        };
        let event = HistoryEvent {
            event_id: 1,
            event_type: event_type as i32,
            attributes: Some(attributes),
            ..Default::default()
        };
        sender.send_replace(Some(event));
    });
    Ok(StartWorkflowExecutionResponse {
        run_id,
        started: true,
        ..Default::default()
    })
}

fn request_cancel(
    services: &Services,
    request: RequestCancelWorkflowExecutionRequest,
) -> Result<RequestCancelWorkflowExecutionResponse, RpcError> {
    let workflow_id = request.workflow_execution.unwrap_or_default().workflow_id;
    if services
        .executions
        .lock()
        .expect("execution table lock")
        .contains_key(&workflow_id)
    {
        Ok(RequestCancelWorkflowExecutionResponse::default())
    } else {
        Err(RpcError::NotFound(format!("no workflow {workflow_id}")))
    }
}

async fn closing_history(
    services: &Services,
    request: GetWorkflowExecutionHistoryRequest,
) -> Result<GetWorkflowExecutionHistoryResponse, RpcError> {
    let workflow_id = request.execution.unwrap_or_default().workflow_id;
    let mut closing_event = services
        .executions
        .lock()
        .expect("execution table lock")
        .get(&workflow_id)
        .cloned()
        .ok_or_else(|| RpcError::NotFound(format!("no workflow {workflow_id}")))?;
    let event = closing_event
        .wait_for(Option::is_some)
        .await
        .map_err(|_| RpcError::NotFound(format!("workflow {workflow_id} panicked")))?
        .clone();
    Ok(GetWorkflowExecutionHistoryResponse {
        history: Some(History {
            events: event.into_iter().collect(),
        }),
        ..Default::default()
    })
}

fn decode<T: Message + Default>(frame: &[u8]) -> Result<T, RpcError> {
    let invalid = |message: String| RpcError::InvalidArgument(message);
    let (header, message) = frame
        .split_at_checked(FRAME_HEADER_BYTES)
        .ok_or_else(|| invalid("truncated gRPC frame".to_owned()))?;
    let compressed = header[0] == 1;
    let mut inflated = Vec::new();
    let message = if compressed {
        flate2::read::GzDecoder::new(message)
            .read_to_end(&mut inflated)
            .map_err(|error| invalid(error.to_string()))?;
        inflated.as_slice()
    } else {
        message
    };
    T::decode(message).map_err(|error| invalid(error.to_string()))
}

fn respond(reply: Result<Vec<u8>, RpcError>) -> Response {
    let mut trailers = HeaderMap::new();
    let mut frame = BytesMut::new();
    match reply {
        Ok(message) => {
            frame.put_u8(0);
            frame.put_u32(u32::try_from(message.len()).expect("gRPC message length"));
            frame.put_slice(&message);
            trailers.insert("grpc-status", HeaderValue::from_static("0"));
        }
        Err(error) => {
            trailers.insert("grpc-status", HeaderValue::from(u16::from(error.code())));
            let message = HeaderValue::from_str(error.message())
                .unwrap_or_else(|_| HeaderValue::from_static("unprintable loopback error"));
            trailers.insert("grpc-message", message);
        }
    }
    let frames = [
        Ok::<_, std::convert::Infallible>(http_body::Frame::data(frame.freeze())),
        Ok(http_body::Frame::trailers(trailers)),
    ];
    Response::builder()
        .header(header::CONTENT_TYPE, "application/grpc")
        .body(Body::new(BoxBody::new(StreamBody::new(stream::iter(frames)))))
        .expect("build a gRPC response")
}
