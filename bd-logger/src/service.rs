// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#[cfg(test)]
#[path = "./service_test.rs"]
mod service_test;

use crate::service::ratelimit::RequestSized;
use bd_api::upload::{LogBatch, TrackedLogBatch};
use bd_api::{DataUpload, DeviceCommandUploadMetadata, RuntimeBackoffPolicy};
use bd_backoff::InfiniteBackoff;
use bd_client_stats_store::{Counter, Scope};
use bd_proto::protos::client::api::LogUploadRequest;
use bd_runtime::runtime::{ConfigLoader, IntWatch};
use bd_shutdown::ComponentShutdown;
use bd_stats_common::{Counter as _, labels};
use bd_time::TimeDurationExt;
use futures_util::future::BoxFuture;
use std::sync::Arc;
use std::task::Poll;
use tokio::sync::mpsc::Sender;
use tower::ServiceBuilder;
use tower::util::BoxCloneService;

#[path = "./ratelimit.rs"]
mod ratelimit;

pub type Upload = BoxCloneService<UploadRequest, UploadResult, !>;

// Creates a new UploadService with retries enabled.
pub fn new(
  data_upload_tx: Sender<DataUpload>,
  // TODO(snowp): Consider whether we need this at all or if it should be folded in with the
  // shutdown checks done in consumer.rs when trying to issue an upload.
  shutdown: ComponentShutdown,
  runtime_loader: &ConfigLoader,
  stats: &Scope,
) -> Upload {
  let scope = stats.scope("uploader");
  let retry_limit_exceeded = scope.counter("retry_limit_exceeded");
  let retry_limit_exceeded_dropped_logs = scope.counter("retry_limit_exceeded_dropped_logs");

  let ratelimit = ratelimit::RateLimitLayer::new(ratelimit::Rate::new(runtime_loader));
  // TODO(snowp): Consider adding concurrency limits. With the way we do uploads, this only matters
  // if we have multiple buffers being uploaded at the same time.

  ServiceBuilder::new()
    .boxed_clone()
    .layer(ratelimit)
    .retry(RetryPolicy {
      attempts: 0,
      max_retries: runtime_loader.register_int_watch(),
      retry_limit_exceeded,
      retry_limit_exceeded_dropped_logs,
      backoff: None,
      backoff_provider: BackoffProvider::new(runtime_loader),
    })
    .service(Uploader {
      data_upload_tx,
      shutdown,
      scope,
    })
}

// An upload request is a UUID and a set of logs.
#[derive(Clone)]
pub struct UploadRequest {
  uuid: String,
  log_upload: Arc<LogBatch>,
  ackless: bool,
  request_trigger_uuid: Option<String>,
  device_command_upload: Option<DeviceCommandUploadMetadata>,
  dump_ids: Vec<String>,
}

impl UploadRequest {
  pub(crate) fn new(log_upload: LogBatch, ackless: bool) -> Self {
    Self::new_with_uuid(TrackedLogBatch::upload_uuid(), log_upload, ackless)
  }

  pub(crate) fn new_with_uuid(uuid: String, log_upload: LogBatch, ackless: bool) -> Self {
    Self {
      uuid,
      log_upload: Arc::new(log_upload),
      ackless,
      request_trigger_uuid: None,
      device_command_upload: None,
      dump_ids: Vec::new(),
    }
  }

  #[must_use]
  pub(crate) fn with_request_trigger_uuid(mut self, request_trigger_uuid: Option<String>) -> Self {
    // Only intent-negotiated trigger uploads carry the outward-facing trigger UUID. All other
    // uploads keep this unset so the API contract stays explicit.
    self.request_trigger_uuid = request_trigger_uuid;
    self
  }

  #[must_use]
  pub(crate) fn with_dump_ids(mut self, dump_ids: Vec<String>) -> Self {
    self.dump_ids = dump_ids;
    self
  }

  #[must_use]
  pub(crate) fn with_device_command_upload(
    mut self,
    device_command_upload: Option<DeviceCommandUploadMetadata>,
  ) -> Self {
    self.device_command_upload = device_command_upload;
    self
  }
}

// For ratelimiting purposes we count the number of log bytes uploaded (not including extra request
// overhead).
impl RequestSized for UploadRequest {
  fn per_request_size(&self) -> u32 {
    // Field sets are charged like logs: interning moves persistent fields from the logs into them.
    let field_set_bytes: u64 = self
      .log_upload
      .field_sets
      .iter()
      .map(protobuf::Message::compute_size)
      .sum();
    let log_bytes =
      u64::try_from(self.log_upload.logs.iter().map(Vec::len).sum::<usize>()).unwrap_or(u64::MAX);
    log_bytes
      .saturating_add(field_set_bytes)
      .try_into()
      .unwrap_or(u32::MAX)
  }
}

// The result of an upload attempt.
#[derive(Debug)]
pub enum UploadResult {
  // The upload was completed sucessfully.
  Success,

  // The upload failed.
  Failure,

  // The upload was canceled.
  Canceled,
}

// A service which sends a log upload request over a channel, then awaits the response to said
// upload. This is abstracted into a tower::Service in order to layer retries and rate limiting.
#[derive(Clone)]
struct Uploader {
  // The channel used for log uploads.
  data_upload_tx: Sender<DataUpload>,

  // Used to cancel the upload attempt.
  shutdown: ComponentShutdown,

  scope: Scope,
}

impl tower::Service<UploadRequest> for Uploader {
  type Response = UploadResult;
  type Error = !;
  type Future = BoxFuture<'static, std::result::Result<Self::Response, Self::Error>>;

  fn poll_ready(
    &mut self,
    _cx: &mut std::task::Context<'_>,
  ) -> std::task::Poll<std::result::Result<(), Self::Error>> {
    Poll::Ready(Ok(()))
  }

  fn call(&mut self, request: UploadRequest) -> Self::Future {
    let buffer_id = request.log_upload.buffer_id.clone();

    let log_upload_request = LogUploadRequest {
      upload_uuid: request.uuid.clone(),
      proto_logs: request.log_upload.logs.clone(),
      buffer_uuid: request.log_upload.buffer_id.clone(),
      field_sets: request.log_upload.field_sets.clone(),
      trigger_uuids: request.request_trigger_uuid.iter().cloned().collect(),
      ackless: request.ackless,
      dump_ids: request.dump_ids,
      command_id: request
        .device_command_upload
        .map(|metadata| metadata.command_id),
      ..Default::default()
    };
    let (upload, response_rx) = if request.ackless {
      (DataUpload::AcklessLogsUpload(log_upload_request), None)
    } else {
      let (tracked, rx) = TrackedLogBatch::new(request.uuid, log_upload_request);
      (DataUpload::LogsUpload(tracked), Some(rx))
    };

    let log_upload_attempt = self
      .scope
      .counter_with_labels("log_upload_attempt", labels!("buffer_id" => &buffer_id));
    let log_upload_failure = self
      .scope
      .counter_with_labels("log_upload_failure", labels!("buffer_id" => &buffer_id));

    let mut shutdown = self.shutdown.clone();
    let data_upload_tx = self.data_upload_tx.clone();
    Box::pin(async move {
      log_upload_attempt.inc();

      // If the send fails or we're canceled treat this as the shutdown case and mark the upload as
      // canceled. Errors are not retried.
      tokio::select! {
        () = shutdown.cancelled() => return Ok(UploadResult::Canceled),
        r = data_upload_tx.send(upload) => {
            if r.is_err() {
              return Ok(UploadResult::Canceled);
            }
          }
      }

      // If this was an ackless upload we're done here.
      let Some(response_rx) = response_rx else {
        return Ok(UploadResult::Success);
      };

      // If the response sender is dropped it means that the api received
      // the event but the stream closed before we got a response, so treat
      // this as a failure to upload.
      let result = tokio::select! {
        () = shutdown.cancelled() => Ok(UploadResult::Canceled),
        response = response_rx => Ok(response
          .map_or(UploadResult::Failure, |result|
            if result.success {
              UploadResult::Success
            } else {
              UploadResult::Failure
            }))
      };

      if matches!(result, Ok(UploadResult::Failure)) {
        log_upload_failure.inc();
      }

      result
    })
  }
}

//
// RetryPolicy
//

// The retry policy used to retry log uploads. For now we use a static number of attempts, but we
// may expand this to be more sophisticated.
#[derive(Clone, Debug)]
struct RetryPolicy {
  attempts: u32,
  max_retries: IntWatch<bd_runtime::runtime::log_upload::RetryCountFlag>,
  backoff: Option<bd_backoff::ExponentialBackoff>,
  backoff_provider: BackoffProvider,

  // Tracks how often we give up on a request due to the retry limit being exceeded.
  retry_limit_exceeded: Counter,
  // Tracks how many logs we lose due to giving up on a request due to the retry limit being
  // exceeded.
  retry_limit_exceeded_dropped_logs: Counter,
}

impl RetryPolicy {
  fn should_retry(&self) -> bool {
    self.attempts < *self.max_retries.read()
  }

  fn remaining(&self) -> u32 {
    *self.max_retries.read() - self.attempts
  }
}

impl tower::retry::Policy<UploadRequest, UploadResult, !> for RetryPolicy {
  type Future = futures_util::future::BoxFuture<'static, ()>;

  fn retry(
    &mut self,
    req: &mut UploadRequest,
    result: &mut std::result::Result<UploadResult, !>,
  ) -> Option<Self::Future> {
    log::debug!(
      "considering request with {} logs, {} attempts left",
      req.log_upload.logs.len(),
      self.remaining()
    );

    if !self.should_retry() {
      self.retry_limit_exceeded.inc();
      self
        .retry_limit_exceeded_dropped_logs
        .inc_by(req.log_upload.logs.len() as u64);
      return None;
    }

    let backoff = self
      .backoff
      .get_or_insert_with(|| self.backoff_provider.backoff());
    let backoff_delay = backoff.next_backoff();
    self.attempts += 1;

    match result {
      Ok(UploadResult::Failure) => Some(Box::pin(async move {
        log::trace!(
          "waiting for {}ms for next attempt",
          backoff_delay.whole_milliseconds()
        );
        backoff_delay.sleep().await;
      })),
      _ => None,
    }
  }

  fn clone_request(&mut self, req: &UploadRequest) -> Option<UploadRequest> {
    Some(req.clone())
  }
}

//
// BackoffProvider
//

#[derive(Clone, Debug)]
struct BackoffProvider {
  backoff_policy: RuntimeBackoffPolicy<
    bd_runtime::runtime::retry_backoff::InitialBackoffInterval,
    bd_runtime::runtime::retry_backoff::MaxBackoffInterval,
    bd_runtime::runtime::retry_backoff::BackoffGrowthFactorBasisPoints,
  >,
}

impl BackoffProvider {
  fn new(runtime: &ConfigLoader) -> Self {
    Self {
      backoff_policy: RuntimeBackoffPolicy::new(runtime),
    }
  }

  fn backoff(&self) -> bd_backoff::ExponentialBackoff {
    self.backoff_policy.backoff()
  }
}
