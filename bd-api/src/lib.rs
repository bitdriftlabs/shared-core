// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#![deny(
  clippy::expect_used,
  clippy::panic,
  clippy::todo,
  clippy::unimplemented,
  clippy::unreachable,
  clippy::unwrap_used
)]

use bd_backoff::SystemClock;
use bd_backoff::exponential::{ExponentialBackoffBuilder, ExponentialBackoffInfinite};
use bd_proto::protos::client::api::{
  BufferDumpSummary,
  DebugDataRequest,
  LogUploadIntentRequest,
  LogUploadRequest,
  SankeyIntentRequest,
  SankeyPathUploadRequest,
  StatsUploadRequest,
};
use bd_proto::protos::workflow::workflow::workflow::action::action_flush_buffers;
use bd_runtime::runtime::{ExponentialBackoffValues, ExponentialBackoffWatch, FeatureFlag};
pub use network_quality::{
  AggregatedNetworkQualityProvider,
  SimpleNetworkQualityProvider,
  TimedNetworkQualityProvider,
};
use std::collections::HashMap;
use time::Duration;
use upload::{TrackedIntent, TrackedUpload};

pub mod api;
mod network_quality;
mod reconnect;
pub mod upload;

pub use bd_metadata::{Metadata, Platform};

#[cfg(test)]
#[ctor::ctor(unsafe)]
fn global_init() {
  bd_test_helpers_core::test_global_init();
}

/// Wrapper around an generic uploadable payload which can be converted into `RequestType`.
#[derive(Debug)]
pub enum DataUpload {
  /// A logs upload intent request sent to the server to ask whether a specific upload should be
  /// performed.
  LogsUploadIntent(TrackedIntent<LogUploadIntentRequest>),

  /// A logs upload request with an associated tracking id that is used to ensure delivery.
  LogsUpload(TrackedUpload<LogUploadRequest>),

  /// An ackless logs upload request.
  AcklessLogsUpload(LogUploadRequest),

  /// A stats upload request with an associated tracking id that is used to ensure delivery.
  StatsUpload(TrackedUpload<StatsUploadRequest>),

  /// An intent to upload a Sankey path due collected by a workflow.
  SankeyPathUploadIntent(TrackedIntent<SankeyIntentRequest>),

  /// A Sankey path upload request.
  SankeyPathUpload(TrackedUpload<SankeyPathUploadRequest>),

  /// A whole-file or chunk-mode artifact request with its full protobuf acknowledgement.
  ArtifactUpload(upload::TrackedArtifactUpload),

  /// A request to upload debug data.
  DebugData(DebugDataRequest),

  /// A command status update that must remain pending until the server acknowledges its sequence.
  DeviceCommandUpdate(upload::TrackedDeviceCommandUpdate),
}

//
// TriggerUploadSource
//

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerUploadSource {
  WorkflowAction(String),
  RecordGroup(upload::GroupUploadGrant),
  ExplicitSessionCapture(String),
  RemoteCommand(String),
}

impl TriggerUploadSource {
  #[must_use]
  pub fn logical_id(&self) -> &str {
    // This string identifies the logical trigger configuration that scheduled the upload. Callers
    // that need a unique per-trigger instance ID must provide that separately.
    match self {
      Self::WorkflowAction(id) | Self::ExplicitSessionCapture(id) | Self::RemoteCommand(id) => id,
      Self::RecordGroup(grant) => &grant.dump_id,
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TriggerUploadStreaming {
  pub destination_buffer_ids: Vec<String>,
  pub max_logs_count: Option<u64>,
}

impl From<action_flush_buffers::Streaming> for TriggerUploadStreaming {
  fn from(streaming: action_flush_buffers::Streaming) -> Self {
    Self::from(&streaming)
  }
}

impl From<&action_flush_buffers::Streaming> for TriggerUploadStreaming {
  fn from(streaming: &action_flush_buffers::Streaming) -> Self {
    let max_logs_count = streaming.termination_criteria.iter().find_map(|criterion| {
      criterion.type_.as_ref().map(
        |action_flush_buffers::streaming::termination_criterion::Type::LogsCount(logs_count)| {
          logs_count.max_logs_count
        },
      )
    });

    Self {
      destination_buffer_ids: streaming.destination_streaming_buffer_ids.clone(),
      max_logs_count,
    }
  }
}

impl From<TriggerUploadStreaming> for action_flush_buffers::Streaming {
  fn from(streaming: TriggerUploadStreaming) -> Self {
    Self::from(&streaming)
  }
}

impl From<&TriggerUploadStreaming> for action_flush_buffers::Streaming {
  fn from(streaming: &TriggerUploadStreaming) -> Self {
    let termination_criteria = streaming
      .max_logs_count
      .map_or_else(Vec::new, |max_logs_count| {
        vec![action_flush_buffers::streaming::TerminationCriterion {
          type_: Some(
            action_flush_buffers::streaming::termination_criterion::Type::LogsCount(
              action_flush_buffers::streaming::termination_criterion::LogsCount {
                max_logs_count,
                ..Default::default()
              },
            ),
          ),
          ..Default::default()
        }]
      });

    Self {
      destination_streaming_buffer_ids: streaming.destination_buffer_ids.clone(),
      termination_criteria,
      ..Default::default()
    }
  }
}

//
// TriggerUploadCompletion
//

/// The final result of a trigger upload requested by a remote device command.
#[derive(Debug)]
pub enum TriggerUploadCompletion {
  Completed {
    uploaded_log_count: u64,
    output_truncated: bool,
  },
  Failed,
}

//
// DeviceCommandUploadMetadata
//

/// Immutable progress metadata attached to every uploaded buffer-dump batch for a device command.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeviceCommandUploadMetadata {
  pub command_id: String,
  pub total_result_bytes: u64,
}

//
// DeviceCommandUploadAdmission
//

/// Frozen device-command upload total that must be acknowledged before batch workers start.
#[derive(Debug)]
pub struct DeviceCommandUploadAdmission {
  pub total_result_bytes: u64,
  pub buffer_summaries: Vec<(u64, BufferDumpSummary)>,
  pub start_upload_tx: tokio::sync::oneshot::Sender<()>,
}

//
// TriggerUpload
//

/// A trigger upload.
#[derive(Debug)]
pub struct TriggerUpload {
  // The list of identifiers of the buffers whose content should be uploaded.
  pub buffer_ids: Vec<String>,

  // Optional streaming configuration that should be activated alongside the flush.
  pub streaming: Option<TriggerUploadStreaming>,

  // Stable identifier for the logical trigger that scheduled the upload.
  pub source: TriggerUploadSource,

  // Stable identifier to copy onto the outward log upload request when the trigger came through
  // intent negotiation.
  pub request_trigger_uuid: Option<String>,

  // Session identifier active when the logical trigger was scheduled.
  pub session_id: String,

  // BDTail stream that should receive the records from a device command buffer dump.
  pub command_stream_id: Option<String>,

  // Immutable remote-command progress metadata restored from the durable trigger registry.
  pub device_command_upload: Option<DeviceCommandUploadMetadata>,

  completion_tx: Option<tokio::sync::oneshot::Sender<TriggerUploadCompletion>>,
  device_command_admission_tx: Option<tokio::sync::oneshot::Sender<DeviceCommandUploadAdmission>>,
}

impl TriggerUpload {
  #[must_use]
  pub fn new(
    buffer_ids: Vec<String>,
    streaming: Option<TriggerUploadStreaming>,
    source: TriggerUploadSource,
    session_id: String,
  ) -> Self {
    Self {
      buffer_ids,
      streaming,
      source,
      request_trigger_uuid: None,
      session_id,
      command_stream_id: None,
      device_command_upload: None,
      completion_tx: None,
      device_command_admission_tx: None,
    }
  }

  #[must_use]
  pub fn new_with_request_trigger_uuid(
    buffer_ids: Vec<String>,
    streaming: Option<TriggerUploadStreaming>,
    source: TriggerUploadSource,
    request_trigger_uuid: String,
    session_id: String,
  ) -> Self {
    Self {
      buffer_ids,
      streaming,
      source,
      request_trigger_uuid: Some(request_trigger_uuid),
      session_id,
      command_stream_id: None,
      device_command_upload: None,
      completion_tx: None,
      device_command_admission_tx: None,
    }
  }

  #[must_use]
  pub fn new_with_completion(
    buffer_ids: Vec<String>,
    source: TriggerUploadSource,
    session_id: String,
  ) -> (
    Self,
    tokio::sync::oneshot::Receiver<TriggerUploadCompletion>,
  ) {
    let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();
    (
      Self {
        buffer_ids,
        streaming: None,
        source,
        request_trigger_uuid: None,
        session_id,
        command_stream_id: None,
        device_command_upload: None,
        completion_tx: Some(completion_tx),
        device_command_admission_tx: None,
      },
      completion_rx,
    )
  }

  #[must_use]
  pub fn new_device_command_with_completion(
    buffer_ids: Vec<String>,
    command_id: String,
    session_id: String,
  ) -> (
    Self,
    tokio::sync::oneshot::Receiver<DeviceCommandUploadAdmission>,
    tokio::sync::oneshot::Receiver<TriggerUploadCompletion>,
  ) {
    let (completion_tx, completion_rx) = tokio::sync::oneshot::channel();
    let (device_command_admission_tx, device_command_admission_rx) =
      tokio::sync::oneshot::channel();
    (
      Self {
        buffer_ids,
        streaming: None,
        source: TriggerUploadSource::RemoteCommand(command_id.clone()),
        request_trigger_uuid: None,
        session_id,
        command_stream_id: Some(command_id),
        device_command_upload: None,
        completion_tx: Some(completion_tx),
        device_command_admission_tx: Some(device_command_admission_tx),
      },
      device_command_admission_rx,
      completion_rx,
    )
  }

  #[must_use]
  pub fn new_recovered_device_command(
    buffer_ids: Vec<String>,
    metadata: DeviceCommandUploadMetadata,
    session_id: String,
  ) -> Self {
    Self {
      buffer_ids,
      streaming: None,
      source: TriggerUploadSource::RemoteCommand(metadata.command_id.clone()),
      request_trigger_uuid: None,
      session_id,
      command_stream_id: Some(metadata.command_id.clone()),
      device_command_upload: Some(metadata),
      completion_tx: None,
      device_command_admission_tx: None,
    }
  }

  pub fn take_completion_tx(
    &mut self,
  ) -> Option<tokio::sync::oneshot::Sender<TriggerUploadCompletion>> {
    self.completion_tx.take()
  }

  pub fn take_device_command_admission_tx(
    &mut self,
  ) -> Option<tokio::sync::oneshot::Sender<DeviceCommandUploadAdmission>> {
    self.device_command_admission_tx.take()
  }
}

//
// StreamEvent
//

// Describes an event received via the platform networking APIs.
// Either we're seeing data come in on an existing stream, or a stream is being closed.
#[derive(Debug)]
pub enum StreamEvent {
  /// We received raw data from the platform network.
  Data(Vec<u8>),

  /// The stream closed due to the provided reason.
  StreamClosed(String),
}

pub type StreamEventSender = tokio::sync::mpsc::Sender<StreamEvent>;

//
// PlatformNetworkManager
//

// This trait describes an implementation of the platform networking,
// allowing the api task to initiate and send data over an API stream that connects to the Loop
// backend.
#[async_trait::async_trait]
pub trait PlatformNetworkManager<RuntimeLoader>: Send + Sync {
  /// Starts a new stream with the channel sender to use to forward upstream events to the api
  /// task. Returns a handle that can be used to transmit data over the stream.
  /// This may fail if due to FFI issues.
  async fn start_stream(
    &self,
    event_tx: StreamEventSender,
    runtime: &RuntimeLoader,
    headers: &HashMap<&str, &str>,
  ) -> anyhow::Result<Box<dyn PlatformNetworkStream>>;
}

//
// PlatformNetworkStream
//

/// A trait describing a stream handle, which is used to transmit data over an active API stream.
#[async_trait::async_trait]
pub trait PlatformNetworkStream: Send {
  /// Sends data over the stream.
  /// This may fail due to FFI issues, e.g. an unhandled exception.
  async fn send_data(&mut self, data: &[u8]) -> anyhow::Result<()>;
}

/// Constructs a new `ExponentialBackoff` based on the current runtime values.
#[must_use]
pub fn exponential_backoff_from_values(
  runtime_values: ExponentialBackoffValues,
) -> ExponentialBackoffInfinite<SystemClock> {
  let initial_backoff_interval =
    Duration::try_from(runtime_values.initial_interval.unsigned_abs()).unwrap_or(Duration::MAX);
  let max_backoff_interval =
    Duration::try_from(runtime_values.max_interval.unsigned_abs()).unwrap_or(Duration::MAX);
  let growth_factor = (f64::from(runtime_values.growth_factor_basis_points) / 1_000.0).max(1.0);

  ExponentialBackoffBuilder::<SystemClock, bd_backoff::Finite>::new_infinite()
    .with_initial_interval(initial_backoff_interval)
    .with_max_interval(max_backoff_interval)
    .with_multiplier(growth_factor)
    .build()
}

/// Wraps runtime-backed exponential backoff policy flags and builds typed backoff instances.
#[derive(Clone, Debug)]
pub struct RuntimeBackoffPolicy<Initial, Max, GrowthFactorBasisPoints>
where
  Initial: FeatureFlag<Duration>,
  Max: FeatureFlag<Duration>,
  GrowthFactorBasisPoints: FeatureFlag<u32>,
{
  watch: ExponentialBackoffWatch<Initial, Max, GrowthFactorBasisPoints>,
}

impl<Initial, Max, GrowthFactorBasisPoints>
  RuntimeBackoffPolicy<Initial, Max, GrowthFactorBasisPoints>
where
  Initial: FeatureFlag<Duration>,
  Max: FeatureFlag<Duration>,
  GrowthFactorBasisPoints: FeatureFlag<u32>,
{
  #[must_use]
  pub fn new(loader: &bd_runtime::runtime::ConfigLoader) -> Self {
    Self {
      watch: loader.register_exponential_backoff_watch(),
    }
  }

  #[must_use]
  pub fn has_changed(&self) -> bool {
    self.watch.has_changed()
  }

  #[must_use]
  pub fn backoff(&self) -> ExponentialBackoffInfinite<SystemClock> {
    exponential_backoff_from_values(self.watch.read())
  }

  #[must_use]
  pub fn backoff_mark_update(&mut self) -> ExponentialBackoffInfinite<SystemClock> {
    exponential_backoff_from_values(self.watch.read_mark_update())
  }
}

/// Constructs a new `ExponentialBackoff` based on the current runtime values.
pub fn backoff_policy<Initial, Max, GrowthFactorBasisPoints>(
  backoff_config: &mut ExponentialBackoffWatch<Initial, Max, GrowthFactorBasisPoints>,
) -> ExponentialBackoffInfinite<SystemClock>
where
  Initial: FeatureFlag<Duration>,
  Max: FeatureFlag<Duration>,
  GrowthFactorBasisPoints: FeatureFlag<u32>,
{
  exponential_backoff_from_values(backoff_config.read_mark_update())
}
