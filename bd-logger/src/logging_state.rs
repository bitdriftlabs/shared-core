// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use crate::buffer_selector::BufferSelector;
use crate::client_config::TailConfigurations;
use crate::consumer::RemoteFlushStreamingRequest;
use crate::log_replay::{LogReplay, LogReplayResult, ProcessingPipeline};
use crate::logger::{StartupReplayEligibility, TestHooks, with_thread_local_logger_guard};
use crate::metadata::MetadataCollector;
use anyhow::anyhow;
use bd_api::{DataUpload, TriggerUpload};
use bd_buffer::BuffersWithAck;
use bd_client_stats::{FlushTrigger, Stats};
use bd_client_stats_store::{Counter, Histogram, Scope};
use bd_crash_handler::global_state;
use bd_error_reporter::reporter::handle_unexpected;
use bd_event_buffer::ProviderSnapshot;
use bd_log_filter::{FilterChain, ScrubRules};
use bd_log_primitives::tiny_set::TinySet;
use bd_proto::protos::logging::payload::LogType;
use bd_runtime::runtime::ConfigLoader;
use bd_stats_common::{Counter as _, labels};
use bd_versioned_kv::Scope as StateScope;
use bd_workflows::config::WorkflowsConfiguration;
use bd_workflows::engine::{ProcessLocalPendingFlushState, WorkflowsEngine};
use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::Debug;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use time::OffsetDateTime;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::mpsc::{Receiver, Sender};

//
// LoggingState
//

/// The logging state used by the `AsyncLogBuffer` to encapsulate objects
/// that are needed to process incoming logs.
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum LoggingState {
  /// The initial state that each `AsyncLogBuffer` starts in. `EventBuffer` retains ingress while
  /// this state constructs the processing pipeline; its startup gate prevents delivery until the
  /// buffer becomes initialized.
  ///
  /// The buffer stays in `Uninitialized` state until it gets a configuration update.
  /// Configuration updates come from either a local cache (disk) or a Bitdrift control plane.
  /// While loading from a local cache is extremely fast (measured in milliseconds),
  /// the cached version of the configuration is not always available and in these
  /// cases the `AsyncLogBuffer` waits for the configuration to be fetched
  /// from the Bitdrift control plane (can potentially take seconds or even minutes).
  Uninitialized(UninitializedLoggingContext),
  /// The state that `AsyncLogBuffer` moves to as soon as it receives any configuration
  /// update.
  /// While in this state the `AsyncLogBuffer` takes incoming logs, populates them with
  /// extra information its metadata provider and sends them for their final processing.
  Initialized(InitializedLoggingContext),
}

impl LoggingState {
  pub(crate) const fn flush_buffers_trigger(&self) -> &Sender<BuffersWithAck> {
    match self {
      Self::Uninitialized(context) => &context.flush_buffers_tx,
      Self::Initialized(context) => &context.processing_pipeline.flush_buffers_tx,
    }
  }

  pub(crate) const fn flush_stats_trigger(&self) -> &FlushTrigger {
    match self {
      Self::Uninitialized(context) => &context.flush_stats_trigger,
      Self::Initialized(context) => &context.processing_pipeline.flush_stats_trigger,
    }
  }

  pub(crate) const fn workflows_engine(
    &mut self,
  ) -> Option<&mut WorkflowsEngine<Counter, Histogram>> {
    match self {
      Self::Uninitialized(_) => None,
      Self::Initialized(context) => Some(&mut context.processing_pipeline.workflows_engine),
    }
  }
}

//
// UninitializedLoggingContext
//

pub struct UninitializedLoggingContext {
  pub(crate) event_buffer_log_limit_bytes: usize,

  data_upload_tx: Sender<DataUpload>,
  trigger_upload_tx: Sender<TriggerUpload>,
  remote_flush_streaming_rx: Receiver<RemoteFlushStreamingRequest>,
  flush_buffers_tx: Sender<BuffersWithAck>,
  flush_stats_trigger: FlushTrigger,

  sdk_directory: PathBuf,
  pub(crate) stats: UninitializedLoggingContextStats,
  runtime: Arc<ConfigLoader>,
  is_tracing_active: Arc<AtomicBool>,
  process_local_pending_flush_state: Arc<ProcessLocalPendingFlushState>,
  test_hooks: Option<Arc<dyn TestHooks>>,
}

// Skip `stats` and `runtime` fields that does not implement `std::fmt::Debug`.
impl Debug for UninitializedLoggingContext {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.debug_struct("UninitializedLoggingContext")
      .field(
        "event_buffer_log_limit_bytes",
        &self.event_buffer_log_limit_bytes,
      )
      .field("trigger_upload_tx", &self.trigger_upload_tx)
      .field("flush_buffers_tx", &self.flush_buffers_tx)
      .field("flush_stats_trigger", &self.flush_stats_trigger)
      .field("sdk_directory", &self.sdk_directory)
      .finish_non_exhaustive()
  }
}

impl UninitializedLoggingContext {
  pub(crate) fn new(
    sdk_directory: &Path,
    runtime: &Arc<ConfigLoader>,
    scope: Scope,
    stats: Arc<Stats>,
    trigger_upload_tx: Sender<TriggerUpload>,
    remote_flush_streaming_rx: Receiver<RemoteFlushStreamingRequest>,
    data_upload_tx: Sender<DataUpload>,
    flush_buffers_tx: Sender<BuffersWithAck>,
    flush_stats_trigger: FlushTrigger,
    event_buffer_log_limit_bytes: usize,
    is_tracing_active: Arc<AtomicBool>,
    process_local_pending_flush_state: Arc<ProcessLocalPendingFlushState>,
    test_hooks: Option<Arc<dyn TestHooks>>,
  ) -> Self {
    Self {
      event_buffer_log_limit_bytes,
      data_upload_tx,
      trigger_upload_tx,
      remote_flush_streaming_rx,
      flush_buffers_tx,
      flush_stats_trigger,
      sdk_directory: sdk_directory.to_owned(),
      stats: UninitializedLoggingContextStats::new(scope, stats),
      runtime: runtime.clone(),
      is_tracing_active,
      process_local_pending_flush_state,
      test_hooks,
    }
  }

  pub(crate) fn sdk_directory(&self) -> &Path {
    &self.sdk_directory
  }

  pub(crate) async fn updated(self, config: ConfigUpdate) -> InitializedLoggingContext {
    let processing_pipeline = ProcessingPipeline::new(
      self.data_upload_tx,
      self.flush_buffers_tx,
      self.flush_stats_trigger,
      self.trigger_upload_tx,
      self.remote_flush_streaming_rx,
      config,
      &self.sdk_directory,
      &self.runtime,
      InitializedLoggingContextStats::new(&self.stats),
      self.is_tracing_active,
      self.process_local_pending_flush_state,
      self.test_hooks,
    )
    .await;

    InitializedLoggingContext::new(processing_pipeline)
  }

  pub(crate) fn startup_replay_eligibility_initialized(
    &self,
    eligibility: StartupReplayEligibility,
  ) {
    if let Some(test_hooks) = &self.test_hooks {
      test_hooks.startup_replay_eligibility_initialized(eligibility);
    }
  }

  pub(crate) fn test_hooks(&self) -> Option<Arc<dyn TestHooks>> {
    self.test_hooks.clone()
  }
}

//
// InitializedLoggingContext
//
pub struct InitializedLoggingContext {
  pub(crate) processing_pipeline: ProcessingPipeline,
}

// Skip `buffer_producers`, `trigger_matcher`, `runtime`, and `stats` fields that don't implement
// `std::fmt::Debug`.
impl Debug for InitializedLoggingContext {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.debug_struct("InitializedLoggingContext")
      .finish_non_exhaustive()
  }
}

impl InitializedLoggingContext {
  const fn new(processing_pipeline: ProcessingPipeline) -> Self {
    Self {
      processing_pipeline,
    }
  }

  pub(crate) fn update(&mut self, config: ConfigUpdate) {
    self.processing_pipeline.update(config);
  }

  /// Handles state insertion and replays the state change through workflows with global metadata.
  /// This method collects global metadata fields (like device info, app version, etc.) and passes
  /// them to the workflow engine, enabling state changes to match against and extract from global
  /// fields just like logs do.
  pub(crate) async fn handle_state_insert<R: LogReplay>(
    &mut self,
    state_store: &bd_state::Store,
    metadata_collector: &MetadataCollector,
    global_state_tracker: &mut global_state::Tracker,
    replayer: &mut R,
    scope: StateScope,
    key: String,
    value: String,
    now: OffsetDateTime,
    session_id: &str,
    provider_snapshot: ProviderSnapshot,
  ) -> Option<LogReplayResult> {
    match state_store
      .insert(scope, key, bd_state::string_value(value))
      .await
    {
      Ok(Some(state_change)) => {
        // Collect global metadata fields for state changes, similar to logs.
        // We pass empty annotated fields since state changes don't have log-specific fields,
        // but we want to capture global metadata (like device info, app version, etc.)
        let metadata = with_thread_local_logger_guard(|| {
          metadata_collector.normalized_metadata_from_provider_snapshot(
            [].into(), // empty log fields
            [].into(), // empty matching fields
            LogType::INTERNAL_SDK,
            global_state_tracker,
            provider_snapshot,
          )
        });

        Some(
          replayer
            .replay_state_change(
              state_change,
              &mut self.processing_pipeline,
              state_store,
              now,
              session_id,
              &metadata.fields,
              &metadata.matching_fields,
            )
            .await,
        )
      },
      Ok(None) => None,
      Err(e) => {
        handle_unexpected::<(), anyhow::Error>(Err(e), "async log buffer: failed to update state");
        None
      },
    }
  }
}

//
// UninitializedLoggingContextStats
//

pub struct UninitializedLoggingContextStats {
  pub(crate) scope: Scope,
  root_scope: Scope,
  stats: Arc<Stats>,
}

impl UninitializedLoggingContextStats {
  fn new(root_scope: Scope, stats: Arc<Stats>) -> Self {
    let stats_scope = root_scope.scope("logger");
    Self {
      scope: stats_scope,
      root_scope,
      stats,
    }
  }
}

//
// InitializedLoggingContextStats
//
pub struct InitializedLoggingContextStats {
  pub(crate) logs_received: Counter,
  pub(crate) streamed_logs: Counter,
  pub(crate) trigger_upload_stats: TriggerUploadStats,
  pub(crate) root_scope: Scope,
  pub(crate) stats: Arc<Stats>,
}

impl InitializedLoggingContextStats {
  fn new(stats: &UninitializedLoggingContextStats) -> Self {
    Self {
      logs_received: stats.scope.counter("logs_received"),
      streamed_logs: stats.scope.counter("streamed_logs"),
      trigger_upload_stats: TriggerUploadStats::new(&stats.scope),
      root_scope: stats.root_scope.clone(),
      stats: stats.stats.clone(),
    }
  }
}

//
// TriggerUploadCounters
//

pub struct TriggerUploadStats {
  send_err_full: Counter,
  send_err_closed: Counter,
}

impl TriggerUploadStats {
  fn new(scope: &Scope) -> Self {
    Self {
      send_err_full: scope
        .counter_with_labels("send_trigger_upload", labels!("result" => "failure_full")),
      send_err_closed: scope
        .counter_with_labels("send_trigger_upload", labels!("result" => "failure_closed")),
    }
  }

  pub(crate) fn record(&self, error: &TrySendError<TriggerUpload>) {
    match error {
      TrySendError::Full(_) => {
        self.send_err_full.inc();
      },
      TrySendError::Closed(_) => {
        self.send_err_closed.inc();
      },
    }
  }
}

pub struct ConfigUpdate {
  pub(crate) buffer_producers: BufferProducers,
  pub(crate) buffer_selector: BufferSelector,
  pub(crate) workflows_configuration: WorkflowsConfiguration,
  pub(crate) tail_configs: TailConfigurations,
  pub(crate) scrub_rules: Arc<ScrubRules>,
  pub(crate) filter_chain: FilterChain,
  pub(crate) from_cache: bool,
}

pub struct BufferProducers {
  pub(crate) buffers: HashMap<String, bd_buffer::Producer>,
  pub(crate) continuous_buffer_ids: TinySet<Cow<'static, str>>,
  pub(crate) trigger_buffer_ids: TinySet<Cow<'static, str>>,
  pub(crate) trigger_buffer_instances: HashMap<String, u64>,
}

impl BufferProducers {
  pub(crate) fn new(buffer_manager: &Arc<bd_buffer::Manager>) -> anyhow::Result<Self> {
    // TODO(snowp): Consider making this update logic more granular if the perf here becomes an
    // issue (e.g. only update things that changed).
    let buffers = buffer_manager
      .buffers()
      .iter()
      .map(|(id, buffer)| Ok((id.clone(), buffer.1.new_thread_local_producer()?)))
      .collect::<anyhow::Result<_>>()?;

    let mut continuous_buffer_ids = TinySet::default();
    let mut trigger_buffer_ids = TinySet::default();
    let mut trigger_buffer_instances = HashMap::new();

    for (buffer_id, (buffer_type, buffer)) in buffer_manager.buffers() {
      match buffer_type {
        bd_proto::protos::config::v1::config::buffer_config::Type::CONTINUOUS => {
          continuous_buffer_ids.insert(buffer_id.into());
        },
        bd_proto::protos::config::v1::config::buffer_config::Type::TRIGGER => {
          trigger_buffer_instances.insert(buffer_id.clone(), buffer.instance_id());
          trigger_buffer_ids.insert(buffer_id.into());
        },
      }
    }

    Ok(Self {
      buffers,
      continuous_buffer_ids,
      trigger_buffer_ids,
      trigger_buffer_instances,
    })
  }

  pub fn producer<'a>(
    buffers: &'a mut HashMap<String, bd_buffer::Producer>,
    buffer_id: &str,
  ) -> anyhow::Result<&'a mut bd_buffer::Producer> {
    buffers
      .get_mut(buffer_id)
      .ok_or_else(|| anyhow!("attempted to interact with invalid buffer: {buffer_id:?}"))
  }
}
