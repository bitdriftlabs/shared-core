// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#[cfg(test)]
#[path = "./builder_test.rs"]
mod builder_test;

use crate::async_log_buffer::AsyncLogBuffer;
use crate::client_config::{self, LoggerUpdate};
use crate::consumer::BufferUploadManager;
use crate::device_command::{
  CommandExecutionPolicy,
  CommandRegistration,
  RegisteredCommandDispatcher,
};
use crate::directory_lock::DirectoryLock;
use crate::flush_registry::PendingTriggerUploadsStore;
use crate::internal::InternalLogger;
use crate::labels::{InitialLabels, LabelsState, LabelsWriter};
use crate::log_replay::LoggerReplay;
use crate::logger::{Logger, PendingEntityIdUpdate, TestHooks};
use crate::logging_state::UninitializedLoggingContext;
use crate::state_upload::StateUploadHandle;
use crate::workflow_attachment_upload::WorkflowAttachmentUploadHandle;
use crate::{InitParams, LogAttributesOverrides, StartupReplayEligibility};
use bd_api::upload::DeviceCommandState;
use bd_api::{
  AggregatedNetworkQualityProvider,
  DataUpload,
  SimpleNetworkQualityProvider,
  TimedNetworkQualityProvider,
};
use bd_client_common::file_system::RealFileSystem;
use bd_client_common::init_lifecycle::InitLifecycleState;
use bd_client_stats::FlushTrigger;
use bd_client_stats::stats::{PeriodicSchedule, RuntimePeriodicSchedule};
use bd_client_stats::test::TestTickerBackedSchedule;
use bd_client_stats_store::Collector;
use bd_crash_handler::Monitor;
use bd_error_reporter::reporter::{UnexpectedErrorHandler, handle_unexpected};
use bd_internal_logging::NoopLogger;
use bd_proto::flatbuffers::report::bitdrift_public::fbs::issue_reporting::v_1::MemoryPressureLevel;
use bd_proto::protos::logging::payload::LogType;
use bd_runtime::runtime::network_quality::NetworkCallOnlineIndicatorTimeout;
use bd_runtime::runtime::stats::{
  DirectStatFlushIntervalFlag,
  FirstStatUploadFlushIntervalFlag,
  UploadStatFlushIntervalFlag,
};
use bd_runtime::runtime::{self, ConfigLoader, Watch, sleep_mode};
use bd_shutdown::{ComponentShutdownTrigger, ComponentShutdownTriggerHandle};
use bd_state::{
  ENTITY_ID_KEY,
  MEMORY_PRESSURE_LEVEL_KEY,
  Scope as StateScope,
  StateReader,
  Store as StateStore,
  Value_type,
  string_value,
};
use bd_stats_common::Counter as _;
use bd_time::{SystemTimeProvider, Ticker, TimeProvider};
use bd_workflows::engine::ProcessLocalPendingFlushState;
use futures_util::{Future, FutureExt, try_join};
use parking_lot::Mutex;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI8, Ordering};
use time::Duration;
use tokio::sync::watch;

pub fn default_stats_flush_triggers(
  sleep_mode_active: watch::Receiver<bool>,
  runtime_loader: &ConfigLoader,
  time_provider: Arc<dyn TimeProvider>,
) -> anyhow::Result<Box<dyn PeriodicSchedule>> {
  let flush_interval_flag: Watch<Duration, DirectStatFlushIntervalFlag> =
    runtime_loader.register_duration_watch();

  let live_mode_upload_interval_flag: Watch<Duration, UploadStatFlushIntervalFlag> =
    runtime_loader.register_duration_watch();
  let sleep_mode_upload_interval_flag: Watch<Duration, sleep_mode::UploadStatFlushIntervalFlag> =
    runtime_loader.register_duration_watch();
  let first_upload_interval_flag: Watch<Duration, FirstStatUploadFlushIntervalFlag> =
    runtime_loader.register_duration_watch();

  Ok(Box::new(RuntimePeriodicSchedule::new(
    flush_interval_flag.into_inner(),
    live_mode_upload_interval_flag.into_inner(),
    sleep_mode_upload_interval_flag.into_inner(),
    first_upload_interval_flag.into_inner(),
    sleep_mode_active,
    time_provider,
  )))
}

async fn initialize_memory_pressure(
  previous_run_state: &bd_versioned_kv::ScopedMaps,
  state_store: &StateStore,
  previous_memory_pressure_level: &std::sync::atomic::AtomicI8,
) {
  let level = previous_run_state
    .get(bd_versioned_kv::Scope::System, MEMORY_PRESSURE_LEVEL_KEY)
    .filter(|tv| tv.value.has_string_value())
    .and_then(|tv| match tv.value.string_value() {
      "Normal" => Some(MemoryPressureLevel::Normal.0),
      "Warning" => Some(MemoryPressureLevel::Warning.0),
      "Critical" => Some(MemoryPressureLevel::Critical.0),
      _ => None,
    });

  if let Some(level) = level {
    previous_memory_pressure_level.store(level, Ordering::Relaxed);
    // Clear the persisted value so it doesn't bleed into subsequent sessions
    let _ = state_store
      .remove(bd_state::Scope::System, MEMORY_PRESSURE_LEVEL_KEY)
      .await;
  }
}

async fn initialize_opaque_entity_updates(
  state_store: &StateStore,
  opaque_entity_updates_tx: &watch::Sender<Option<String>>,
  pending_entity_id: Option<PendingEntityIdUpdate>,
) {
  // A pre-start entity update should win over any persisted value because it is the most recent
  // caller intent. We replay it directly into bd-state so the API watch channel and durable state
  // begin from the same value even if the ordered queue was unavailable earlier.
  if let Some(pending_entity_id) = pending_entity_id {
    let result = match &pending_entity_id {
      PendingEntityIdUpdate::Set(entity_id) => state_store
        .insert(
          StateScope::System,
          ENTITY_ID_KEY.to_string(),
          string_value(entity_id.clone()),
        )
        .await
        .map(|_| ()),
      PendingEntityIdUpdate::Clear => state_store
        .remove(StateScope::System, ENTITY_ID_KEY)
        .await
        .map(|_| ()),
    };

    match result {
      Ok(()) => {
        match pending_entity_id {
          PendingEntityIdUpdate::Set(entity_id) => {
            opaque_entity_updates_tx.send_replace(Some(entity_id));
          },
          PendingEntityIdUpdate::Clear => {
            // Keep the watch state aligned with durable state even if the sender was primed with
            // a stale value before initialization ran.
            opaque_entity_updates_tx.send_replace(None);
          },
        }
      },
      Err(e) => {
        log::debug!("failed to persist pending entity ID state: {e}");
      },
    }

    return;
  }

  let initial_opaque_entity_id = {
    let reader = state_store.read().await;
    reader
      .get(StateScope::System, ENTITY_ID_KEY)
      .and_then(|value| {
        let Value_type::StringValue(entity_id) = value.value_type.as_ref()? else {
          return None;
        };

        (!entity_id.is_empty()).then(|| entity_id.clone())
      })
  };
  if let Some(initial_opaque_entity_id) = initial_opaque_entity_id {
    opaque_entity_updates_tx.send_replace(Some(initial_opaque_entity_id));
  }
}

/// A builder for the logger.
pub struct LoggerBuilder {
  // The parameters required to initialize the logger.
  params: InitParams,
  initial_labels: InitialLabels,

  component_shutdown_handle: Option<ComponentShutdownTriggerHandle>,
  client_stats_schedule: Option<Box<dyn PeriodicSchedule>>,
  internal_logger: bool,
  time_provider: Option<Arc<dyn TimeProvider>>,
  crash_report_hook: Option<Arc<dyn bd_crash_handler::CrashReportHook>>,
  report_attribution: Option<Arc<dyn bd_artifact_upload::ReportAttribution>>,
  command_dispatcher: RegisteredCommandDispatcher,
  test_hooks: Option<Arc<dyn TestHooks>>,
  startup_replay_eligibility: StartupReplayEligibility,
}

impl LoggerBuilder {
  /// Creates a new logger builder with the provided parameters.
  #[must_use]
  pub fn new(params: InitParams) -> Self {
    Self {
      params,
      initial_labels: InitialLabels::UseExisting,
      component_shutdown_handle: None,
      client_stats_schedule: None,
      internal_logger: false,
      time_provider: None,
      crash_report_hook: None,
      report_attribution: None,
      command_dispatcher: RegisteredCommandDispatcher::default(),
      test_hooks: None,
      startup_replay_eligibility: StartupReplayEligibility::Unknown,
    }
  }

  #[must_use]
  pub fn with_initial_labels(mut self, labels: InitialLabels) -> Self {
    self.initial_labels = labels;
    self
  }

  /// Sets the component shutdown handle to be used by the logger. By default the logger will
  /// create its own shutdown handle and manage it internally, invoked through the `shutdown`
  /// function. If a handle is provided, the logger will shut down in response to the provided
  /// handle.
  #[must_use]
  pub fn with_shutdown_handle(mut self, handle: ComponentShutdownTriggerHandle) -> Self {
    self.component_shutdown_handle = Some(handle);
    self
  }

  /// Sets the tickers to be used for flushing client stats. If not set, the default tickers will
  /// be used.
  #[must_use]
  pub fn with_client_stats_tickers_for_test(
    mut self,
    flush_ticker: Box<dyn Ticker>,
    upload_ticker: Box<dyn Ticker>,
  ) -> Self {
    self.client_stats_schedule = Some(Box::new(TestTickerBackedSchedule::new(
      flush_ticker,
      upload_ticker,
    )));
    self
  }

  /// Enables the internal logger, which logs internal events to the logger. This is sometimes
  /// useful to aid debugging the logger in the wild.
  #[must_use]
  pub const fn with_internal_logger(mut self, internal_logger: bool) -> Self {
    self.internal_logger = internal_logger;
    self
  }

  /// Sets the time provider to be used by the logger. If not set, the system time provider will
  /// be used.
  #[must_use]
  pub fn with_time_provider(mut self, time_provider: Option<Arc<dyn TimeProvider>>) -> Self {
    self.time_provider = time_provider;
    self
  }

  /// Installs optional test hooks for observing internal logger lifecycle events.
  #[must_use]
  pub fn with_test_hooks(mut self, test_hooks: Option<Arc<dyn TestHooks>>) -> Self {
    self.test_hooks = test_hooks;
    self
  }

  /// Sets a hook that is invoked once per processed report, before the first upload enqueue
  /// attempt. Retries of the same report do not invoke the hook again.
  #[must_use]
  pub fn with_crash_report_hook(
    mut self,
    hook: Option<Arc<dyn bd_crash_handler::CrashReportHook>>,
  ) -> Self {
    self.crash_report_hook = hook;
    self
  }

  /// Sets the platform's report attribution. It is seeded from the pending upload index before the
  /// uploader starts, then receives each freshly enqueued report carrying source facts.
  #[must_use]
  pub fn with_report_attribution(
    mut self,
    attribution: Option<Arc<dyn bd_artifact_upload::ReportAttribution>>,
  ) -> Self {
    self.report_attribution = attribution;
    self
  }

  /// Registers an app command or SDK-owned built-in before command execution starts.
  pub fn with_command(self, registration: CommandRegistration) -> anyhow::Result<Self> {
    self.command_dispatcher.register(registration)?;
    Ok(self)
  }

  /// Sets the platform's confidence about whether startup needs to wait for prior crash replay.
  ///
  /// The default is conservative: the normal startup replay delay remains enabled until a
  /// platform can positively identify a prior run with no crash work.
  #[must_use]
  pub const fn with_startup_replay_eligibility(
    mut self,
    eligibility: StartupReplayEligibility,
  ) -> Self {
    self.startup_replay_eligibility = eligibility;
    self
  }

  /// Builds the logger.
  ///
  /// The returned feature must be awaited on in order for the logger to run. This future will
  /// resolve when the logger has shut down.
  #[allow(clippy::type_complexity)]
  pub fn build(
    self,
  ) -> anyhow::Result<(
    Logger,
    tokio::sync::mpsc::Sender<DataUpload>,
    Pin<Box<impl Future<Output = anyhow::Result<()>> + 'static>>,
    FlushTrigger,
  )> {
    log::info!(
      "bitdrift Capture SDK: {:?}",
      self.params.static_metadata.sdk_version()
    );
    let (session_strategy, session_persistence_worker) = self.params.session.into_parts();

    let init_lifecycle = InitLifecycleState::new();

    let (shutdown_handle, maybe_shutdown_trigger) = self.component_shutdown_handle.map_or_else(
      || {
        let shutdown_trigger = ComponentShutdownTrigger::default();
        (shutdown_trigger.make_handle(), Some(shutdown_trigger))
      },
      |handle| (handle, None),
    );

    let (data_upload_tx, data_upload_rx) = tokio::sync::mpsc::channel(1);

    let time_provider = self
      .time_provider
      .unwrap_or_else(|| Arc::new(SystemTimeProvider));
    let runtime_loader = runtime::ConfigLoader::new_with_time_provider(
      &self.params.sdk_directory,
      time_provider.clone(),
    );
    let max_dynamic_stats =
      bd_runtime::runtime::stats::MaxDynamicCountersFlag::register(&runtime_loader).into_inner();
    let max_pending_started_sessions =
      bd_runtime::runtime::session::MaxPendingStartedSessions::register(&runtime_loader)
        .into_inner();
    let collector = Collector::new(Some(max_dynamic_stats));

    let scope = collector.scope("");
    if let InitialLabels::Set(labels) = &self.initial_labels {
      bd_metadata::labels::validate(labels)?;
    }
    let labels = Arc::new(LabelsState::default());
    let session_persistence_failures = scope.counter("session_persistence_failures");
    let stats = bd_client_stats::Stats::new(collector.clone());
    let (sleep_mode_active_tx, sleep_mode_active_rx) =
      watch::channel(self.params.start_in_sleep_mode);
    let is_tracing_active = Arc::new(AtomicBool::new(false));

    let (stats_flusher, flusher_trigger, handshake_stats) = {
      let periodic_schedule = if let Some(periodic_schedule) = self.client_stats_schedule {
        periodic_schedule
      } else {
        default_stats_flush_triggers(
          sleep_mode_active_rx.clone(),
          &runtime_loader,
          time_provider.clone(),
        )?
      };
      let mut flush_handles = stats.flush_handle(
        &runtime_loader,
        periodic_schedule,
        shutdown_handle.make_shutdown(),
        &self.params.sdk_directory,
        data_upload_tx.clone(),
        time_provider.clone(),
      );

      if let Some(test_hooks) = self.test_hooks.clone() {
        flush_handles
          .flusher
          .set_startup_upload_completed_for_test(Box::new(move || {
            test_hooks.startup_stats_upload_completed();
          }));
      }

      (
        flush_handles.flusher,
        flush_handles.flush_trigger,
        flush_handles.handshake_stats,
      )
    };
    let (trigger_upload_tx, trigger_upload_rx) = tokio::sync::mpsc::channel(1);
    let (remote_flush_streaming_tx, remote_flush_streaming_rx) = tokio::sync::mpsc::channel(1);
    let (flush_buffers_tx, flush_buffers_rx) = tokio::sync::mpsc::channel(1);
    let (config_update_tx, config_update_rx) = tokio::sync::mpsc::channel(1);
    let (report_proc_tx, report_proc_rx) = tokio::sync::mpsc::channel(1);

    let api_network_quality_provider = Arc::new(SimpleNetworkQualityProvider::default());
    let log_network_quality_provider = Arc::new(TimedNetworkQualityProvider::new(
      time_provider.clone(),
      runtime_loader.register_duration_watch::<NetworkCallOnlineIndicatorTimeout>(),
    ));
    let aggregated_network_quality_provider =
      Arc::new(AggregatedNetworkQualityProvider::new(vec![
        api_network_quality_provider.clone(),
        log_network_quality_provider.clone(),
      ]));

    let sdk_status_tracker = bd_client_common::sdk_status::SdkStatusTracker::new();
    let pending_trigger_uploads = PendingTriggerUploadsStore::new(&self.params.sdk_directory);
    let process_local_pending_flush_state = Arc::new(ProcessLocalPendingFlushState::default());
    let command_dispatcher = self.command_dispatcher;
    let command_execution_policy = CommandExecutionPolicy::new(&runtime_loader);

    let (async_log_buffer, async_log_buffer_communication_tx) = AsyncLogBuffer::<LoggerReplay>::new(
      UninitializedLoggingContext::new(
        &self.params.sdk_directory,
        &runtime_loader,
        scope.clone(),
        stats,
        trigger_upload_tx.clone(),
        remote_flush_streaming_rx,
        data_upload_tx.clone(),
        flush_buffers_tx,
        flusher_trigger.clone(),
        1024 * 1024,
        is_tracing_active.clone(),
        process_local_pending_flush_state.clone(),
        self.test_hooks.clone(),
      ),
      LoggerReplay,
      session_strategy.clone(),
      self.params.metadata_provider.clone(),
      self.params.initial_ootb_fields,
      self.params.initial_custom_fields,
      self.params.resource_utilization_target,
      self.params.session_replay_target,
      self.params.events_listener_target,
      command_dispatcher.clone(),
      command_execution_policy.clone(),
      config_update_rx,
      report_proc_rx,
      shutdown_handle.clone(),
      &runtime_loader,
      log_network_quality_provider,
      aggregated_network_quality_provider,
      self.params.device.id(),
      &self.params.store,
      time_provider.clone(),
      init_lifecycle.clone(),
      sdk_status_tracker.clone(),
      data_upload_tx.clone(),
      self.startup_replay_eligibility,
    );
    let (buffer_checkpoint_tx, buffer_checkpoint_rx) = tokio::sync::mpsc::channel(1);
    let async_log_buffer = async_log_buffer.with_buffer_checkpoint(buffer_checkpoint_tx);
    let field_set_table = async_log_buffer.field_set_table();
    let workflow_attachment_cleanup_ready = async_log_buffer.workflow_attachment_cleanup_ready();

    let data_upload_tx_clone = data_upload_tx.clone();
    let collector_clone = collector;
    let (opaque_entity_updates_tx, opaque_entity_updates_rx) = watch::channel(None);
    let pending_entity_id = Arc::new(Mutex::new(None));

    let previous_memory_pressure_level = Arc::new(AtomicI8::new(0));

    let logger = Logger::new(
      maybe_shutdown_trigger,
      runtime_loader.clone(),
      scope.clone(),
      async_log_buffer_communication_tx.clone(),
      report_proc_tx,
      session_strategy.clone(),
      self.params.device,
      self.params.static_metadata.sdk_version(),
      self.params.store.clone(),
      opaque_entity_updates_tx.clone(),
      pending_entity_id.clone(),
      labels.clone(),
      sleep_mode_active_tx,
      is_tracing_active,
      sdk_status_tracker.clone(),
      previous_memory_pressure_level.clone(),
      command_dispatcher.clone(),
    );
    let log = if self.internal_logger {
      Arc::new(InternalLogger::new(
        logger.new_logger_handle(),
        &runtime_loader,
      )) as Arc<dyn bd_internal_logging::Logger>
    } else {
      Arc::new(NoopLogger) as Arc<dyn bd_internal_logging::Logger>
    };

    UnexpectedErrorHandler::register_stats(&scope);

    let session_persistence_shutdown_handle = shutdown_handle.clone();
    let logger_future = async move {
      // Acquire exclusive lock on the SDK directory to prevent multiple processes from
      // accessing it simultaneously. The lock is acquired asynchronously using spawn_blocking
      // internally to avoid blocking the async runtime.
      let directory_lock = match DirectoryLock::try_acquire(self.params.sdk_directory.clone()).await
      {
        Ok(lock) => {
          log::info!("Successfully acquired directory lock for SDK directory");
          Arc::new(lock)
        },
        Err(e) => {
          log::warn!(
            "Failed to acquire directory lock, another process may be using this directory: \
             {e:?}. Logger will operate in no-op mode."
          );

          // Return early, effectively turning this into a no-op event loop. We don't want to
          // return an error as that would flag this as an unexpected error.
          return Ok(());
        },
      };

      let labels_writer = LabelsWriter::initialize(
        labels.clone(),
        self.params.store.clone(),
        self.initial_labels,
        directory_lock.clone(),
      )
      .await?;

      runtime_loader.try_load_persisted_config().await;
      init_lifecycle.set(bd_client_common::init_lifecycle::InitLifecycle::RuntimeLoaded);

      // Open the field-set table only while holding the directory lock and with the cached runtime
      // loaded, and before any uploader can read a buffered log from an earlier run.
      let mut async_log_buffer = async_log_buffer;
      async_log_buffer.prepare_field_interning().await;

      // Initialize state store using runtime configuration. This may fall back to an in-memory
      // store if persistent storage cannot be initialized or if directed by configuration.
      // Snapshot paths go back through the artifact filesystem, which joins relative paths with
      // the SDK directory. Use an absolute state directory so that prefix is not applied twice.
      let state_directory = std::path::absolute(self.params.sdk_directory.join("state"))?;
      let result = bd_state::Store::from_runtime(
        &state_directory,
        time_provider.clone(),
        &runtime_loader,
        &scope,
        bd_state::ProcessStart {
          id: uuid::Uuid::new_v4().as_u128(),
        },
      )
      .await;

      let (state_store, previous_run_state, retention_registry) = (
        result.store,
        result.previous_state,
        result.retention_registry,
      );

      let pending_entity_id = pending_entity_id.lock().take();
      initialize_opaque_entity_updates(&state_store, &opaque_entity_updates_tx, pending_entity_id)
        .await;

      initialize_memory_pressure(
        &previous_run_state,
        &state_store,
        &previous_memory_pressure_level,
      )
      .await;

      if result.fallback_occurred {
        handle_unexpected(
          Err::<(), anyhow::Error>(anyhow::anyhow!(
            "Failed to initialize persistent state store, using in-memory fallback"
          )),
          "state initialization",
        );
        log.log_internal("state store initialization failed, using in-memory fallback");
      }

      // Configuration applies publish their scrub rules here; the uploader reads whatever rules
      // are current when it builds each request and never waits for them.
      let (scrub_rules_tx, scrub_rules_rx) = tokio::sync::watch::channel(Arc::default());
      let (artifact_uploader, artifact_client) = bd_artifact_upload::Uploader::new(
        Arc::new(RealFileSystem::new(self.params.sdk_directory.clone())),
        data_upload_tx_clone.clone(),
        time_provider.clone(),
        &runtime_loader,
        &collector_clone,
        self.params.static_metadata.command_artifact_metadata(),
        scrub_rules_rx,
        shutdown_handle.make_shutdown(),
      );
      let artifact_client: Arc<dyn bd_artifact_upload::Client> = Arc::new(artifact_client);
      // Restore attribution before the uploader can retire pending reports.
      if let Some(attribution) = &self.report_attribution {
        bd_artifact_upload::restore_pending_reports(
          attribution.as_ref(),
          &self.params.sdk_directory,
        )
        .await;
        attribution.start(
          artifact_client.clone(),
          &runtime_loader,
          shutdown_handle.make_shutdown(),
        );
      }
      async_log_buffer.set_retention_registry(
        retention_registry.clone(),
        artifact_client.upload_queue_revision(),
      );
      let (workflow_upload_handle, workflow_upload_worker) =
        WorkflowAttachmentUploadHandle::new_with_attachment_store_and_test_hooks(
          artifact_client.clone(),
          async_log_buffer.workflow_attachment_store(),
          self.test_hooks.clone(),
        );
      let workflow_upload_handle = Arc::new(workflow_upload_handle);

      // Create state upload handle for uploading state snapshots alongside logs.
      // Gated by the `state.upload_enabled` runtime flag, which defaults to false as a
      // safe rollout mechanism.
      let state_upload_enabled =
        *bd_runtime::runtime::state::StateUploadEnabled::register(&runtime_loader)
          .into_inner()
          .borrow();
      let (state_upload_handle, state_upload_worker) = if state_upload_enabled {
        let snapshot_creation_interval_ms =
          *bd_runtime::runtime::state::SnapshotCreationIntervalMs::register(&runtime_loader)
            .into_inner()
            .borrow();
        let (handle, worker) = StateUploadHandle::new(
          Some(state_directory.clone()),
          self.params.store.clone(),
          Some(retention_registry.clone()),
          Some(Arc::new(state_store.clone())),
          snapshot_creation_interval_ms,
          time_provider.clone(),
          artifact_client.clone(),
          &scope,
        )
        .await;
        (Some(Arc::new(handle)), Some(worker))
      } else {
        (None, None)
      };

      let crash_log_sender = async_log_buffer_communication_tx.clone();
      let crash_monitor = Monitor::new(
        &self.params.sdk_directory,
        self.params.store.clone(),
        artifact_client.clone(),
        session_strategy.clone(),
        &init_lifecycle,
        state_store.clone(),
        previous_run_state,
        move |log: bd_crash_handler::CrashLog| {
          AsyncLogBuffer::<LoggerReplay>::enqueue_log(
            &crash_log_sender,
            log.log_level,
            LogType::LIFECYCLE,
            log.message,
            log.fields,
            [].into(),
            LogAttributesOverrides::OccurredAt(log.timestamp).into(),
            None,
          )
          .map_err(Into::into)
        },
        self.crash_report_hook,
        self.report_attribution,
      );

      let buffer_directory = Logger::initialize_buffer_directory(&self.params.sdk_directory)?;
      let (buffer_manager, buffer_event_rx) = bd_buffer::Manager::new(
        buffer_directory,
        &scope,
        &runtime_loader,
        retention_registry,
      );
      let accounting = pending_trigger_uploads.accounting.clone();
      accounting.restore_checkpoint().await;
      let accounting_shutdown = shutdown_handle.make_shutdown();
      let accounting_test_hooks = self.test_hooks.clone();
      let buffer_uploader = BufferUploadManager::new(
        data_upload_tx_clone.clone(),
        &runtime_loader,
        &self.params.sdk_directory,
        shutdown_handle.make_shutdown(),
        buffer_event_rx,
        trigger_upload_rx,
        remote_flush_streaming_tx,
        &scope,
        log.clone(),
        state_upload_handle,
        Some(workflow_upload_handle),
        pending_trigger_uploads,
        process_local_pending_flush_state,
        self.test_hooks.clone(),
        field_set_table,
      );

      let command_state = Arc::new(DeviceCommandState::new());
      let updater = Arc::new(client_config::Config::new_with_time_provider(
        &self.params.sdk_directory,
        LoggerUpdate::new(
          buffer_manager.clone(),
          workflow_attachment_cleanup_ready,
          config_update_tx,
          data_upload_tx_clone.clone(),
          async_log_buffer_communication_tx.clone(),
          trigger_upload_tx.clone(),
          session_strategy.clone(),
          artifact_client,
          command_dispatcher,
          command_execution_policy,
          command_state.clone(),
          time_provider.clone(),
          scrub_rules_tx,
          &scope.scope("config"),
        ),
        time_provider.clone(),
        sdk_status_tracker.clone(),
      ));

      let api = bd_api::api::Api::new(
        self.params.sdk_directory.clone(),
        self.params.api_key,
        self.params.target_domain,
        self.params.network,
        data_upload_rx,
        trigger_upload_tx,
        self.params.static_metadata,
        runtime_loader.clone(),
        updater,
        time_provider,
        api_network_quality_provider,
        log.clone(),
        &scope.scope("api"),
        sleep_mode_active_rx,
        self.params.store.clone(),
        state_store.clone(),
        session_strategy.clone(),
        opaque_entity_updates_rx,
        sdk_status_tracker,
        Some(Arc::new(handshake_stats)),
      )
      .with_device_command_state(command_state)
      .with_labels_updates(labels.updates.subscribe());

      let mut config_writer = bd_crash_handler::ConfigWriter::new(
        &runtime_loader,
        &self.params.sdk_directory,
        shutdown_handle.make_shutdown(),
      );

      UnexpectedErrorHandler::register_stats(&scope);

      let mut api_shutdown = shutdown_handle.make_shutdown();
      let mut labels_shutdown = shutdown_handle.make_shutdown();
      try_join!(
        async move {
          accounting
            .run(
              buffer_checkpoint_rx,
              accounting_shutdown,
              accounting_test_hooks,
            )
            .await;
          Ok(())
        }
        .boxed(),
        async move {
          tokio::select! {
            () = api.start() => { Ok(()) },
            () = api_shutdown.cancelled() => { Ok(()) }
          }
          .inspect(|()| log::debug!("logger API task stopped"))
        }
        .boxed(),
        async move {
          buffer_uploader
            .run()
            .await
            .inspect(|()| log::debug!("logger buffer uploader stopped"))
        }
        .boxed(),
        async move {
          config_writer.run().await;
          log::debug!("logger crash config writer stopped");
          Ok(())
        }
        .boxed(),
        async move {
          Box::pin(async_log_buffer.run(state_store, crash_monitor)).await;
          log::debug!("logger async log buffer stopped");
          Ok(())
        }
        .boxed(),
        async move {
          buffer_manager.process_flushes(flush_buffers_rx).await;
          log::debug!("logger buffer manager stopped");
          Ok(())
        }
        .boxed(),
        async move {
          stats_flusher.periodic_flush().await;
          log::debug!("logger stats flusher stopped");
          Ok(())
        }
        .boxed(),
        async move {
          artifact_uploader.run().await;
          log::debug!("logger artifact uploader stopped");
          Ok(())
        }
        .boxed(),
        async move {
          if let Some(worker) = state_upload_worker {
            worker.run().await;
          }
          log::debug!("logger state upload worker stopped");
          Ok(())
        }
        .boxed(),
        async move {
          workflow_upload_worker.run().await;
          log::debug!("logger workflow attachment worker stopped");
          Ok(())
        }
        .boxed(),
        async move {
          labels_writer.run(labels_shutdown.cancelled()).await;
          Ok(())
        }
        .boxed(),
        async move {
          let mut shutdown = session_persistence_shutdown_handle.make_shutdown();
          session_persistence_worker
            .run(
              shutdown.cancelled(),
              max_pending_started_sessions,
              move || {
                session_persistence_failures.inc();
              },
            )
            .await;
          log::debug!("logger session persistence worker stopped");
          Ok(())
        }
        .boxed()
      )
      .map(|_| ())
    };

    Ok((
      logger,
      data_upload_tx,
      Box::pin(logger_future),
      flusher_trigger,
    ))
  }

  /// Builds the logger and runs the associated future on a dedicated thread. This is useful for
  /// running the logger outside of a tokio runtime.
  pub fn build_dedicated_thread(
    self,
  ) -> anyhow::Result<(Logger, tokio::sync::mpsc::Sender<DataUpload>, FlushTrigger)> {
    if self.component_shutdown_handle.is_some() {
      anyhow::bail!("Cannot use a dedicated thread with a custom shutdown handle");
    }

    let (logger, ch, future, flush_trigger) = self.build()?;

    Self::run_logger_runtime(future)?;

    Ok((logger, ch, flush_trigger))
  }

  /// Creates a new tokio runtime on a dedicated thread suitable for running the logger. The
  /// provided future will be awaited on the runtime, and any errors will be reported to the
  /// `handle_unexpected` system.
  ///
  /// This is exposed in order to make it possible to run more than just the logger future on the
  /// newly spawned runtime.
  pub fn run_logger_runtime(
    f: impl Future<Output = anyhow::Result<()>> + Send + 'static,
  ) -> anyhow::Result<()> {
    std::thread::Builder::new()
      .name("bd-tokio".to_string())
      .spawn(move || {
        tokio::runtime::Builder::new_current_thread()
          .thread_name("bd-tokio-worker")
          .enable_all()
          .build()?
          .block_on(async {
            log::debug!("logger runtime started");
            handle_unexpected(f.await, "logger top level run loop");
            log::debug!("logger runtime stopped");
          });
        Ok::<_, anyhow::Error>(())
      })?;

    Ok(())
  }
}
