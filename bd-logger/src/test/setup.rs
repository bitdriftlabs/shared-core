// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use crate::logger::{Block, CaptureSession};
use crate::{
  AnnotatedLogFields,
  CommandRegistration,
  InitParams,
  LogAttributesOverrides,
  LogLevel,
  LogMessage,
  Logger,
  RegisteredCommandHandler,
  ReportProcessingSession,
  TestHooks,
};
use bd_api::Metadata;
use bd_client_stats::FlushTrigger;
use bd_device::Store;
use bd_noop_network::NoopNetwork;
use bd_proto::protos::client::api::ConfigurationUpdate;
use bd_proto::protos::client::api::configuration_update::StateOfTheWorld;
use bd_proto::protos::client::api::configuration_update_ack::Nack;
use bd_proto::protos::config::v1::config::{BufferConfigList, buffer_config};
use bd_proto::protos::logging::payload::LogType;
use bd_runtime::runtime::FeatureFlag as _;
use bd_session::StrategyWithWorker;
use bd_session::test::no_timeout;
use bd_shutdown::{ComponentShutdown, ComponentShutdownTrigger};
use bd_test_helpers::config_helper::{
  configuration_update,
  default_buffer_config,
  make_buffer_matcher_matching_everything,
};
use bd_test_helpers::metadata::EmptyMetadata;
use bd_test_helpers::metadata_provider::LogMetadata;
use bd_test_helpers::resource_utilization::EmptyTarget;
use bd_test_helpers::runtime::{ValueKind, make_update};
use bd_test_helpers::session::{DiskStorage, in_memory_store};
use bd_test_helpers::test_api_server::{
  ExpectedStreamEvent,
  HandshakeResponsePlan,
  StatsUploadResponsePlan,
  StreamAction,
  StreamHandle,
};
use bd_time::TimeProvider;
use bd_time::test::TestTicker;
use bd_workflows::engine::WORKFLOWS_STATE_FILE_NAME;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::mpsc::{Receiver as StdReceiver, Sender as StdSender, channel as std_channel};
use tempfile::TempDir;
use time::ext::{NumericalDuration, NumericalStdDuration};
use tokio::sync::{mpsc, oneshot};

/// Wait for a condition to be true, or panic after 5 seconds.
#[macro_export]
macro_rules! wait_for {
  ($condition:expr) => {
    let start = std::time::Instant::now();
    while !$condition {
      if start.elapsed() > 5.seconds() {
        panic!("Timeout waiting for condition");
      }
      std::thread::sleep(std::time::Duration::from_millis(10));
    }
  };
}

struct MockSessionReplayTarget;

//
// SetupTestHooks
//

type CheckpointPause = Arc<Mutex<Option<StdSender<oneshot::Sender<()>>>>>;

struct SetupTestHooks {
  startup_gate_ready_tx: StdSender<()>,
  startup_stats_upload_completed_tx: StdSender<()>,
  remote_streaming_action_processed_tx: StdSender<()>,
  remote_streaming_trigger_upload_completed_tx: StdSender<()>,
  trigger_buffer_upload_completed_tx: StdSender<String>,
  startup_replay_gate_opened_tx: StdSender<()>,
  workflow_attachment_upload_completed_tx: StdSender<uuid::Uuid>,
  workflow_event_processed_tx: std::sync::mpsc::SyncSender<()>,
  checkpoint_pause: CheckpointPause,
}

impl TestHooks for SetupTestHooks {
  fn startup_stats_upload_completed(&self) {
    let _ignored = self.startup_stats_upload_completed_tx.send(());
  }

  fn startup_gate_ready(&self) {
    let _ignored = self.startup_gate_ready_tx.send(());
  }

  fn remote_streaming_action_processed(&self) {
    let _ignored = self.remote_streaming_action_processed_tx.send(());
  }

  fn remote_streaming_trigger_upload_completed(&self) {
    let _ignored = self.remote_streaming_trigger_upload_completed_tx.send(());
  }

  fn trigger_buffer_upload_completed(&self, buffer_id: &str) {
    let _ignored = self
      .trigger_buffer_upload_completed_tx
      .send(buffer_id.to_string());
  }

  fn workflow_attachment_upload_completed(&self, artifact_id: uuid::Uuid) {
    let _ignored = self
      .workflow_attachment_upload_completed_tx
      .send(artifact_id);
  }

  fn startup_replay_gate_opened(&self) {
    let _ignored = self.startup_replay_gate_opened_tx.send(());
  }

  fn workflow_event_processed(&self) {
    let _ignored = self.workflow_event_processed_tx.try_send(());
  }

  fn pause_buffer_checkpoint(&self) -> Option<oneshot::Receiver<()>> {
    let notify = self.checkpoint_pause.lock().take()?;
    let (resume, paused) = oneshot::channel();
    notify.send(resume).ok()?;
    Some(paused)
  }
}

impl bd_session_replay::Target for MockSessionReplayTarget {
  fn capture_screen(&self) {}
}

//
// InitialStreamSetup
//

pub enum InitialStreamSetup {
  Initialize,
  CloseBeforeResponse,
}

//
// SetupOptions
//

pub struct SetupOptions {
  pub sdk_directory: Arc<TempDir>,
  pub metadata_provider: Arc<LogMetadata>,
  pub static_metadata: Arc<dyn Metadata + Send + Sync>,
  pub disk_storage: bool,
  pub start_in_sleep_mode: bool,
  pub time_provider: Option<Arc<dyn TimeProvider>>,
  pub session_strategy: Option<StrategyWithWorker>,
  pub extra_runtime_values: Vec<(&'static str, ValueKind)>,
  pub handshake_response_plans: Vec<HandshakeResponsePlan>,
  pub stats_upload_response_plans: Vec<StatsUploadResponsePlan>,
  pub command_handlers: HashMap<String, Arc<dyn RegisteredCommandHandler>>,
  pub session_replay_target: Option<Box<dyn bd_session_replay::Target + Send + Sync>>,
  pub initial_stream_setup: InitialStreamSetup,
}

impl Default for SetupOptions {
  fn default() -> Self {
    Self {
      sdk_directory: Arc::new(TempDir::with_prefix("sdk").unwrap()),
      metadata_provider: Arc::default(),
      static_metadata: Arc::new(EmptyMetadata),
      disk_storage: false,
      start_in_sleep_mode: false,
      time_provider: None,
      session_strategy: None,
      extra_runtime_values: vec![],
      handshake_response_plans: vec![],
      stats_upload_response_plans: vec![],
      command_handlers: HashMap::new(),
      session_replay_target: None,
      initial_stream_setup: InitialStreamSetup::Initialize,
    }
  }
}

//
// Setup
//

pub struct Setup {
  pub logger: Logger,
  pub logger_handle: crate::LoggerHandle,
  pub sdk_directory: Arc<TempDir>,
  pub server: Box<bd_test_helpers::test_api_server::ServerHandle>,
  pub current_api_stream: Option<StreamHandle>,

  startup_gate_ready_rx: StdReceiver<()>,
  startup_stats_upload_completed_rx: StdReceiver<()>,
  remote_streaming_action_processed_rx: StdReceiver<()>,
  remote_streaming_trigger_upload_completed_rx: StdReceiver<()>,
  trigger_buffer_upload_completed_rx: StdReceiver<String>,
  startup_replay_gate_opened_rx: StdReceiver<()>,
  workflow_attachment_upload_completed_rx: StdReceiver<uuid::Uuid>,
  workflow_event_processed_rx: StdReceiver<()>,
  checkpoint_pause: CheckpointPause,

  _shutdown: ComponentShutdownTrigger,

  pub stats_flush_tx: mpsc::Sender<()>,
  pub _stats_upload_tx: mpsc::Sender<()>,
  pub stats_flush_trigger: FlushTrigger,
}

impl Setup {
  pub fn new() -> Self {
    Self::new_with_options(SetupOptions::default())
  }

  pub fn new_with_metadata(metadata_provider: Arc<LogMetadata>) -> Self {
    Self::new_with_options(SetupOptions {
      metadata_provider,
      ..Default::default()
    })
  }

  /// Creates a Setup with runtime values pre-cached to disk.
  ///
  /// This starts a temporary logger to cache the runtime, then restarts with the cached config.
  /// Use this when runtime values must be present at logger initialization time (e.g.,
  /// `state.use_persistent_storage` which determines state store type at startup).
  pub fn new_with_cached_runtime(options: SetupOptions) -> Self {
    {
      let _primer = Self::new_with_options(SetupOptions {
        sdk_directory: options.sdk_directory.clone(),
        disk_storage: options.disk_storage,
        extra_runtime_values: options.extra_runtime_values.clone(),
        ..Default::default()
      });
      std::thread::sleep(std::time::Duration::from_millis(100));
    }
    Self::new_with_options(options)
  }

  pub fn new_with_options(mut options: SetupOptions) -> Self {
    let mut server = bd_test_helpers::test_api_server::start_server(false, None);
    if matches!(
      options.initial_stream_setup,
      InitialStreamSetup::CloseBeforeResponse
    ) {
      server.close_next_handshake();
    }
    for response in options.handshake_response_plans.iter().cloned() {
      server.respond_to_next_handshake(response);
    }
    for response in options.stats_upload_response_plans.iter().cloned() {
      server.respond_to_next_stats_upload(response);
    }
    let shutdown = ComponentShutdownTrigger::default();

    let store = if options.disk_storage {
      Arc::new(Store::new(Box::new(DiskStorage::new(
        options.sdk_directory.path().join("store"),
      ))))
    } else {
      in_memory_store()
    };
    let device = Arc::new(bd_device::Device::new(store.clone()));

    let (startup_gate_ready_tx, startup_gate_ready_rx) = std_channel();
    let (startup_stats_upload_completed_tx, startup_stats_upload_completed_rx) = std_channel();
    let (remote_streaming_action_processed_tx, remote_streaming_action_processed_rx) =
      std_channel();
    let (
      remote_streaming_trigger_upload_completed_tx,
      remote_streaming_trigger_upload_completed_rx,
    ) = std_channel();
    let (trigger_buffer_upload_completed_tx, trigger_buffer_upload_completed_rx) = std_channel();
    let (startup_replay_gate_opened_tx, startup_replay_gate_opened_rx) = std_channel();
    let (workflow_attachment_upload_completed_tx, workflow_attachment_upload_completed_rx) =
      std_channel();
    let (workflow_event_processed_tx, workflow_event_processed_rx) =
      std::sync::mpsc::sync_channel(1);
    let checkpoint_pause = CheckpointPause::default();
    let session_replay_target = options
      .session_replay_target
      .take()
      .unwrap_or_else(|| Box::new(MockSessionReplayTarget));

    let (flush_tick_tx, flush_ticker) = TestTicker::new();
    let (upload_tick_tx, upload_ticker) = TestTicker::new();
    let session = options
      .session_strategy
      .unwrap_or_else(|| no_timeout(options.sdk_directory.path()));

    let mut logger_builder = crate::LoggerBuilder::new(InitParams {
      sdk_directory: options.sdk_directory.path().into(),
      api_key: "foo-api-key".to_string(),
      target_domain: format!("http://localhost:{}", server.port),
      session,
      metadata_provider: options.metadata_provider,
      initial_ootb_fields: [].into(),
      initial_custom_fields: [].into(),
      resource_utilization_target: Box::new(EmptyTarget),
      session_replay_target,
      events_listener_target: Box::new(bd_test_helpers::events::NoOpListenerTarget),
      device,
      store,
      network: Box::new(Self::run_network(server.port, shutdown.make_shutdown())),
      static_metadata: options.static_metadata,
      start_in_sleep_mode: options.start_in_sleep_mode,
    })
    .with_client_stats_tickers_for_test(Box::new(flush_ticker), Box::new(upload_ticker))
    .with_internal_logger(true)
    .with_time_provider(options.time_provider)
    .with_test_hooks(Some(Arc::new(SetupTestHooks {
      startup_gate_ready_tx,
      startup_stats_upload_completed_tx,
      remote_streaming_action_processed_tx,
      remote_streaming_trigger_upload_completed_tx,
      trigger_buffer_upload_completed_tx,
      startup_replay_gate_opened_tx,
      workflow_attachment_upload_completed_tx,
      workflow_event_processed_tx,
      checkpoint_pause: checkpoint_pause.clone(),
    })));
    for (registered_command_id, handler) in options.command_handlers {
      logger_builder = logger_builder
        .with_command(CommandRegistration::Registered(
          registered_command_id,
          handler,
        ))
        .unwrap();
    }
    let (logger, _, flush_trigger) = logger_builder.build_dedicated_thread().unwrap();

    let logger_handle = logger.new_logger_handle();
    let current_api_stream = matches!(options.initial_stream_setup, InitialStreamSetup::Initialize)
      .then(|| {
        Self::do_stream_setup(
          &mut server,
          options.start_in_sleep_mode,
          options.extra_runtime_values,
        )
      });
    Self {
      logger,
      logger_handle,
      sdk_directory: options.sdk_directory,
      server,
      current_api_stream,
      startup_gate_ready_rx,
      startup_stats_upload_completed_rx,
      remote_streaming_action_processed_rx,
      remote_streaming_trigger_upload_completed_rx,
      trigger_buffer_upload_completed_rx,
      startup_replay_gate_opened_rx,
      workflow_attachment_upload_completed_rx,
      workflow_event_processed_rx,
      checkpoint_pause,
      _shutdown: shutdown,
      stats_flush_tx: flush_tick_tx,
      _stats_upload_tx: upload_tick_tx,
      stats_flush_trigger: flush_trigger,
    }
  }

  pub fn run_network(port: u16, shutdown: ComponentShutdown) -> bd_hyper_network::Handle {
    bd_hyper_network::HyperNetwork::run_on_thread(&format!("http://localhost:{port}"), shutdown)
  }

  pub fn wait_for_startup_gate_ready(&self) {
    self
      .startup_gate_ready_rx
      .recv_timeout(std::time::Duration::from_secs(5))
      .expect("timed out waiting for startup gate readiness");
  }

  pub fn wait_for_remote_streaming_action_processing(&self) {
    self
      .remote_streaming_action_processed_rx
      .recv_timeout(std::time::Duration::from_secs(5))
      .expect("timed out waiting for remote streaming action processing");
  }

  pub fn wait_for_remote_streaming_trigger_upload_completion(&self) {
    self
      .remote_streaming_trigger_upload_completed_rx
      .recv_timeout(std::time::Duration::from_secs(5))
      .expect("timed out waiting for remote streaming trigger upload completion");
  }

  pub fn wait_for_trigger_buffer_upload_completion(&self, buffer_id: &str) {
    self.wait_for_trigger_buffer_upload_completions(&[buffer_id]);
  }

  pub fn wait_for_trigger_buffer_upload_completions(&self, buffer_ids: &[&str]) {
    let mut remaining = buffer_ids.to_vec();
    while !remaining.is_empty() {
      let completed_buffer_id = self
        .trigger_buffer_upload_completed_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("timed out waiting for trigger buffer upload gate release");
      remaining.retain(|id| *id != completed_buffer_id);
    }
  }

  pub fn pause_next_buffer_checkpoint(&self) -> StdReceiver<oneshot::Sender<()>> {
    let (notify, paused) = std_channel();
    assert!(self.checkpoint_pause.lock().replace(notify).is_none());
    paused
  }

  pub fn wait_for_startup_replay_gate_opening(&self) {
    self
      .startup_replay_gate_opened_rx
      .recv_timeout(std::time::Duration::from_secs(5))
      .expect("timed out waiting for startup replay gate opening");
  }

  pub fn wait_for_workflow_attachment_upload_completion(&self) -> uuid::Uuid {
    self
      .workflow_attachment_upload_completed_rx
      .recv_timeout(std::time::Duration::from_secs(5))
      .expect("timed out waiting for workflow attachment upload completion")
  }

  pub fn wait_for_startup_stats_upload_completion(&self) {
    self
      .startup_stats_upload_completed_rx
      .recv_timeout(std::time::Duration::from_secs(5))
      .expect("timed out waiting for startup stats upload persistence");
  }

  pub fn wait_for_workflow_event_processing(&self) {
    self
      .workflow_event_processed_rx
      .recv_timeout(std::time::Duration::from_secs(5))
      .expect("timed out waiting for workflow event processing");
  }

  pub fn restart_stream(&mut self, expect_sleep_mode: bool) {
    self
      .current_api_stream()
      .blocking_stream_action(StreamAction::CloseStream);
    self.current_api_stream = Some(Self::do_stream_setup(
      &mut self.server,
      expect_sleep_mode,
      vec![],
    ));
  }

  pub fn initialize_next_stream(
    &mut self,
    expect_sleep_mode: bool,
    extra_runtime_values: Vec<(&'static str, ValueKind)>,
  ) {
    assert!(self.current_api_stream.is_none());
    self.current_api_stream = Some(Self::do_stream_setup(
      &mut self.server,
      expect_sleep_mode,
      extra_runtime_values,
    ));
  }

  pub fn do_stream_setup(
    server: &mut bd_test_helpers::test_api_server::ServerHandle,
    expect_sleep_mode: bool,
    extra_runtime_values: Vec<(&'static str, ValueKind)>,
  ) -> StreamHandle {
    let stream = server.blocking_next_stream().unwrap();
    assert!(stream.await_event_with_timeout(
      ExpectedStreamEvent::Handshake {
        matcher: None,
        sleep_mode: expect_sleep_mode
      },
      2.seconds(),
    ));

    stream.blocking_stream_action(StreamAction::SendRuntime(make_update(
      Self::get_default_runtime_values()
        .into_iter()
        .chain(extra_runtime_values)
        .collect(),
      "base".to_string(),
    )));

    let (_, response) = server.blocking_next_runtime_ack();
    assert!(response.nack.is_none());

    stream
  }

  pub fn get_default_runtime_values() -> Vec<(&'static str, ValueKind)> {
    vec![
      (
        bd_runtime::runtime::log_upload::BatchSizeFlag::path(),
        bd_test_helpers::runtime::ValueKind::Int(10),
      ),
      (
        "upload_ratelimit.bytes_count",
        bd_test_helpers::runtime::ValueKind::Int(100_000),
      ),
      (
        bd_runtime::runtime::resource_utilization::ResourceUtilizationEnabledFlag::path(),
        ValueKind::Bool(false),
      ),
      (
        bd_runtime::runtime::session_replay::PeriodicScreensEnabledFlag::path(),
        ValueKind::Bool(true),
      ),
      (
        bd_runtime::runtime::sleep_mode::MinReconnectInterval::path(),
        ValueKind::Int(1.seconds().whole_milliseconds().try_into().unwrap()),
      ),
    ]
  }

  pub fn flush_and_upload_stats(&self) {
    let completion = self.stats_flush_trigger.blocking_flush_for_test().unwrap();
    completion.blocking_wait_for_test().unwrap();
  }

  pub fn trigger_periodic_stats_flush(&self) {
    self.stats_flush_tx.blocking_send(()).unwrap();
  }

  pub fn log(
    &self,
    level: LogLevel,
    log_type: LogType,
    message: LogMessage,
    fields: AnnotatedLogFields,
    matching_fields: AnnotatedLogFields,
    attributes_overrides: Option<LogAttributesOverrides>,
  ) {
    self.logger_handle.log(
      level,
      log_type,
      message,
      fields,
      matching_fields,
      attributes_overrides,
      &CaptureSession::default(),
    );
  }

  pub fn log_then_flush(
    &self,
    level: LogLevel,
    log_type: LogType,
    message: LogMessage,
    fields: AnnotatedLogFields,
    matching_fields: AnnotatedLogFields,
  ) {
    self.logger_handle.log(
      level,
      log_type,
      message,
      fields,
      matching_fields,
      None,
      &CaptureSession::default(),
    );
    self.logger_handle.flush_state(Block::Yes {
      timeout: 15.std_seconds(),
      poll_callback: None,
    });
  }

  pub fn log_then_wait_for_workflow_event(
    &self,
    level: LogLevel,
    log_type: LogType,
    message: LogMessage,
    fields: AnnotatedLogFields,
    matching_fields: AnnotatedLogFields,
  ) {
    while self.workflow_event_processed_rx.try_recv().is_ok() {}
    self.log(level, log_type, message, fields, matching_fields, None);
    self.wait_for_workflow_event_processing();
  }

  pub fn log_with_session_capture(
    &self,
    level: LogLevel,
    log_type: LogType,
    message: LogMessage,
    fields: AnnotatedLogFields,
    matching_fields: AnnotatedLogFields,
  ) {
    self.logger_handle.log(
      level,
      log_type,
      message,
      fields,
      matching_fields,
      None,
      &CaptureSession::capture_with_id("test"),
    );
  }

  pub fn configure_stream_all_logs(&mut self) {
    self.send_configuration_update(configuration_update(
      "",
      StateOfTheWorld {
        buffer_config_list: Some(BufferConfigList {
          buffer_config: vec![default_buffer_config(
            buffer_config::Type::CONTINUOUS,
            make_buffer_matcher_matching_everything().into(),
          )],
          ..Default::default()
        })
        .into(),
        ..Default::default()
      },
    ));
  }

  pub fn current_api_stream(&self) -> &StreamHandle {
    self.current_api_stream.as_ref().unwrap()
  }

  pub fn upload_individual_logs(&mut self) {
    self
      .current_api_stream()
      .blocking_stream_action(StreamAction::SendRuntime(make_update(
        vec![(
          bd_runtime::runtime::log_upload::BatchSizeFlag::path(),
          bd_test_helpers::runtime::ValueKind::Int(1),
        )],
        "base".to_string(),
      )));

    assert_eq!(
      self.server.blocking_next_runtime_ack().0,
      self.current_api_stream().id()
    );
  }

  pub fn upload_crash_reports(&mut self, session: ReportProcessingSession) {
    if let Err(e) = self.logger.process_crash_reports(session) {
      panic!("failed to process reports: {e}");
    }
  }

  pub fn send_configuration_update(&mut self, config: ConfigurationUpdate) -> Option<Nack> {
    self
      .current_api_stream()
      .blocking_stream_action(StreamAction::SendConfiguration(config));
    let (stream_id, mut ack) = self.server.blocking_next_configuration_ack();
    assert_eq!(stream_id, self.current_api_stream().id());

    ack.nack.take()
  }

  pub fn send_runtime_update(&self) {
    let values = Self::get_default_runtime_values();

    self
      .current_api_stream()
      .blocking_stream_action(StreamAction::SendRuntime(make_update(
        values,
        "version".to_string(),
      )));
  }

  pub fn pending_aggregation_index_file_path(&self) -> std::path::PathBuf {
    self
      .sdk_directory
      .path()
      .join("stats_uploads/pending_aggregation_index.pb")
  }

  pub fn workflows_state_file_path(&self) -> std::path::PathBuf {
    self.sdk_directory.path().join(WORKFLOWS_STATE_FILE_NAME)
  }
}

impl Drop for Setup {
  fn drop(&mut self) {
    // Perform blocking shutdown to ensure that the ring buffers are released by the time Drop
    // completes.
    self.logger.shutdown(true);
  }
}

/// Creates minimal `InitParams` for testing without a server connection.
/// Useful for testing infrastructure-level concerns like directory locking.
pub fn create_minimal_init_params(sdk_directory: &std::path::Path) -> InitParams {
  let device_store = Arc::new(Store::new(Box::new(
    bd_test_helpers::session::InMemoryStorage::default(),
  )));
  let session = no_timeout(sdk_directory);

  InitParams {
    sdk_directory: sdk_directory.into(),
    api_key: "test-api-key".to_string(),
    target_domain: "https://api.bitdrift.io:443".to_string(),
    session,
    metadata_provider: Arc::new(LogMetadata::default()),
    initial_ootb_fields: [].into(),
    initial_custom_fields: [].into(),
    resource_utilization_target: Box::new(EmptyTarget),
    session_replay_target: Box::new(bd_test_helpers::session_replay::NoOpTarget),
    events_listener_target: Box::new(bd_test_helpers::events::NoOpListenerTarget),
    device: Arc::new(bd_device::Device::new(device_store.clone())),
    store: device_store,
    network: Box::new(NoopNetwork),
    static_metadata: Arc::new(EmptyMetadata),
    start_in_sleep_mode: false,
  }
}
