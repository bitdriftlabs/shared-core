// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#[cfg(test)]
#[path = "./logger_test.rs"]
mod tests;

use crate::fake_perfetto::{COMMAND_NAME, FakePerfettoCommand};
use crate::fake_screenshot::FakeScreenshotTarget;
use crate::metadata::Metadata;
use crate::storage::SQLiteStorage;
use crate::synthetic_artifact::{
  COMMAND_NAME as SYNTHETIC_COMMAND_NAME,
  FixtureSource,
  SyntheticAttachmentCommand,
  SyntheticProfiles,
};
use crate::types::{Platform, RuntimeValueType};
use bd_log_primitives::LogFields;
pub use bd_logger::InitialLabels;
use bd_logger::{
  Block,
  CaptureSession,
  CommandRegistration,
  InitParams,
  Logger,
  MetadataProvider,
  TestHooks,
};
use bd_proto::protos::logging::payload::LogType as ProtoLogType;
use bd_proto::protos::workflow::workflow_command::WellKnownCommandType;
use bd_session::{Strategy, StrategyWithWorker, configuration};
use bd_time::TimeProvider;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::thread::sleep;
use time::ext::NumericalStdDuration;
use tokio::sync::watch;

pub type LoggerFuture =
  Pin<Box<dyn Future<Output = anyhow::Result<()>> + 'static + std::marker::Send>>;

/// A metadata provider that returns the current time on each call rather than a fixed timestamp.
struct LiveTimestampMetadata {
  ootb_fields: LogFields,
}

impl MetadataProvider for LiveTimestampMetadata {
  fn timestamp(&self) -> anyhow::Result<time::OffsetDateTime> {
    Ok(time::OffsetDateTime::now_utc())
  }

  fn fields(&self) -> anyhow::Result<(LogFields, LogFields)> {
    Ok((LogFields::default(), self.ootb_fields.clone()))
  }
}

//
// SessionCallbacks
//

#[derive(Default)]
struct SessionCallbacks;

impl configuration::Callbacks for SessionCallbacks {
  fn session_id_changed(&self, session_id: &str) {
    log::info!("session changed: {session_id}");
  }
}

//
// SessionStrategyConfig
//

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionStrategyConfig {
  Fixed,
  ActivityBased { inactivity_threshold_mins: i64 },
}

pub struct LoggerHolder {
  pub logger: Arc<Mutex<Logger>>,
  pub synthetic_profiles: Option<Arc<SyntheticProfiles>>,
  session_strategy: Arc<Strategy>,
  future: Mutex<Option<LoggerFuture>>,
  _shutdown_trigger: bd_shutdown::ComponentShutdownTrigger,
}

impl LoggerHolder {
  pub fn new(
    logger: Logger,
    session_strategy: Arc<Strategy>,
    future: LoggerFuture,
    shutdown_trigger: bd_shutdown::ComponentShutdownTrigger,
    synthetic_profiles: Option<Arc<SyntheticProfiles>>,
  ) -> Self {
    Self {
      logger: Arc::new(Mutex::new(logger)),
      synthetic_profiles,
      session_strategy,
      future: Mutex::new(Some(future)),
      _shutdown_trigger: shutdown_trigger,
    }
  }

  pub(crate) fn take_future(&self) -> Option<LoggerFuture> {
    self.future.lock().take()
  }

  pub fn start(&self) {
    let Some(future) = self.take_future() else {
      return;
    };

    sleep(2.std_seconds()); // some initialization time for the network

    std::thread::spawn(move || {
      tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
          if let Err(e) = future.await {
            log::error!("Failed to start logger: {e}");
          }
        });
    });
  }

  pub fn process_crash_reports(&self) {
    let logger = self.logger.clone();

    // To work around the fact that process_crash_reports calls blocking_recv() we dispatch to the
    // blocking thread pool.
    tokio::task::spawn_blocking(move || {
      logger
        .lock()
        .process_crash_reports(bd_logger::ReportProcessingSession::PreviousRun)
        .inspect_err(|e| log::error!("Failed to process crash reports: {e}"))
    });
  }

  pub fn start_new_session(&self) {
    let handle = { self.logger.lock().new_logger_handle() };
    handle.start_new_session(None).unwrap();
  }

  pub fn current_session_id(&self) -> anyhow::Result<Arc<str>> {
    let handle = { self.logger.lock().new_logger_handle() };
    handle.session_id()
  }

  pub fn log_sdk_start(&self, duration: time::Duration) {
    let handle = { self.logger.lock().new_logger_handle() };
    handle.log_sdk_start([].into(), duration);
  }

  pub fn try_current_session_id(&self) -> anyhow::Result<Arc<str>> {
    self.session_strategy.try_current_session_id()
  }

  #[must_use]
  pub fn previous_process_session_id(&self) -> Option<Arc<str>> {
    self.session_strategy.previous_process_session_id()
  }

  #[must_use]
  pub fn subscribe_session_updates(&self) -> watch::Receiver<u64> {
    self.session_strategy.subscribe_updates()
  }

  pub fn set_sleep_mode(&self, enabled: bool) {
    let handle = { self.logger.lock().new_logger_handle() };
    handle.transition_sleep_mode(enabled);
  }

  pub fn set_feature_flag(&self, name: String, variant: Option<String>) {
    let handle = { self.logger.lock().new_logger_handle() };
    handle.set_feature_flag_exposure(name, variant);
  }

  pub fn add_field(&self, key: String, value: String) {
    let handle = { self.logger.lock().new_logger_handle() };
    handle.add_log_field(key, value.into());
  }

  pub fn remove_field(&self, key: &str) {
    let handle = { self.logger.lock().new_logger_handle() };
    handle.remove_log_field(key);
  }

  pub fn set_entity_id(&self, entity_id: &str) {
    let handle = { self.logger.lock().new_logger_handle() };
    handle.register_opaque_entity_id(Some(entity_id));
  }

  pub fn replace_labels(&self, labels: BTreeMap<String, String>) -> anyhow::Result<()> {
    let handle = { self.logger.lock().new_logger_handle() };
    handle.replace_labels(labels)
  }

  #[must_use]
  pub fn current_entity_id(&self) -> Option<String> {
    let handle = { self.logger.lock().new_logger_handle() };
    handle.current_opaque_entity_id()
  }

  pub fn stop(&self) {
    sleep(2.std_seconds());
    self.logger.lock().shutdown(true);
  }

  pub fn flush_and_stop(&self) {
    let handle = { self.logger.lock().new_logger_handle() };
    handle.flush_state(Block::Yes {
      timeout: 1.std_seconds(),
      poll_callback: None,
    });
    self.stop();
  }

  pub fn get_runtime_value(&self, name: &str, value_type: RuntimeValueType) -> String {
    let snapshot = self.logger.lock().runtime_snapshot();
    match value_type {
      RuntimeValueType::Bool => format!("{}", snapshot.get_bool(name, false)),
      RuntimeValueType::String => format!("'{}'", snapshot.get_string(name, String::new())),
      RuntimeValueType::Int => format!("{}", snapshot.get_integer(name, 0)),
      RuntimeValueType::Duration => {
        format!(
          "{}",
          snapshot.get_duration(name, time::Duration::seconds(0))
        )
      },
    }
  }

  pub fn log(
    &self,
    log_level: bd_logger::LogLevel,
    log_type: ProtoLogType,
    message: String,
    fields: HashMap<String, String>,
    capture_session: bool,
    block: bool,
  ) {
    let session_capture = if capture_session {
      CaptureSession::capture_with_id("cli command")
    } else {
      CaptureSession::default()
    };
    let handle = { self.logger.lock().new_logger_handle() };
    handle.log(
      log_level,
      log_type,
      message.into(),
      fields
        .into_iter()
        .map(|(k, v)| {
          (
            k.into(),
            bd_logger::AnnotatedLogField {
              value: v.into(),
              kind: bd_logger::LogFieldKind::Ootb,
            },
          )
        })
        .collect(),
      [].into(),
      None,
      &session_capture,
    );
    if block {
      handle.flush_state(Block::Yes {
        timeout: 1.std_seconds(),
        poll_callback: None,
      });
    }
  }
}

#[derive(serde::Serialize)]
struct DeviceCodeRequest {
  device_id: String,
}

#[derive(serde::Deserialize)]
struct DeviceCodeResponse {
  code: String,
}

async fn fetch_device_code(args: &LoggerArgs, device_id: &str) -> anyhow::Result<String> {
  let client = reqwest::Client::new();
  let request = DeviceCodeRequest {
    device_id: device_id.to_string(),
  };

  let url = format!("{}/v1/device/code", args.api_url);
  let response = client
    .post(&url)
    .header("x-bitdrift-api-key", &args.api_key)
    .json(&request)
    .send()
    .await?;

  let status = response.status();
  if !status.is_success() {
    let response_text = response
      .text()
      .await
      .unwrap_or_else(|_| "<unable to read body>".to_string());
    anyhow::bail!("HTTP {status} - {response_text}");
  }

  let device_code_response: DeviceCodeResponse = response.json().await?;
  Ok(device_code_response.code)
}

fn make_session_strategy(
  sdk_directory: &Path,
  config: &SessionStrategyConfig,
) -> StrategyWithWorker {
  make_session_strategy_with_time_provider(
    sdk_directory,
    config,
    Arc::new(bd_time::SystemTimeProvider),
  )
}

fn make_session_strategy_with_time_provider(
  sdk_directory: &Path,
  config: &SessionStrategyConfig,
  time_provider: Arc<dyn TimeProvider>,
) -> StrategyWithWorker {
  match config {
    SessionStrategyConfig::Fixed => Strategy::configuration(
      sdk_directory,
      None,
      None,
      Arc::new(SessionCallbacks),
      time_provider,
    ),
    SessionStrategyConfig::ActivityBased {
      inactivity_threshold_mins,
    } => Strategy::configuration(
      sdk_directory,
      None,
      Some(time::Duration::minutes(*inactivity_threshold_mins)),
      Arc::new(SessionCallbacks),
      time_provider,
    ),
  }
}

pub struct LoggerArgs {
  pub api_url: String,
  pub api_key: String,
  pub transport: MuxTransport,
  pub app_id: String,
  pub platform: Platform,
  pub app_version: String,
  pub app_version_code: String,
  pub model: String,
  pub os_version: Option<String>,
  pub entity_id: Option<String>,
  pub initial_labels: InitialLabels,
  pub session_strategy: SessionStrategyConfig,
  pub attachment_fixture_directory: Option<PathBuf>,
}

#[derive(clap::ValueEnum, Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MuxTransport {
  #[default]
  Grpc,
  Websocket,
}

pub async fn make_logger(sdk_directory: &Path, args: &LoggerArgs) -> anyhow::Result<LoggerHolder> {
  make_logger_with_test_hooks(sdk_directory, args, None).await
}

pub(crate) async fn make_logger_with_test_hooks(
  sdk_directory: &Path,
  args: &LoggerArgs,
  test_hooks: Option<Arc<dyn TestHooks>>,
) -> anyhow::Result<LoggerHolder> {
  let session = make_session_strategy(sdk_directory, &args.session_strategy);
  let session_strategy = session.strategy();
  let storage_db = sdk_directory.join("defaults.db");
  let storage = SQLiteStorage::new(&storage_db);
  let store = Arc::new(bd_key_value::Store::new(Box::new(storage)));
  let device = Arc::new(bd_device::Device::new(store.clone()));

  // Fetch and log device code
  let device_id = device.id();
  match fetch_device_code(args, &device_id).await {
    Ok(code) => {
      log::info!("Device code: {code}");
    },
    Err(e) => {
      log::warn!("Failed to fetch device code: {e}");
    },
  }

  let shutdown_trigger = bd_shutdown::ComponentShutdownTrigger::default();
  let network: Box<dyn bd_api::PlatformNetworkManager<_>> = match args.transport {
    MuxTransport::Grpc => Box::new(bd_hyper_network::HyperNetwork::run_on_thread(
      &args.api_url,
      shutdown_trigger.make_shutdown(),
    )),
    MuxTransport::Websocket => Box::new(bd_hyper_network::websocket::WebSocketNetwork::new(
      &args.api_url,
    )?),
  };

  let static_metadata = Arc::new(Metadata {
    app_id: Some(args.app_id.clone()),
    app_version: Some(args.app_version.clone()),
    app_version_code: args.app_version_code.clone(),
    platform: args.platform.into(),
    device: device.clone(),
    os_version: args.os_version.clone(),
    manufacturer: None,
    model: args.model.clone(),
  });

  let fixture_source = match &args.attachment_fixture_directory {
    Some(root) => Some(Arc::new(FixtureSource::new(root, sdk_directory).await?)),
    None => None,
  };
  let profiles = fixture_source
    .as_ref()
    .map(|source| Arc::new(SyntheticProfiles::new(source.clone())));
  let mut builder = bd_logger::LoggerBuilder::new(InitParams {
    sdk_directory: sdk_directory.to_path_buf(),
    api_key: args.api_key.clone(),
    target_domain: args.api_url.clone(),
    session,
    metadata_provider: Arc::new(LiveTimestampMetadata {
      ootb_fields: [(
        "_app_version_code".into(),
        args.app_version_code.clone().into(),
      )]
      .into(),
    }),
    // Handshake metadata is separate from log matching fields. Supply the same app identity
    // to workflow predicates and metric grouping as out-of-the-box log fields.
    initial_ootb_fields: [
      ("app_id".into(), args.app_id.clone().into()),
      ("app_version".into(), args.app_version.clone().into()),
    ]
    .into(),
    initial_custom_fields: [].into(),
    resource_utilization_target: Box::new(bd_test_helpers::resource_utilization::EmptyTarget),
    session_replay_target: Box::new(FakeScreenshotTarget),
    events_listener_target: Box::new(bd_test_helpers::events::NoOpListenerTarget),
    device,
    store,
    network,
    static_metadata,
    start_in_sleep_mode: false,
  })
  .with_initial_labels(args.initial_labels.clone())
  .with_test_hooks(test_hooks)
  .with_command(CommandRegistration::Registered(
    COMMAND_NAME.to_string(),
    Arc::new(FakePerfettoCommand),
  ))?
  .with_command(CommandRegistration::Builtin {
    command_type: WellKnownCommandType::TAKE_SCREENSHOT as i32,
    key: "take_screenshot".into(),
    artifact_type_id: "screenshot".into(),
    timeout: None,
    handler: Arc::new(FakeScreenshotTarget),
  })?;
  if let Some(source) = fixture_source {
    builder = builder.with_command(CommandRegistration::Registered(
      SYNTHETIC_COMMAND_NAME.into(),
      Arc::new(SyntheticAttachmentCommand(source)),
    ))?;
  }
  if let Some(profiles) = &profiles {
    tokio::fs::create_dir_all(sdk_directory.join("reports/watcher")).await?;
    builder = builder.with_report_attribution(Some(profiles.clone()));
  }
  let (logger, _, future, _) = builder.build()?;

  let logger = LoggerHolder::new(logger, session_strategy, future, shutdown_trigger, profiles);
  if let Some(entity_id) = args.entity_id.as_deref() {
    // Queue the entity update before the async startup begins so builder initialization replays
    // it into durable state ahead of the API init flow.
    logger.set_entity_id(entity_id);
  }

  Ok(logger)
}
