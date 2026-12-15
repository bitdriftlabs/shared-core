// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#[cfg(test)]
#[path = "logger_test.rs"]
mod logger_test;

use crate::app_version::{AppVersion, Repository};
use crate::async_log_buffer::{
  self,
  AdmissionCounters,
  AsyncLogBuffer,
  FlushError,
  LogAttributesOverrides,
};
use crate::device_command::{CommandRegistration, RegisteredCommandDispatcher};
use crate::labels::LabelsState;
use crate::log_replay::LoggerReplay;
use crate::{MetadataProvider, app_version};
use bd_api::Metadata;
use bd_client_stats_store::{Counter, Scope};
use bd_event_buffer::ProviderSnapshot;
use bd_log_primitives::{
  AnnotatedLogField,
  AnnotatedLogFields,
  LOG_FIELD_NAME_DURATION_MS,
  LogFieldValue,
  LogFields,
  LogLevel,
  LogMessage,
  log_level,
};
use bd_log_util::warn_every;
use bd_metadata::labels::{self, Labels};
use bd_proto::flatbuffers::report::bitdrift_public::fbs::issue_reporting::v_1::MemoryPressureLevel;
use bd_proto::protos::client::key_value::app_version::Extra as AppVersionExtra;
use bd_proto::protos::logging::payload::LogType;
use bd_runtime::runtime::Snapshot;
use bd_shutdown::ComponentShutdownTrigger;
use bd_stats_common::{Counter as _, Histogram as _, labels};
use parking_lot::Mutex;
use std::cell::RefCell;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI8, Ordering};
use std::time::Duration;
use time::ext::NumericalDuration;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::sync::{oneshot, watch};

#[derive(Clone)]
#[allow(clippy::struct_field_names)]
pub struct Stats {
  pub(crate) log_emission_counters: AdmissionCounters,
  pub(crate) state_flushing_counters: AdmissionCounters,
  pub(crate) session_replay_duration_histogram: bd_client_stats_store::Histogram,
  sleep_enabled: Counter,
  sleep_disabled: Counter,

  app_open: Counter,
}

pub enum ReportProcessingSession {
  Current,
  PreviousRun,
}

impl Stats {
  fn new(stats: &Scope) -> Self {
    // replay session stats use separate scope for legacy reasons
    let replay_scope = stats.scope("replay");
    let stats_scope = stats.scope("logger");
    let async_log_buffer_scope = stats_scope.scope("async_log_buffer");
    let sleep_scope = stats.scope("sleep");

    Self {
      log_emission_counters: AdmissionCounters::new(&async_log_buffer_scope, "log_enqueueing"),
      state_flushing_counters: AdmissionCounters::new(&async_log_buffer_scope, "state_flushing"),
      session_replay_duration_histogram: replay_scope.histogram("capture_time_s"),
      sleep_enabled: sleep_scope.counter_with_labels(
        "transitions",
        labels!(
          "state" => "enabled",
        ),
      ),
      sleep_disabled: sleep_scope.counter_with_labels(
        "transitions",
        labels!(
          "state" => "disabled",
        ),
      ),
      app_open: stats_scope.counter("app_open"),
    }
  }
}

// This is a thread local guard that is used to prevent re-entrancy into the logger. By borrowing
// this guard during log processing, we can ensure that any code that is executed as part of
// platform callbacks will not contribute additional logs to the system. This helps avoid
// throughput starvation that can happen due to a feedback loop of logs being generated as part of
// processing logs.
// TODO(snowp): If we ever want to support async work as part of the callbacks we'll need to rework
// how this work, as we'll need to propagate the guard through the async work.
thread_local! {
  static LOGGER_GUARD: RefCell<()> = const { RefCell::new(()) };
}

/// Executes a closure with the logger guard borrowed. This is used to prevent re-entrancy into the
/// logger.
///
/// # Panics
/// This will panic if the logger guard has an outstanding borrow, e.g. either if this function is
/// called again within the provided closure or some other code starts holding a borrow while
/// calling this.
pub fn with_thread_local_logger_guard<R>(f: impl FnOnce() -> R) -> R {
  LOGGER_GUARD.with(|cell| {
    let _guard = cell.borrow_mut();
    f()
  })
}

/// Macro to execute a block of code with the reentrancy guard, logging a warning if the guard is
/// already held.
macro_rules! with_reentrancy_guard {
  ($f:expr, $msg:expr, $($args:expr),*) => {
    // We just need to see if we can borrow - no need to hold it for any longer than that, as
    // this indicates that nothing is holding a mut borrow.
    LOGGER_GUARD.with(|cell| {
      if cell.try_borrow().is_ok() {
        $f
      } else {
        warn_every!(30.seconds(), $msg, $($args),*);
      }
    });
  };
}

/// Controls whether an operation should block until completion.
#[derive(Default)]
pub enum Block {
  /// Block until the operation completes or the timeout is reached.
  Yes {
    timeout: Duration,
    /// An optional callback that is invoked repeatedly while waiting for the operation to
    /// complete. When provided, this callback **replaces** the default sleep-based polling.
    ///
    /// The callback should yield or sleep briefly to avoid busy-spinning. For example, on iOS
    /// this is used to pump the run loop, allowing the main thread to process events while
    /// waiting. If the callback does not yield, it will spin at 100% CPU.
    poll_callback: Option<Box<dyn Fn()>>,
  },
  /// Do not block; return immediately after initiating the operation.
  #[default]
  No,
}

//
// CaptureSession
//

#[derive(Default)]
pub struct CaptureSession(Option<&'static str>);

impl CaptureSession {
  #[must_use]
  pub fn capture_with_id(id: &'static str) -> Self {
    Self(Some(id))
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PendingEntityIdUpdate {
  Set(String),
  Clear,
}

impl PendingEntityIdUpdate {
  fn from_entity_id(entity_id: Option<String>) -> Self {
    entity_id.map_or(Self::Clear, Self::Set)
  }
}

/// A handle to the logger that can be used to log messages. This is the primary interface for
/// submitting logs into the system.
pub struct LoggerHandle {
  tx: async_log_buffer::Sender,

  session_strategy: Arc<bd_session::Strategy>,
  device: Arc<bd_device::Device>,
  sdk_version: String,

  app_version_repo: app_version::Repository,
  opaque_entity_updates: watch::Sender<Option<String>>,
  pending_entity_id: Arc<Mutex<Option<PendingEntityIdUpdate>>>,
  labels: Arc<LabelsState>,

  stats: Stats,

  sleep_mode_active: watch::Sender<bool>,
  is_tracing_active: Arc<AtomicBool>,
  command_dispatcher: RegisteredCommandDispatcher,
}

impl LoggerHandle {
  /// Replaces the active labels for the next state update. Persistence runs in the background.
  /// Returns an error for invalid labels or if the logger is not accepting updates.
  pub fn replace_labels(&self, labels: Labels) -> anyhow::Result<()> {
    self.labels.update(|next| *next = labels)
  }

  /// Sets one label with the same readiness and persistence semantics as `replace_labels`.
  pub fn set_label(&self, key: String, value: String) -> anyhow::Result<()> {
    self.labels.update(|next| {
      next.insert(key, value);
    })
  }

  /// Removes one label with the same readiness and persistence semantics as `replace_labels`.
  pub fn remove_label(&self, key: &str) -> anyhow::Result<()> {
    labels::validate(&Labels::from([(key.to_string(), String::new())]))?;
    self.labels.update(|next| {
      next.remove(key);
    })
  }

  /// Clears all labels with the same readiness and persistence semantics as `replace_labels`.
  pub fn clear_labels(&self) -> anyhow::Result<()> {
    self.replace_labels(Labels::new())
  }

  /// Returns the active labels, or an empty map until label initialization completes.
  #[must_use]
  pub fn current_labels(&self) -> Labels {
    self.labels.updates.borrow().clone()
  }

  /// Registers a command, replacing any handler with the same ID in its namespace.
  /// Commands that have already selected a handler continue running with that handler.
  pub fn register_command(&self, registration: CommandRegistration) -> anyhow::Result<()> {
    self.command_dispatcher.register(registration)
  }

  /// Unregisters an app command, returning whether a handler was removed. Built-ins are unaffected.
  /// Commands that have already selected the handler continue running with it.
  #[must_use]
  pub fn unregister_command(&self, registered_command_id: &str) -> bool {
    self.command_dispatcher.unregister(registered_command_id)
  }

  /// Log a message with the given log level, log type, message, and fields. This will enqueue the
  /// log onto a bounded queue for further processing.
  pub fn log(
    &self,
    log_level: LogLevel,
    log_type: LogType,
    message: LogMessage,
    fields: AnnotatedLogFields,
    matching_fields: AnnotatedLogFields,
    attributes_overrides: Option<LogAttributesOverrides>,
    capture_session: &CaptureSession,
  ) {
    with_reentrancy_guard!(
      {
        let result = AsyncLogBuffer::<LoggerReplay>::enqueue_log(
          &self.tx,
          log_level,
          log_type,
          message,
          fields,
          matching_fields,
          attributes_overrides,
          capture_session.0,
        );

        self.stats.log_emission_counters.record(&result);

        if let Err(e) = result {
          warn_every!(15.seconds(), "dropping log: {e:?}");
        }
      },
      "failed to log {:?}, emitting logs from within a field provider is not allowed",
      message
    );
  }

  pub fn log_with_provider_snapshot(
    &self,
    log_level: LogLevel,
    log_type: LogType,
    message: LogMessage,
    fields: AnnotatedLogFields,
    matching_fields: AnnotatedLogFields,
    attributes_overrides: Option<LogAttributesOverrides>,
    capture_session: &CaptureSession,
    provider: ProviderSnapshot,
  ) {
    with_reentrancy_guard!(
      {
        let result = AsyncLogBuffer::<LoggerReplay>::enqueue_log_with_provider_snapshot(
          &self.tx,
          log_level,
          log_type,
          message,
          fields,
          matching_fields,
          attributes_overrides,
          capture_session.0,
          provider,
        );

        self.stats.log_emission_counters.record(&result);

        if let Err(e) = result {
          warn_every!(15.seconds(), "dropping log with provider snapshot: {e:?}");
        }
      },
      "failed to log {:?} with a provider snapshot due to re-entrancy",
      message
    );
  }

  pub fn log_resource_utilization(&self, mut fields: AnnotatedLogFields, duration: time::Duration) {
    fields.insert(
      LOG_FIELD_NAME_DURATION_MS.into(),
      AnnotatedLogField::new_ootb((duration.as_seconds_f64() * 1_000f64).to_string()),
    );

    self.log(
      log_level::DEBUG,
      LogType::RESOURCE,
      "".into(),
      fields,
      [].into(),
      None,
      &CaptureSession::default(),
    );
  }

  pub fn transition_sleep_mode(&self, enable: bool) {
    self.sleep_mode_active.send_if_modified(|enabled| {
      if *enabled == enable {
        false
      } else {
        log::debug!("transitioning sleep mode to {enable}");
        *enabled = enable;
        if enable {
          self.stats.sleep_enabled.inc();
        } else {
          self.stats.sleep_disabled.inc();
        }
        true
      }
    });
  }

  pub fn register_opaque_entity_id(&self, opaque_entity_id: Option<&str>) {
    let opaque_entity_id = opaque_entity_id.map(str::to_string);
    *self.pending_entity_id.lock() = Some(PendingEntityIdUpdate::from_entity_id(
      opaque_entity_id.clone(),
    ));

    if let Err(e) = self
      .tx
      .try_send_control(async_log_buffer::LoggerControl::SetEntityId(
        opaque_entity_id.clone(),
      ))
    {
      log::debug!("failed to queue entity ID state update: {e:?}");
      return;
    }

    self.opaque_entity_updates.send_replace(opaque_entity_id);
  }

  #[must_use]
  pub fn current_opaque_entity_id(&self) -> Option<String> {
    self.opaque_entity_updates.borrow().clone()
  }

  #[must_use]
  pub fn is_tracing_active(&self) -> bool {
    self.is_tracing_active.load(Ordering::Relaxed)
  }

  pub fn log_session_replay_screen(&self, fields: AnnotatedLogFields, duration: time::Duration) {
    self.log_session_replay("Screen captured", fields, duration);
  }

  fn log_session_replay(
    &self,
    message: &str,
    mut fields: AnnotatedLogFields,
    duration: time::Duration,
  ) {
    fields.insert(
      LOG_FIELD_NAME_DURATION_MS.into(),
      AnnotatedLogField::new_ootb((duration.as_seconds_f64() * 1_000f64).to_string()),
    );

    self.log(
      log_level::INFO,
      LogType::REPLAY,
      message.into(),
      fields,
      [].into(),
      None,
      &CaptureSession::default(),
    );

    self
      .stats
      .session_replay_duration_histogram
      .observe(duration.as_seconds_f64());
  }

  pub fn log_sdk_start(&self, mut fields: AnnotatedLogFields, duration: time::Duration) {
    fields.extend([
      (
        LOG_FIELD_NAME_DURATION_MS.into(),
        AnnotatedLogField::new_ootb((duration.as_seconds_f64() * 1_000f64).to_string()),
      ),
      (
        "_sdk_version".into(),
        AnnotatedLogField::new_ootb(self.sdk_version.clone()),
      ),
      (
        "_session_strategy".into(),
        AnnotatedLogField::new_ootb(self.session_strategy.type_name()),
      ),
    ]);

    self.log(
      log_level::INFO,
      LogType::LIFECYCLE,
      "SDKConfigured".into(),
      fields,
      [].into(),
      None,
      &CaptureSession::default(),
    );
  }

  #[must_use]
  pub fn should_log_app_update(
    &self,
    app_version: String,
    app_version_extra: AppVersionExtra,
  ) -> bool {
    self
      .app_version_repo
      .has_changed(&AppVersion::new(app_version, app_version_extra))
  }

  pub fn log_app_update(
    &self,
    app_version: String,
    app_version_extra: AppVersionExtra,
    app_install_size_bytes: Option<u64>,
    mut fields: AnnotatedLogFields,
    duration: time::Duration,
  ) {
    let version = AppVersion::new(app_version, app_version_extra);

    let Some(previous_app_version) = self.app_version_repo.set(&version) else {
      return;
    };

    log::debug!("emitting app update event: {version:?}");

    fields.insert(
      LOG_FIELD_NAME_DURATION_MS.into(),
      AnnotatedLogField::new_ootb((duration.as_seconds_f64() * 1_000f64).to_string()),
    );
    if let Some(app_install_size_bytes) = app_install_size_bytes {
      fields.insert(
        "_app_install_size_bytes".into(),
        AnnotatedLogField::new_ootb(app_install_size_bytes.to_string()),
      );
    }
    fields.insert(
      "_previous_app_version".into(),
      AnnotatedLogField::new_ootb(previous_app_version.version.clone()),
    );
    if let Some(extra) = &previous_app_version.extra {
      match extra {
        AppVersionExtra::AppVersionCode(code) => {
          fields.insert(
            "_previous_app_version_code".into(),
            AnnotatedLogField::new_ootb(code.to_string()),
          );
        },
        AppVersionExtra::BuildNumber(build) => {
          fields.insert(
            "_previous_build_number".into(),
            AnnotatedLogField::new_ootb(build.clone()),
          );
        },
      }
    }

    self.log(
      log_level::INFO,
      LogType::LIFECYCLE,
      "AppUpdated".into(),
      fields,
      [].into(),
      None,
      &CaptureSession::default(),
    );
  }

  pub fn add_log_field(&self, key: String, value: LogFieldValue) {
    with_reentrancy_guard!(
      {
        let field_name = key.clone();
        let result = self
          .tx
          .try_send_control(async_log_buffer::LoggerControl::AddLogField(key, value));

        if let Err(e) = result {
          log::warn!("failed to add {field_name:?} log field: {e:?}");
        }
      },
      "failed to add {:?} log field, adding log fields from within a field provider is not allowed",
      key
    );
  }

  /// Adds or replaces an SDK-owned OOTB field on all subsequently processed logs.
  ///
  /// Unlike custom global fields, OOTB fields may use reserved names and take precedence over
  /// fields supplied by providers and individual log calls.
  ///
  /// This operation is non-blocking and best effort. It can be dropped when the bounded state
  /// update buffer is full, so callers must tolerate missed transient updates.
  pub fn update_ootb_log_field(&self, key: String, value: LogFieldValue) {
    with_reentrancy_guard!(
      {
        let field_name = key.clone();
        let result = self
          .tx
          .try_send_control(async_log_buffer::LoggerControl::UpdateOotbLogField(
            key, value,
          ));

        if let Err(e) = result {
          log::warn!("failed to update {field_name:?} OOTB log field: {e:?}");
        }
      },
      "failed to update {:?} OOTB log field, updating log fields from within a field provider is \
       not allowed",
      key
    );
  }

  pub fn remove_log_field(&self, field_name: &str) {
    with_reentrancy_guard!(
      {
        let result = self
          .tx
          .try_send_control(async_log_buffer::LoggerControl::RemoveLogField(
            field_name.to_string(),
          ));

        if let Err(e) = result {
          log::warn!("failed to remove {field_name:?} log field: {e:?}");
        }
      },
      "failed to remove {:?} log field, adding log fields from within a callback is not permitted",
      field_name
    );
  }

  pub fn set_feature_flag_exposure(&self, flag: String, variant: Option<String>) {
    with_reentrancy_guard!(
      {
        let result = self.tx.try_send_feature_flag_exposure(flag, variant);
        if let Err(e) = result {
          log::warn!("failed to set feature flag: {e:?}");
        }
      },
      "failed to set {:?} feature flag, setting flags from within a callback is not permitted",
      flag
    );
  }

  pub fn notify_memory_pressure(&self, level: MemoryPressureLevel) {
    with_reentrancy_guard!(
      {
        let result = self
          .tx
          .try_send_control(async_log_buffer::LoggerControl::SetMemoryPressureLevel { level });
        if let Err(e) = result {
          log::warn!("failed to notify memory pressure level: {e:?}");
        }
      },
      "failed to notify {:?} memory pressure level, calling from within a callback is not \
       permitted",
      level
    );
  }

  pub fn flush_state(&self, block: Block) {
    log::debug!("state flushing initiated");
    let result = self.tx.flush_state(block);
    self.stats.state_flushing_counters.record(&result);
  }

  /// Flush local SDK state, reporting admission failures and blocking completion errors.
  /// This does not wait for backend ingestion or indexing.
  pub fn flush_state_with_result(&self, block: Block) -> Result<(), FlushError> {
    log::debug!("state flushing initiated");
    let result = self.tx.flush_state_with_result(block);
    let admission = match &result {
      Err(FlushError::Admission(error)) => Err(error.clone()),
      _ => Ok(()),
    };
    self.stats.state_flushing_counters.record(&admission);
    result
  }

  pub fn session_id(&self) -> anyhow::Result<Arc<str>> {
    let is_allowed = LOGGER_GUARD.with(|cell| cell.try_borrow().is_ok());

    if is_allowed {
      self.session_strategy.session_id()
    } else {
      Err(anyhow::anyhow!(
        "operation not allowed from within a field provider"
      ))
    }
  }

  pub fn start_new_session(&self, session_id: Option<Arc<str>>) -> anyhow::Result<()> {
    let is_allowed = LOGGER_GUARD.with(|cell| cell.try_borrow().is_ok());

    if is_allowed {
      self.session_strategy.start_new_session(session_id)
    } else {
      Err(anyhow::anyhow!(
        "operation not allowed from within a field provider"
      ))
    }
  }

  #[must_use]
  pub fn device_id(&self) -> String {
    self.device.id()
  }
}

/// Initialization parameters that are required to start up the logger.
pub struct InitParams {
  pub sdk_directory: PathBuf,
  pub api_key: String,
  /// Canonical API endpoint authority in `scheme://host:port` form.
  pub target_domain: String,
  /// The session state and its single persistence worker.
  pub session: bd_session::StrategyWithWorker,

  pub store: Arc<bd_key_value::Store>,

  pub metadata_provider: Arc<dyn MetadataProvider + Send + Sync>,
  /// Initial OOTB log fields supplied by the platform at logger construction time.
  pub initial_ootb_fields: LogFields,
  /// Initial custom log fields supplied by the platform at logger construction time. These can be
  /// updated or removed through the logger field APIs after startup.
  pub initial_custom_fields: LogFields,
  pub resource_utilization_target: Box<dyn bd_resource_utilization::Target + Send + Sync>,
  pub session_replay_target: Box<dyn bd_session_replay::Target + Send + Sync>,
  pub events_listener_target: Box<dyn bd_events::ListenerTarget + Send + Sync>,

  pub device: Arc<bd_device::Device>,

  /// The platform network implementation to use. This provides the implementation of the transport
  /// used to talk to the backend.
  pub network: Box<dyn bd_api::PlatformNetworkManager<bd_runtime::runtime::ConfigLoader>>,

  // Static metadata used to identify the client when communicating with the backend.
  pub static_metadata: Arc<dyn Metadata + Send + Sync>,

  // Whether the logger should start in sleep mode. It can then be transitioned using the provided
  // transition APIs.
  pub start_in_sleep_mode: bool,
}

//
// StartupReplayEligibility
//

/// Platform-provided confidence about whether the previous run can have crash work that must be
/// replayed before current-process ingress.
///
/// `NoPriorCrash` is deliberately a positive assertion. Callers must use `Unknown` rather than
/// inferring it from the absence of a crash signal.
#[repr(i32)]
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum StartupReplayEligibility {
  /// The platform positively identified that the previous run had no crash to replay.
  NoPriorCrash      = 0,
  /// The platform identified a prior crash or other fatal termination.
  MayHavePriorCrash = 1,
  /// The platform could not determine how the previous run ended.
  #[default]
  Unknown           = 2,
}

impl StartupReplayEligibility {
  /// Decodes the stable platform bridge representation, treating unknown values conservatively.
  #[must_use]
  pub const fn from_i32(value: i32) -> Self {
    match value {
      0 => Self::NoPriorCrash,
      1 => Self::MayHavePriorCrash,
      _ => Self::Unknown,
    }
  }

  pub(crate) const fn label(self) -> &'static str {
    match self {
      Self::NoPriorCrash => "no_prior_crash",
      Self::MayHavePriorCrash => "may_have_prior_crash",
      Self::Unknown => "unknown",
    }
  }
}

pub struct ReportProcessingRequest {
  /// Session to use in reports
  pub session: ReportProcessingSession,
}

//
// TestHooks
//

pub trait TestHooks: Send + Sync {
  fn remote_streaming_action_processed(&self) {}

  fn remote_streaming_trigger_upload_completed(&self) {}

  /// The upload manager released this buffer's active-upload gate. Durable flush completion is
  /// reported separately, since the buffer worker and aggregate completion task finish separately.
  fn trigger_buffer_upload_completed(&self, _buffer_id: &str) {}

  /// Optional one-shot gate before an accounting sample, independent of the flush barrier.
  fn pause_buffer_checkpoint(&self) -> Option<oneshot::Receiver<()>> {
    None
  }

  /// A checkpoint request was sampled or skipped. `written` means the atomic write succeeded.
  fn buffer_checkpoint_finished(&self, _written: bool) {}

  fn buffer_routing_reply_sent(&self) {}

  fn workflow_attachment_upload_completed(&self, _artifact_id: uuid::Uuid) {}

  fn workflow_event_processed(&self) {}

  fn startup_stats_upload_completed(&self) {}

  fn startup_gate_ready(&self) {}

  fn startup_replay_gate_opened(&self) {}

  fn startup_replay_eligibility_initialized(&self, _eligibility: StartupReplayEligibility) {}
}

/// A single logger instance. This manages the lifetime of the logger and can be used to access
/// other components of the logger. Logging itself happens via the thread local logger, see
/// `write_log`.
pub struct Logger {
  // This is used to facilitate shutdown, the caller needs to be able to take over both the sender
  // and option. Since Logger is generally used as an Arc, it is not possible to get a mut
  // reference to it, so we use a Mutex to perform this internal mutation on shutdown.
  // This will be None if the logger is used in managed mode, as we expect something else to own
  // the `ComponentShutdownTrigger` that is used to initiate shutdown.
  shutdown_state: Mutex<Option<ComponentShutdownTrigger>>,

  runtime_loader: Arc<bd_runtime::runtime::ConfigLoader>,

  async_log_buffer_tx: async_log_buffer::Sender,
  report_processor_tx: Sender<ReportProcessingRequest>,

  session_strategy: Arc<bd_session::Strategy>,
  device: Arc<bd_device::Device>,
  sdk_version: String,

  store: Arc<bd_key_value::Store>,
  opaque_entity_updates: watch::Sender<Option<String>>,
  pending_entity_id: Arc<Mutex<Option<PendingEntityIdUpdate>>>,
  labels: Arc<LabelsState>,

  pub(crate) stats: Stats,

  stats_scope: Scope,

  sleep_mode_active: watch::Sender<bool>,
  is_tracing_active: Arc<AtomicBool>,

  sdk_status_tracker: bd_client_common::sdk_status::SdkStatusTracker,

  previous_memory_pressure_level: Arc<AtomicI8>,
  command_dispatcher: RegisteredCommandDispatcher,
}

impl Logger {
  pub(crate) fn new(
    shutdown_state: Option<ComponentShutdownTrigger>,
    runtime_loader: Arc<bd_runtime::runtime::ConfigLoader>,
    stats_scope: Scope,
    async_log_buffer_tx: async_log_buffer::Sender,
    report_processor_tx: Sender<ReportProcessingRequest>,
    session_strategy: Arc<bd_session::Strategy>,
    device: Arc<bd_device::Device>,
    sdk_version: &str,
    store: Arc<bd_key_value::Store>,
    opaque_entity_updates: watch::Sender<Option<String>>,
    pending_entity_id: Arc<Mutex<Option<PendingEntityIdUpdate>>>,
    labels: Arc<LabelsState>,
    sleep_mode_active: watch::Sender<bool>,
    is_tracing_active: Arc<AtomicBool>,
    sdk_status_tracker: bd_client_common::sdk_status::SdkStatusTracker,
    previous_memory_pressure_level: Arc<AtomicI8>,
    command_dispatcher: RegisteredCommandDispatcher,
  ) -> Self {
    let stats = Stats::new(&stats_scope);

    // record initial app open for this launch's logger
    stats.app_open.inc();

    Self {
      shutdown_state: Mutex::new(shutdown_state),
      session_strategy,
      device,
      sdk_version: sdk_version.to_string(),
      runtime_loader,
      async_log_buffer_tx,
      report_processor_tx,
      stats,
      stats_scope,
      store,
      opaque_entity_updates,
      pending_entity_id,
      labels,
      sleep_mode_active,
      is_tracing_active,
      sdk_status_tracker,
      previous_memory_pressure_level,
      command_dispatcher,
    }
  }

  /// Returns a point-in-time snapshot of the SDK's operational status.
  #[must_use]
  pub fn get_sdk_status(&self) -> bd_client_common::sdk_status::SdkStatus {
    self.sdk_status_tracker.get()
  }

  #[must_use]
  pub fn previous_memory_pressure_level(&self) -> MemoryPressureLevel {
    MemoryPressureLevel(self.previous_memory_pressure_level.load(Ordering::Relaxed))
  }

  /// Create the SDK and corresponding buffer directory if it doesn't already exist.
  pub(crate) fn initialize_buffer_directory(directory: &Path) -> anyhow::Result<PathBuf> {
    let buffer_directory = directory.join("buffers");

    if let Err(e) = std::fs::create_dir_all(&buffer_directory) {
      anyhow::bail!("failed to create sdk buffer(s) directory: {e:?}");
    }

    Ok(buffer_directory)
  }

  /// Handler for platform-level code to indicate that platform-specific
  /// processing is done and the artifacts are ready for dispatch and logging.
  /// The `session` parameter is used to determine which session ID is used for
  /// the logs, depending on whether the crash occurred in the current or prior
  /// session.
  pub fn process_crash_reports(&mut self, session: ReportProcessingSession) -> anyhow::Result<()> {
    Ok(
      self
        .report_processor_tx
        .try_send(ReportProcessingRequest { session })?,
    )
  }

  pub fn shutdown(&self, blocking: bool) {
    log::debug!("logger shutdown requested: blocking={blocking}");
    let Some(shutdown_trigger) = self.shutdown_state.lock().take() else {
      log::debug!("logger shutdown was already requested");
      return;
    };

    if blocking {
      log::debug!("logger shutdown waiting for runtime components");
      shutdown_trigger.shutdown_blocking();
      log::debug!("logger shutdown completed");
    } else {
      shutdown_trigger.initiate_shutdown();
    }
  }

  pub fn runtime_snapshot(&self) -> Arc<Snapshot> {
    self.runtime_loader.snapshot()
  }

  pub fn stats(&self) -> Scope {
    self.stats_scope.clone()
  }

  pub fn new_logger_handle(&self) -> LoggerHandle {
    LoggerHandle {
      tx: self.async_log_buffer_tx.clone(),
      session_strategy: self.session_strategy.clone(),
      device: self.device.clone(),
      sdk_version: self.sdk_version.clone(),
      app_version_repo: Repository::new(self.store.clone()),
      opaque_entity_updates: self.opaque_entity_updates.clone(),
      pending_entity_id: self.pending_entity_id.clone(),
      labels: self.labels.clone(),
      stats: self.stats.clone(),
      sleep_mode_active: self.sleep_mode_active.clone(),
      is_tracing_active: self.is_tracing_active.clone(),
      command_dispatcher: self.command_dispatcher.clone(),
    }
  }
}

/// Helper wrapper for passing both ends of a mpsc channel around.
pub struct ChannelPair<T> {
  pub tx: Sender<T>,
  pub rx: Receiver<T>,
}

impl<T> From<(Sender<T>, Receiver<T>)> for ChannelPair<T> {
  fn from(value: (Sender<T>, Receiver<T>)) -> Self {
    Self {
      tx: value.0,
      rx: value.1,
    }
  }
}
