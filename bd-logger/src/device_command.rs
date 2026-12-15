// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

//! Shared execution primitives for direct device commands and workflow command matchers.
//!
//! # Direct commands
//! Fresh server configuration admits an invocation through `DeviceCommandState`, which owns
//! live-SDK deduplication and update tracking. An admitted worker registers its session owner and
//! emits a span start and invokes the handler without a separate acknowledgement. Only a
//! prepared buffer dump waits for the backend's Accepted acknowledgement before uploading. The
//! span includes result uploading, but ends when the local terminal outcome is chosen,
//! before the final update acknowledgement. Reconnects and configuration replacement do not
//! restart or cancel admitted execution; cached configuration must not execute commands after
//! SDK restart.
//!
//! # Workflow commands
//! The engine parks a traversal behind a private completion token and asks
//! [`WorkflowCommandDispatcher`] to execute its selector. The logger emits the start span and
//! receives a candidate outcome, including durable attachment admission when applicable.
//! Completing the handler does not itself advance the workflow: the logging loop must accept
//! the token, replay its end span, and match the optional outcome predicate before the command
//! transition's configured actions run. Workflow attachments upload later, unlike direct results.
//!
//! # Cancellation boundaries
//! Session changes become effective when ordinary log/state ingress is processed, not when an
//! application thread resets the session strategy. [`DeviceCommandRegistry`] cancels unfinished
//! direct executions at that boundary; the engine invalidates pending workflow commands when it
//! observes the new session or resets their owning traversals. A normal terminal outcome already
//! accepted wins over later cancellation, including while its transport acknowledgement is pending.
//! Cancellation emits a failed ERROR end with an explicit reason, retaining the original span and
//! session. Command telemetry never moves the live logging or workflow session back to that owner.
//!
//! # Cancellation limits and teardown
//! Cancellation drops the executor future; native registered-handler bridges use that drop to
//! request cooperative cancellation. [`CommandExecutionPolicy`] also drops timed-out handler
//! futures, but reports an ordinary timeout failure rather than a session/reset cancellation.
//! Neither path rolls back native capture, flush, or upload work already handed off.
//! Span logging is best-effort: SDK teardown may leave a start without an end. On restart,
//! persisted pending workflow traversals are cancelled, not re-executed, while sibling progress is
//! retained.

#[cfg(test)]
#[path = "./device_command_test.rs"]
mod tests;

use crate::async_log_buffer::{LogAdmission, LoggerControl, Sender as LogSender};
use crate::workflow_attachment::AttachmentStoreHandle;
use anyhow::anyhow;
use bd_api::upload::{DeviceCommandState, TrackedDeviceCommandUpdate};
use bd_api::{DataUpload, TriggerUpload, TriggerUploadCompletion};
use bd_artifact_upload::UploadSource;
use bd_client_common::file_system::OwnedFile;
use bd_log_primitives::command_attachment::{AttachmentSource, LogAttachment};
use bd_log_primitives::{
  AnnotatedLogField,
  AnnotatedLogFields,
  DataValue,
  LogAttributesOverrides,
  LogFields,
  LogLine,
  SPAN_TYPE_END,
  SPAN_TYPE_START,
  log_level,
};
use bd_proto::protos::bdtail::bdtail_config::DeviceCommandRequest;
use bd_proto::protos::client::api::device_command_update::completed::{Attachment, attachment};
use bd_proto::protos::client::api::{
  DeviceCommandResultContext,
  DeviceCommandUpdate,
  device_command_update,
};
use bd_proto::protos::logging::payload::{Data, LogType};
use bd_proto::protos::workflow::workflow_command::{
  WellKnownCommandType,
  WorkflowCommandSelector,
  workflow_command_selector,
};
use bd_runtime::runtime::device_command::ExecutionTimeoutFlag;
use bd_runtime::runtime::{ConfigLoader, DurationWatch};
use bd_time::{TimeDurationExt, TimeProvider};
use bd_workflows::workflow::{
  COMMAND_OUTCOME_MESSAGE,
  COMMAND_START_MESSAGE,
  CommandArtifactMetadata,
  CommandCancellationReason,
  CommandOutcome,
  CommandSpan,
  WorkflowCommandCompletionToken,
  WorkflowCommandOutcome,
  WorkflowCommandRequest,
  command_details,
};
use futures_util::FutureExt;
use futures_util::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use protobuf::{Enum, Message};
use std::collections::HashMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use time::OffsetDateTime;
use tokio::sync::mpsc::Sender;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

const REGISTERED_COMMAND_ARTIFACT_TYPE_ID: &str = "device_command_attachment";
const MAX_FAILURE_MESSAGE_BYTES: usize = 4096;
// Mirror the server's total result-context budget when attaching optional dump accounting.
const MAX_BUFFER_DUMP_CONTEXT_BYTES: u64 = 32 * 1024;

//
// TestHooks
//

trait TestHooks: Send + Sync {
  fn admission_sleep_started(&self) {}

  fn admission_sleep_finished(&self) {}
}

//
// DeviceCommandDispatcher
//

/// Owns direct-command admission and execution tasks across configuration and mux lifetimes.
pub struct DeviceCommandDispatcher {
  senders: DeviceCommandSenders,
  trigger_upload_tx: Sender<TriggerUpload>,
  session_strategy: Arc<bd_session::Strategy>,
  artifact_client: Arc<dyn bd_artifact_upload::Client>,
  command_dispatcher: RegisteredCommandDispatcher,
  execution_policy: CommandExecutionPolicy,
  command_state: Arc<DeviceCommandState>,
  // At most one waiter for capacity, replaced by the next fresh configuration.
  admission_task: Arc<Mutex<Option<JoinHandle<()>>>>,
  test_hooks: Option<Arc<dyn TestHooks>>,
  // Execution belongs to the SDK, not to a configuration or mux stream. None fences a racing
  // admission task after Drop has begun; dropping a JoinHandle alone would detach execution.
  execution_tasks: Arc<Mutex<Option<Vec<JoinHandle<()>>>>>,
  time_provider: Arc<dyn TimeProvider>,
}

impl Drop for DeviceCommandDispatcher {
  fn drop(&mut self) {
    if let Some(task) = self.admission_task.lock().take() {
      task.abort();
    }
    if let Some(tasks) = self.execution_tasks.lock().take() {
      for task in tasks {
        task.abort();
      }
    }
  }
}

//
// DeviceCommandSenders
//

#[derive(Clone)]
struct DeviceCommandSenders {
  data_upload_tx: Sender<DataUpload>,
  log_sender: LogSender,
  command_state: Arc<DeviceCommandState>,
}

//
// DeviceCommandRegistry
//

/// Tracks direct executions at the logging layer's processed-session boundary, not at the
/// application thread's session-strategy reset. Weak entries do not keep SDK execution alive.
#[derive(Clone, Default)]
pub struct DeviceCommandRegistry {
  state: Arc<Mutex<DeviceCommandRegistryState>>,
}

#[derive(Default)]
struct DeviceCommandRegistryState {
  // Before the logger observes its first session, registration falls back to the strategy's ID.
  session_id: Option<Arc<str>>,
  executions: Vec<(Weak<DeviceCommandExecution>, oneshot::Sender<()>)>,
}

impl DeviceCommandRegistry {
  fn register(
    &self,
    mut execution: DeviceCommandExecution,
  ) -> (Arc<DeviceCommandExecution>, oneshot::Receiver<()>) {
    let mut state = self.state.lock();
    if let Some(session_id) = &state.session_id {
      // Registration and processed-session changes share this lock. A task starting after the
      // boundary cannot register an old owner captured earlier from the session strategy.
      execution.session_id = Ok(session_id.clone());
    }
    state.executions.retain(|(execution, _)| {
      execution
        .upgrade()
        .is_some_and(|execution| execution.is_running())
    });
    let execution = Arc::new(execution);
    let (cancel_tx, cancel_rx) = oneshot::channel();
    state
      .executions
      .push((Arc::downgrade(&execution), cancel_tx));
    (execution, cancel_rx)
  }

  /// Called only for a session observed by the logging layer, never directly by a strategy reset.
  pub(crate) fn update_session(&self, session_id: &Arc<str>) {
    let mut state = self.state.lock();
    if state.session_id.as_ref() == Some(session_id) {
      return;
    }
    state.session_id = Some(session_id.clone());
    let mut cancelled = Vec::new();
    for (weak, cancel_tx) in std::mem::take(&mut state.executions) {
      let Some(execution) = weak.upgrade() else {
        continue;
      };
      if execution
        .session_id
        .as_ref()
        .is_ok_and(|owner| owner == session_id)
      {
        state.executions.push((weak, cancel_tx));
      } else if execution.cancel() {
        cancelled.push(cancel_tx);
      }
    }
    drop(state);
    // The terminal decision is already made. Wake workers outside the registry lock; they drop
    // platform work and emit the canceled end only after their start log has been submitted.
    for cancel_tx in cancelled {
      let _ = cancel_tx.send(());
    }
  }
}

//
// DeviceCommandExecution
//

#[derive(PartialEq, Eq)]
enum DeviceCommandStatus {
  /// Includes Accepted-ACK, execution, and result-upload waits, all of which can be cancelled.
  Running,
  /// The local terminal outcome won, independently of end-log admission or final acknowledgement.
  Finished,
  /// The registry reserved cancellation; the worker still owns dropping work and emitting the end.
  Cancelled,
}

struct DeviceCommandExecution {
  senders: DeviceCommandSenders,
  span: CommandSpan,
  session_id: anyhow::Result<Arc<str>>,
  time_provider: Arc<dyn TimeProvider>,
  status: Mutex<DeviceCommandStatus>,
  // Cancellation uses the sequence after the last update handed to the API, even if not yet ACKed.
  last_update_sequence: AtomicU64,
}

impl DeviceCommandExecution {
  fn is_running(&self) -> bool {
    *self.status.lock() == DeviceCommandStatus::Running
  }

  fn is_cancelled(&self) -> bool {
    *self.status.lock() == DeviceCommandStatus::Cancelled
  }

  fn cancel(&self) -> bool {
    let mut status = self.status.lock();
    if *status != DeviceCommandStatus::Running {
      return false;
    }
    *status = DeviceCommandStatus::Cancelled;
    true
  }

  fn emit(&self, log: LogLine) {
    let result = match &self.session_id {
      Ok(session_id) => self.senders.log_sender.try_send_log(
        log,
        LogAdmission::Command {
          session_id: session_id.clone(),
          cancelled: self.is_cancelled(),
        },
      ),
      Err(error) => {
        log::debug!("failed to capture device command span session: {error}");
        return;
      },
    };
    if let Err(error) = result {
      log::debug!("failed to admit device command span log: {error}");
    }
  }

  fn start(&self, now: OffsetDateTime) {
    self.emit(LogLine {
      log_level: log_level::INFO,
      log_type: LogType::SPAN,
      message: COMMAND_START_MESSAGE.into(),
      fields: self
        .span
        .fields(SPAN_TYPE_START, now)
        .into_iter()
        .map(|(key, value)| (key, AnnotatedLogField::new_ootb(value)))
        .collect(),
      matching_fields: AnnotatedLogFields::default(),
      command_attachment: None,
      attributes_overrides: Some(LogAttributesOverrides::OccurredAt(now)),
      capture_session: None,
    });
  }

  /// Reserves a normal terminal end before transport submission. Accepted updates have no end log
  /// and leave the terminal state unchanged; duplicate or cancelled terminal attempts return false.
  fn finish(
    &self,
    update: &DeviceCommandUpdate,
    artifact_metadata: Option<CommandArtifactMetadata>,
  ) -> bool {
    let Some(log) = device_command_outcome_log(
      update,
      artifact_metadata,
      &self.span,
      self.time_provider.now(),
    ) else {
      return true;
    };
    {
      // Only this direct execution's terminal outcome competes with processed-session
      // cancellation. Workflow completions are serialized entirely by the logging loop.
      let mut status = self.status.lock();
      if *status != DeviceCommandStatus::Running {
        return false;
      }
      *status = DeviceCommandStatus::Finished;
    }
    self.emit(log);
    true
  }

  // Called once by the worker after the registry wins cancellation and the work future is dropped.
  // Keeping emission here preserves start/end order even if reset raced initial registration.
  fn cancellation_update(&self, command_id: &str) -> DeviceCommandUpdate {
    let reason = CommandCancellationReason::SessionChanged;
    if let Ok(session_id) = &self.session_id {
      let log = reason.into_log(session_id.to_string(), self.time_provider.now(), &self.span);
      self.emit(LogLine {
        log_level: log.log_level,
        log_type: log.log_type,
        message: log.message,
        fields: log
          .fields
          .into_iter()
          .map(|(key, value)| (key, AnnotatedLogField::new_ootb(value)))
          .collect(),
        matching_fields: AnnotatedLogFields::default(),
        command_attachment: None,
        attributes_overrides: Some(LogAttributesOverrides::OccurredAt(log.occurred_at)),
        capture_session: None,
      });
    }
    log::debug!("device command {command_id} cancelled because its session ended");
    failed_device_command_update(
      command_id,
      self.last_update_sequence.load(Ordering::Relaxed) + 1,
      CommandError::Other(reason.message().to_string()),
    )
  }
}

impl DeviceCommandDispatcher {
  pub fn new(
    data_upload_tx: Sender<DataUpload>,
    log_sender: LogSender,
    trigger_upload_tx: Sender<TriggerUpload>,
    session_strategy: Arc<bd_session::Strategy>,
    artifact_client: Arc<dyn bd_artifact_upload::Client>,
    command_dispatcher: RegisteredCommandDispatcher,
    execution_policy: CommandExecutionPolicy,
    command_state: Arc<DeviceCommandState>,
    time_provider: Arc<dyn TimeProvider>,
  ) -> Self {
    Self {
      senders: DeviceCommandSenders {
        data_upload_tx,
        log_sender,
        command_state: command_state.clone(),
      },
      trigger_upload_tx,
      session_strategy,
      artifact_client,
      command_dispatcher,
      execution_policy,
      command_state,
      admission_task: Arc::default(),
      test_hooks: None,
      execution_tasks: Arc::new(Mutex::new(Some(vec![]))),
      time_provider,
    }
  }

  /// Applies only a fresh server dispatch, never a cached configuration. Replacing the deferred
  /// candidates does not cancel admitted execution or release its deduplication tombstone.
  pub fn dispatch_configuration(&self, commands: Vec<DeviceCommandRequest>) {
    let mut admission_task = self.admission_task.lock();
    if let Some(task) = admission_task.take() {
      task.abort();
    }
    let mut deferred = vec![];
    let mut deferred_bytes = 0;
    for command in commands {
      if self.command_state.admit(&command) {
        // Claim the ID before spawning, so reconnects and repeated configurations cannot start
        // a second handler while this execution is awaiting its Accepted ACK or doing work.
        Self::spawn_execution(&self.execution_tasks, self.execution(command));
      } else if self.command_state.admission_retry_delay(&command).is_some()
        && deferred.len() < 64
        && deferred_bytes + command.compute_size() <= 4 * 1024 * 1024
      {
        // Only capacity rejection is retryable. Bound both retained candidates and payload bytes;
        // the handler future stays unpolled until the registry grants admission.
        deferred_bytes += command.compute_size();
        let execution = self.execution(command.clone());
        deferred.push((command, execution));
      }
    }
    if deferred.is_empty() {
      return;
    }
    let command_state = self.command_state.clone();
    let execution_tasks = self.execution_tasks.clone();
    let test_hooks = self.test_hooks.clone();
    let current_admission = self.admission_task.clone();
    // Configuration processing must return without waiting for tombstone expiry. One owned task
    // waits for all deferred candidates, rather than spawning a timer per rejected command.
    *admission_task = Some(tokio::spawn(async move {
      while let Some(delay) = deferred
        .iter()
        .filter_map(|(command, _)| command_state.admission_retry_delay(command))
        .min()
      {
        log::debug!(
          "device command admission deferred for {delay:?}; pending={}",
          deferred.len()
        );
        let sleep = tokio::time::sleep(delay);
        if let Some(hooks) = &test_hooks {
          hooks.admission_sleep_started();
        }
        sleep.await;
        if let Some(hooks) = &test_hooks {
          hooks.admission_sleep_finished();
        }
        // Abort is cooperative. Serialize the whole admission pass with replacement/teardown,
        // and reject an old task that was already running when its handle was replaced.
        let current_admission = current_admission.lock();
        if current_admission
          .as_ref()
          .is_none_or(|task| task.id() != tokio::task::id())
        {
          return;
        }
        let pending = std::mem::take(&mut deferred);
        for (command, execution) in pending {
          if command_state.admit(&command) {
            Self::spawn_execution(&execution_tasks, execution);
          } else if command_state.admission_retry_delay(&command).is_some() {
            deferred.push((command, execution));
          }
        }
      }
    }));
  }

  fn spawn_execution(
    tasks: &Mutex<Option<Vec<JoinHandle<()>>>>,
    execution: BoxFuture<'static, ()>,
  ) {
    let mut tasks = tasks.lock();
    // Serialize starting execution with SDK teardown. An aborted admission task may already be
    // running on another worker; it must not detach a new handler after Drop drains this list.
    if let Some(tasks) = tasks.as_mut() {
      tasks.retain(|task| !task.is_finished());
      tasks.push(tokio::spawn(execution));
    }
  }

  fn execution(&self, command: DeviceCommandRequest) -> BoxFuture<'static, ()> {
    // Capture dependencies, not the dispatcher itself: SDK destruction must be able to reach
    // Drop and abort these tasks, including handlers waiting for an ACK on a disconnected mux.
    let command_id = command.command_id.to_string();
    let senders = self.senders.clone();
    let trigger_upload_tx = self.trigger_upload_tx.clone();
    let session_strategy = self.session_strategy.clone();
    let artifact_client = self.artifact_client.clone();
    let command_dispatcher = self.command_dispatcher.clone();
    let execution_policy = self.execution_policy.clone();
    let time_provider = self.time_provider.clone();
    Box::pin(async move {
      let started_at = time_provider.now();
      let (execution, cancel_rx) =
        senders
          .log_sender
          .device_commands()
          .register(DeviceCommandExecution {
            senders: senders.clone(),
            span: CommandSpan {
              id: command_id.clone(),
              started_at: Some(started_at),
              command_details: Some(command_details(command.command_selector.as_ref())),
            },
            session_id: session_strategy.session_id(),
            time_provider,
            status: Mutex::new(DeviceCommandStatus::Running),
            last_update_sequence: AtomicU64::new(0),
          });
      execution.start(started_at);
      let mut work = Box::pin(execute_device_command(
        command,
        execution.clone(),
        trigger_upload_tx,
        artifact_client,
        command_dispatcher,
        execution_policy,
      ));
      let result = {
        // A closed sender is not cancellation: pruning a finished registry entry also closes it.
        // Only an explicit signal may interrupt work, including a pending Accepted-ACK wait.
        tokio::select! {
          biased;
          Ok(()) = cancel_rx => Ok(()),
          result = &mut work => result,
        }
      };
      // Drop the handler/adapter before emitting cancellation or waiting on its backend update.
      // This requests platform cancellation without waiting for cooperative platform work to stop.
      drop(work);
      if let Err(error) = result {
        // Delivery can fail after a terminal end was already emitted. finish then does nothing,
        // rather than replacing that outcome or producing a second end.
        execution.finish(
          &failed_device_command_update(&command_id, 1, CommandError::Other(error.to_string())),
          None,
        );
        log::debug!("device command {command_id} execution stopped: {error}");
      }
      if execution.is_cancelled() {
        let update = execution.cancellation_update(&command_id);
        if let Err(error) = submit_device_command_update(&execution, update).await {
          log::debug!("failed to submit cancelled device command {command_id}: {error}");
        }
      }
    })
  }
}

/// An invocation of an application-defined command.
#[derive(Debug, Clone)]
pub struct CommandInvocation {
  /// Present only when the command was directly dispatched to the device.
  pub command_id: Option<Uuid>,
  pub registered_command_id: String,
  pub arguments: HashMap<String, Data>,
  pub session_id: String,
}

/// A locally produced command attachment.
#[derive(Debug)]
pub struct CommandAttachment {
  pub source: UploadSource,
  pub content_type: Option<String>,
}

/// The reason a command failed. Its display message is reported separately from app context.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CommandError {
  /// The execution deadline expired. Platform work may finish after its Rust future is cancelled.
  #[error("command timed out")]
  Timeout,
  #[error("command unknown")]
  CommandUnknown,
  /// Returned by the platform when its command concurrency limit is reached.
  #[error("max command concurrency reached")]
  MaxCommandConcurrency,
  /// Returned by the platform when another invocation of the same command is still active.
  #[error("command already executing")]
  AlreadyExecuting,
  /// Returned by the platform when it cannot parse an invocation's arguments.
  #[error("{0}")]
  InvalidArguments(String),
  #[error("{0}")]
  HandlerFailed(String),
  #[error("{0}")]
  Other(String),
}

impl CommandError {
  fn into_message(self) -> String {
    match self {
      Self::InvalidArguments(message) | Self::HandlerFailed(message) | Self::Other(message) => {
        message
      },
      Self::Timeout
      | Self::CommandUnknown
      | Self::MaxCommandConcurrency
      | Self::AlreadyExecuting => self.to_string(),
    }
  }
}

/// The terminal outcome of an application-defined command.
///
/// The SDK reserves `_result`, `_duration_ms`, and the prefixes `_command_`,
/// `_workflow_command_`, and `_span_` in command outcome logs.
#[derive(Debug)]
pub enum CommandResult {
  Completed {
    fields: LogFields,
    attachment: Option<CommandAttachment>,
  },
  /// A successful handler selected a built-in to run before completing this invocation.
  /// The SDK supplies the command's numeric type and already-defaulted arguments.
  BuiltinAttachment {
    fields: LogFields,
    command_type: i32,
    arguments: HashMap<String, Data>,
  },
  Failed {
    error: CommandError,
    /// Application context, separate from the failure message. The server rejects direct results
    /// with invalid context.
    fields: LogFields,
  },
}

//
// CommandResultGuard
//

/// Owns a native result until the executor consumes it, including while queued in a channel.
pub struct CommandResultGuard(Option<CommandResult>);

impl CommandResultGuard {
  #[must_use]
  pub fn new(result: CommandResult) -> Self {
    Self(Some(result))
  }

  #[must_use]
  pub fn into_inner(mut self) -> CommandResult {
    self.0.take().unwrap_or_else(|| CommandResult::Failed {
      error: CommandError::Other("command result already consumed".into()),
      fields: LogFields::default(),
    })
  }
}

impl Drop for CommandResultGuard {
  fn drop(&mut self) {
    if let Some(result) = &self.0 {
      drop(handed_over_file(result));
    }
  }
}

/// Handles an opaque command selected by its registered command ID.
/// Direct and workflow invocations have a runtime-configurable execution timeout, defaulting to
/// five seconds. Handlers must yield to allow deadlines and cancellation to be observed.
/// The future can be dropped on timeout, session cancellation, workflow invalidation, or teardown;
/// native bridges request platform cancellation, but already-started external effects may continue.
#[async_trait::async_trait]
pub trait RegisteredCommandHandler: Send + Sync {
  async fn execute(&self, invocation: CommandInvocation) -> CommandResult;
}

/// Bounds handler/capture execution, not Accepted-ACK, attachment, or terminal-delivery waits.
#[derive(Clone)]
pub struct CommandExecutionPolicy {
  timeout: DurationWatch<ExecutionTimeoutFlag>,
}

impl CommandExecutionPolicy {
  pub(crate) fn new(runtime: &ConfigLoader) -> Self {
    Self {
      timeout: runtime.register_duration_watch(),
    }
  }

  async fn execute<F, T>(&self, command: &str, execution: F) -> Result<T, CommandError>
  where
    F: Future<Output = Result<T, CommandError>>,
  {
    let timeout = *self.timeout.read();
    self.execute_within(command, timeout, execution).await
  }

  async fn execute_within<F, T>(
    &self,
    command: &str,
    timeout: time::Duration,
    execution: F,
  ) -> Result<T, CommandError>
  where
    F: Future<Output = Result<T, CommandError>>,
  {
    if timeout.is_zero() {
      return Err(CommandError::Timeout);
    }
    log::debug!("command {command} execution started with timeout {timeout}");
    match timeout
      .timeout(AssertUnwindSafe(execution).catch_unwind())
      .await
    {
      Ok(Ok(result)) => result,
      Ok(Err(_)) => Err(CommandError::Other("command handler panicked".into())),
      Err(_) => {
        log::debug!("command {command} execution timed out after {timeout}");
        Err(CommandError::Timeout)
      },
    }
  }

  async fn execute_registered(
    &self,
    handler: Arc<dyn RegisteredCommandHandler>,
    invocation: CommandInvocation,
    timeout: Option<time::Duration>,
  ) -> CommandResult {
    let registered_command_id = invocation.registered_command_id.clone();
    let execution = async move { Ok(handler.execute(invocation).await) };
    let result = match timeout {
      Some(timeout) => {
        self
          .execute_within(&registered_command_id, timeout, execution)
          .await
      },
      None => self.execute(&registered_command_id, execution).await,
    };
    match result {
      Ok(result) => result,
      Err(error) => CommandResult::Failed {
        error,
        fields: LogFields::default(),
      },
    }
  }
}

//
// CommandId
//

#[derive(Debug, Eq, Hash, PartialEq)]
enum CommandId {
  Registered(String),
  Builtin(i32),
}

/// Registry of handler definitions, not live invocations. Lookup clones the handler, so replacing
/// or unregistering a definition does not revoke work that already obtained it.
#[derive(Clone, Default)]
pub struct RegisteredCommandDispatcher {
  commands: Arc<RwLock<HashMap<CommandId, PlatformCommand>>>,
}

//
// CommandRegistration
//

/// A platform handler for an app-defined command or an SDK-owned numeric built-in.
pub enum CommandRegistration {
  Registered(String, Arc<dyn RegisteredCommandHandler>),
  Builtin {
    command_type: i32,
    key: String,
    artifact_type_id: String,
    timeout: Option<time::Duration>,
    handler: Arc<dyn RegisteredCommandHandler>,
  },
}

impl RegisteredCommandDispatcher {
  pub fn register(&self, registration: CommandRegistration) -> anyhow::Result<()> {
    let (id, command) = match registration {
      CommandRegistration::Registered(key, handler) => (
        CommandId::Registered(key.clone()),
        PlatformCommand {
          key,
          artifact_type_id: REGISTERED_COMMAND_ARTIFACT_TYPE_ID.into(),
          timeout: None,
          handler,
        },
      ),
      CommandRegistration::Builtin {
        command_type,
        key,
        artifact_type_id,
        timeout,
        handler,
      } => {
        if command_type <= 0
          || command_type == WellKnownCommandType::DUMP_DEVICE_BUFFER as i32
          || key.is_empty()
          || artifact_type_id.is_empty()
          || timeout.is_some_and(|timeout| !timeout.is_positive())
        {
          anyhow::bail!("invalid platform built-in registration");
        }
        (
          CommandId::Builtin(command_type),
          PlatformCommand {
            key,
            artifact_type_id,
            timeout,
            handler,
          },
        )
      },
    };
    log::debug!("registered platform command {id:?}: {}", command.key);
    let previous = self.commands.write().insert(id, command);
    drop(previous);
    Ok(())
  }

  fn resolve(
    &self,
    selector: &workflow_command_selector::Command_selector,
  ) -> Option<PlatformCommand> {
    let id = match selector {
      workflow_command_selector::Command_selector::RegisteredCommand(command) => {
        CommandId::Registered(command.registered_command_id.clone())
      },
      workflow_command_selector::Command_selector::BuiltinCommand(command) => {
        CommandId::Builtin(command.type_.value())
      },
    };
    self.commands.read().get(&id).cloned()
  }

  async fn resolve_builtin_attachment(
    &self,
    result: CommandResult,
    invocation: CommandInvocation,
    execution_policy: &CommandExecutionPolicy,
  ) -> CommandResult {
    let CommandResult::BuiltinAttachment {
      fields,
      command_type,
      arguments,
    } = result
    else {
      return result;
    };

    if command_type == WellKnownCommandType::DUMP_DEVICE_BUFFER.value() {
      return CommandResult::Failed {
        error: CommandError::Other(
          "Dump Buffer is only supported for direct device commands".into(),
        ),
        fields,
      };
    }
    let command = self
      .commands
      .read()
      .get(&CommandId::Builtin(command_type))
      .cloned();
    let Some(command) = command else {
      return CommandResult::Failed {
        error: CommandError::CommandUnknown,
        fields,
      };
    };

    log::debug!(
      "command {} selected built-in {}",
      invocation.registered_command_id,
      command.key
    );
    let result = execution_policy
      .execute_registered(
        command.handler,
        CommandInvocation {
          registered_command_id: command.key,
          arguments,
          ..invocation
        },
        command.timeout,
      )
      .await;
    match result {
      CommandResult::Completed {
        fields: mut builtin_fields,
        attachment,
      } => {
        builtin_fields.extend(fields);
        CommandResult::Completed {
          fields: builtin_fields,
          attachment,
        }
      },
      CommandResult::Failed {
        error,
        fields: mut builtin_fields,
      } => {
        builtin_fields.extend(fields);
        CommandResult::Failed {
          error,
          fields: builtin_fields,
        }
      },
      CommandResult::BuiltinAttachment { .. } => CommandResult::Failed {
        error: CommandError::Other("a built-in cannot return another built-in attachment".into()),
        fields,
      },
    }
  }

  pub fn unregister(&self, registered_command_id: &str) -> bool {
    let removed_handler = self
      .commands
      .write()
      .remove(&CommandId::Registered(registered_command_id.into()));
    let removed = removed_handler.is_some();
    drop(removed_handler);
    if removed {
      log::debug!("unregistered command handler: {registered_command_id}");
    }
    removed
  }
}

/// A candidate result, not authority to advance a traversal. Its token may have been invalidated
/// while execution, attachment admission, or delivery to the logging loop was in progress.
pub struct WorkflowCommandCompletion {
  pub token: WorkflowCommandCompletionToken,
  pub outcome: WorkflowCommandOutcome,
}

/// Runs selectors independently of workflow evaluation. The engine owns terminal decisions and
/// span identity; removing a dispatch token closes its sender and drops unfinished executor work.
#[derive(Clone)]
pub struct WorkflowCommandDispatcher {
  executor: WorkflowCommandExecutor,
  completion_tx: Sender<WorkflowCommandCompletion>,
  executions: Arc<Mutex<HashMap<WorkflowCommandCompletionToken, watch::Sender<()>>>>,
}

#[derive(Clone)]
struct WorkflowCommandExecutor {
  command_dispatcher: RegisteredCommandDispatcher,
  execution_policy: CommandExecutionPolicy,
  attachment_store: AttachmentStoreHandle,
}

impl WorkflowCommandDispatcher {
  pub fn new(
    command_dispatcher: RegisteredCommandDispatcher,
    execution_policy: CommandExecutionPolicy,
    completion_tx: Sender<WorkflowCommandCompletion>,
    attachment_store: AttachmentStoreHandle,
  ) -> Self {
    Self {
      executor: WorkflowCommandExecutor {
        command_dispatcher,
        execution_policy,
        attachment_store,
      },
      completion_tx,
      executions: Arc::default(),
    }
  }

  pub fn dispatch(&self, request: &WorkflowCommandRequest) {
    let token = request.completion_token();
    let completion_tx = self.completion_tx.clone();
    let command_selector = request.command_selector.clone();
    let dispatcher = self.executor.clone();
    let attachment_store = self.executor.attachment_store.clone();
    let session_id = request.session_id.clone();
    let (cancel_tx, mut cancel_rx) = watch::channel(());
    // Publish cancellation ownership before spawning so a reset can stop even an unpolled task.
    self.executions.lock().insert(token.clone(), cancel_tx);

    tokio::task::spawn(async move {
      let cancellation = async move {
        let _ = cancel_rx.changed().await;
        // Engine invalidation already records the authoritative end and reason, including
        // SessionChanged. This fallback result is stale once that token has been removed.
        CommandCancellationReason::WorkflowReset
      };
      let outcome = tokio::select! {
        biased;
        reason = cancellation => WorkflowCommandOutcome::Cancelled { reason },
        outcome = dispatcher.execute(command_selector, session_id) => outcome,
      };
      if let Err(error) = completion_tx
        .send(WorkflowCommandCompletion { token, outcome })
        .await
      {
        // Until the logging loop consumes the candidate, it owns no persistent log reference.
        // If delivery fails, release admission here; stale delivered candidates are released there.
        if let WorkflowCommandOutcome::SucceededWithAttachment { artifact_id, .. } = error.0.outcome
        {
          match attachment_store.get().await {
            Ok(store) => {
              if let Err(error) = store.release(artifact_id).await {
                log::warn!("failed to release undelivered workflow attachment: {error}");
              }
            },
            Err(error) => log::warn!("workflow attachment store unavailable for release: {error}"),
          }
        }
        log::debug!("workflow command completion receiver dropped");
      }
    });
  }

  /// Releases the task's ownership slot. Also used after normal completion acceptance; removing
  /// the slot is not itself authority to emit a cancellation end or change the engine's decision.
  pub fn cancel(&self, token: &WorkflowCommandCompletionToken) {
    self.executions.lock().remove(token);
  }
}

impl WorkflowCommandExecutor {
  async fn execute(
    &self,
    command_selector: WorkflowCommandSelector,
    session_id: String,
  ) -> WorkflowCommandOutcome {
    let arguments = command_selector.arguments;
    if let Some(command) = command_selector
      .command_selector
      .as_ref()
      .and_then(|selector| self.command_dispatcher.resolve(selector))
    {
      return self
        .execute_platform_command(command, arguments, session_id)
        .await;
    }
    workflow_command_failure(CommandError::CommandUnknown)
  }

  /// Runs a command through the handler the platform registered for it. Workflow attachments are
  /// copied into the attachment store, so a file the handler handed over is deleted afterwards.
  async fn execute_platform_command(
    &self,
    platform_command: PlatformCommand,
    arguments: HashMap<String, Data>,
    session_id: String,
  ) -> WorkflowCommandOutcome {
    let invocation = CommandInvocation {
      command_id: None,
      registered_command_id: platform_command.key,
      arguments: HashMap::new(),
      session_id,
    };
    let result = self
      .execution_policy
      .execute_registered(
        platform_command.handler,
        CommandInvocation {
          arguments,
          ..invocation.clone()
        },
        platform_command.timeout,
      )
      .await;
    let result = self
      .command_dispatcher
      .resolve_builtin_attachment(result, invocation, &self.execution_policy)
      .await;
    // The guard deletes the handler's file when it drops: after the store has taken its copy,
    // or at once if this future is cancelled during admission. The unlink is synchronous, so no
    // cancellable await sits between an admitted attachment and the outcome that references it.
    // TODO: Move normal unlink off-thread together with a cancellation-safe admitted-outcome
    // handoff. Adding an await here alone could abandon an admitted attachment without its outcome.
    let _handed_over = handed_over_file(&result);
    workflow_command_outcome(result, &self.attachment_store).await
  }
}

/// A command the platform executes through a [`RegisteredCommandHandler`]: one the app
/// registered, or a numeric built-in registered by the SDK's platform layer.
#[derive(Clone)]
struct PlatformCommand {
  key: String,
  /// The artifact type the backend expects the attachment under.
  artifact_type_id: String,
  timeout: Option<time::Duration>,
  handler: Arc<dyn RegisteredCommandHandler>,
}

/// A file a handler handed to the SDK with its result. The SDK deletes it once it is no longer
/// needed: workflow admission copies the payload, then this guard deletes the original.
/// Direct uploads instead transfer ownership to the uploader at enqueue. A relative path is left
/// alone: each consumer resolves it against its own root.
fn handed_over_file(result: &CommandResult) -> Option<OwnedFile> {
  match result {
    CommandResult::Completed {
      attachment: Some(attachment),
      ..
    } => attachment.source.owned_file(),
    _ => None,
  }
}

fn workflow_command_failure(error: CommandError) -> WorkflowCommandOutcome {
  WorkflowCommandOutcome::Failed {
    message: Some(error.into_message()),
    fields: LogFields::default(),
  }
}

// A successful workflow result owns a durable local admission, not an uploaded artifact. The
// logger must either persist an outcome reference or release it if replay/token validation fails.
// Cancellation during admission is handled by the store's owned transaction/handoff protocol.
async fn workflow_command_outcome(
  result: CommandResult,
  attachment_store: &AttachmentStoreHandle,
) -> WorkflowCommandOutcome {
  match result {
    CommandResult::Completed { fields, attachment } => {
      if let Some(attachment) = attachment {
        let store = match attachment_store.get().await {
          Ok(store) => store,
          Err(error) => {
            let message = format!("workflow attachment store unavailable: {error}");
            log::warn!("{message}");
            return WorkflowCommandOutcome::Failed {
              message: Some(message),
              fields,
            };
          },
        };
        let admitted = match store
          .admit(attachment.source, attachment.content_type)
          .await
        {
          Ok(admitted) => admitted,
          Err(error) => {
            let message = format!("workflow attachment admission failed: {error}");
            log::warn!("{message}");
            return WorkflowCommandOutcome::Failed {
              message: Some(message),
              fields,
            };
          },
        };
        return WorkflowCommandOutcome::SucceededWithAttachment {
          message: None,
          fields,
          artifact_id: admitted.id,
          artifact_metadata: admitted.artifact_metadata,
        };
      }
      WorkflowCommandOutcome::Succeeded {
        message: None,
        fields,
      }
    },
    CommandResult::Failed { error, fields } => WorkflowCommandOutcome::Failed {
      message: Some(error.into_message()),
      fields,
    },
    CommandResult::BuiltinAttachment { fields, .. } => WorkflowCommandOutcome::Failed {
      message: Some("unresolved built-in attachment".into()),
      fields,
    },
  }
}

async fn execute_device_command(
  command: DeviceCommandRequest,
  senders: Arc<DeviceCommandExecution>,
  trigger_upload_tx: Sender<TriggerUpload>,
  artifact_client: Arc<dyn bd_artifact_upload::Client>,
  command_dispatcher: RegisteredCommandDispatcher,
  execution_policy: CommandExecutionPolicy,
) -> anyhow::Result<()> {
  let command_id = command.command_id.to_string();
  let selector = command.command_selector.into_option().unwrap_or_default();
  let arguments = selector.arguments;
  if let Some(platform_command) = selector
    .command_selector
    .as_ref()
    .and_then(|selector| command_dispatcher.resolve(selector))
  {
    return execute_platform_device_command(
      command_id,
      platform_command,
      arguments,
      senders,
      (artifact_client, trigger_upload_tx),
      execution_policy,
      &command_dispatcher,
    )
    .await;
  }
  match selector.command_selector {
    Some(workflow_command_selector::Command_selector::BuiltinCommand(command)) => {
      match command.type_.enum_value() {
        Ok(WellKnownCommandType::DUMP_DEVICE_BUFFER) if arguments.is_empty() => {
          execute_buffer_dump_device_command(
            command_id,
            senders,
            trigger_upload_tx,
            LogFields::default(),
          )
          .await
        },
        Ok(WellKnownCommandType::DUMP_DEVICE_BUFFER) => {
          send_device_command_update(
            &senders,
            failed_device_command_update(
              &command_id,
              1,
              CommandError::InvalidArguments("Dump Buffer does not take arguments".into()),
            ),
          )
          .await
        },
        _ => {
          send_device_command_update(
            &senders,
            failed_device_command_update(&command_id, 1, CommandError::CommandUnknown),
          )
          .await
        },
      }
    },
    _ => {
      send_device_command_update(
        &senders,
        failed_device_command_update(&command_id, 1, CommandError::CommandUnknown),
      )
      .await
    },
  }
}

async fn execute_buffer_dump_device_command(
  command_id: String,
  senders: Arc<DeviceCommandExecution>,
  trigger_upload_tx: Sender<TriggerUpload>,
  mut fields: LogFields,
) -> anyhow::Result<()> {
  let session_id = match &senders.session_id {
    Ok(session_id) => session_id.to_string(),
    Err(error) => {
      send_device_command_update(
        &senders,
        failed_device_command_update_with_fields(
          &command_id,
          1,
          CommandError::Other(error.to_string()),
          fields,
        ),
      )
      .await?;
      return Ok(());
    },
  };
  let (reply, routing_rx) = tokio::sync::oneshot::channel();
  let routed = if senders
    .senders
    .log_sender
    .try_send_control(LoggerControl::InspectBufferRouting { reply })
    .is_ok()
  {
    tokio::time::timeout(std::time::Duration::from_millis(50), routing_rx)
      .await
      .ok()
      .and_then(Result::ok)
  } else {
    None
  };
  let (trigger_upload, admission_rx, completion_rx) =
    TriggerUpload::new_device_command_with_completion(Vec::new(), command_id.clone(), session_id);
  // Preparation discovers the result size without authorizing upload. start_upload_tx is released
  // only after Accepted is ACKed, so cancellation during that wait cannot start the prepared dump.
  if trigger_upload_tx.send(trigger_upload).await.is_err() {
    send_device_command_update(
      &senders,
      failed_device_command_update_with_fields(
        &command_id,
        1,
        CommandError::Other("trigger upload manager is unavailable".into()),
        fields,
      ),
    )
    .await?;
    return Ok(());
  }

  let Ok(mut admission) = admission_rx.await else {
    send_device_command_update(
      &senders,
      failed_device_command_update_with_fields(
        &command_id,
        1,
        CommandError::Other("buffer dump upload could not be prepared".into()),
        fields,
      ),
    )
    .await?;
    return Ok(());
  };
  if let Some(routed) = routed
    && routed.config.strong_count() != 0
  {
    for (instance, summary) in &mut admission.buffer_summaries {
      if routed.trigger_buffer_instances.contains(instance) {
        summary.redirected_to_continuous_upload = Some(true);
      }
    }
  }
  send_device_command_update(
    &senders,
    DeviceCommandUpdate {
      command_id: command_id.clone(),
      update_sequence_number: 1,
      update_type: Some(device_command_update::Update_type::Accepted(
        device_command_update::Accepted {
          total_result_bytes: Some(admission.total_result_bytes),
          ..Default::default()
        },
      )),
      ..Default::default()
    },
  )
  .await?;
  if admission.start_upload_tx.send(()).is_err() {
    return send_device_command_update(
      &senders,
      failed_device_command_update_with_fields(
        &command_id,
        2,
        CommandError::Other("buffer dump upload admission was interrupted".into()),
        fields,
      ),
    )
    .await;
  }

  let update = match completion_rx.await {
    Ok(TriggerUploadCompletion::Completed {
      uploaded_log_count,
      output_truncated,
    }) => {
      fields.insert(
        "uploaded_log_count".into(),
        DataValue::U64(uploaded_log_count),
      );
      let mut context = device_command_context(fields);
      context.buffer_dump_summaries = admission
        .buffer_summaries
        .into_iter()
        .map(|(_, summary)| summary)
        .collect();
      if context.compute_size() > MAX_BUFFER_DUMP_CONTEXT_BYTES {
        context.buffer_dump_summaries.clear();
      }
      completed_device_command_update(
        &command_id,
        2,
        output_truncated,
        Some(context),
        log_batches_attachment(admission.total_result_bytes),
      )
    },
    Ok(TriggerUploadCompletion::Failed) => failed_device_command_update_with_fields(
      &command_id,
      2,
      CommandError::Other("buffer dump upload failed".into()),
      fields,
    ),
    Err(_) => failed_device_command_update_with_fields(
      &command_id,
      2,
      CommandError::Other("buffer dump upload did not complete".into()),
      fields,
    ),
  };
  send_device_command_update(&senders, update).await
}

async fn execute_platform_device_command(
  command_id: String,
  platform_command: PlatformCommand,
  arguments: HashMap<String, Data>,
  senders: Arc<DeviceCommandExecution>,
  upload_clients: (Arc<dyn bd_artifact_upload::Client>, Sender<TriggerUpload>),
  execution_policy: CommandExecutionPolicy,
  command_dispatcher: &RegisteredCommandDispatcher,
) -> anyhow::Result<()> {
  let (artifact_client, trigger_upload_tx) = upload_clients;
  let Ok(command_id_uuid) = Uuid::parse_str(&command_id) else {
    send_device_command_update(
      &senders,
      failed_device_command_update(
        &command_id,
        1,
        CommandError::Other("invalid device command id".into()),
      ),
    )
    .await?;
    return Ok(());
  };

  let session_id = match &senders.session_id {
    Ok(session_id) => session_id.to_string(),
    Err(error) => {
      send_device_command_update(
        &senders,
        failed_device_command_update(&command_id, 1, CommandError::Other(error.to_string())),
      )
      .await?;
      return Ok(());
    },
  };
  let invocation = CommandInvocation {
    command_id: Some(command_id_uuid),
    registered_command_id: platform_command.key,
    arguments: HashMap::new(),
    session_id: session_id.clone(),
  };
  let result = execution_policy
    .execute_registered(
      platform_command.handler,
      CommandInvocation {
        arguments,
        ..invocation.clone()
      },
      platform_command.timeout,
    )
    .await;
  let result = match result {
    CommandResult::BuiltinAttachment {
      fields,
      command_type,
      arguments,
    } if command_type == WellKnownCommandType::DUMP_DEVICE_BUFFER.value() => {
      if !arguments.is_empty() {
        return send_device_command_update(
          &senders,
          failed_device_command_update_with_fields(
            &command_id,
            1,
            CommandError::InvalidArguments("Dump Buffer does not take arguments".into()),
            fields,
          ),
        )
        .await;
      }
      return execute_buffer_dump_device_command(command_id, senders, trigger_upload_tx, fields)
        .await;
    },
    result => result,
  };
  let result = command_dispatcher
    .resolve_builtin_attachment(result, invocation, &execution_policy)
    .await;

  let mut artifact_metadata = None;
  let update = match result {
    CommandResult::Completed { fields, attachment } => {
      let attachment = match attachment {
        Some(attachment) => {
          match stage_device_command_attachment(
            attachment,
            &platform_command.artifact_type_id,
            &command_id,
            &session_id,
            artifact_client,
          )
          .await
          {
            Ok((artifact_id, metadata)) => {
              artifact_metadata = Some(metadata);
              artifact_attachment(artifact_id)
            },
            Err(error) => {
              return send_device_command_update(
                &senders,
                failed_device_command_update(
                  &command_id,
                  1,
                  CommandError::Other(error.to_string()),
                ),
              )
              .await;
            },
          }
        },
        None => no_attachment(),
      };
      completed_device_command_update(
        &command_id,
        1,
        false,
        Some(device_command_context(fields)),
        attachment,
      )
    },
    CommandResult::Failed { error, fields } => {
      failed_device_command_update_with_fields(&command_id, 1, error, fields)
    },
    CommandResult::BuiltinAttachment { fields, .. } => failed_device_command_update_with_fields(
      &command_id,
      1,
      CommandError::Other("unresolved built-in attachment".into()),
      fields,
    ),
  };
  send_device_command_update_with_artifact(&senders, update, artifact_metadata).await
}

// Direct success requires both durable staging and upload acknowledgement, so its terminal update
// can advertise a ready artifact. Dropping these waits does not retract uploader-owned work.
async fn stage_device_command_attachment(
  attachment: CommandAttachment,
  type_id: &str,
  command_id: &str,
  session_id: &str,
  artifact_client: Arc<dyn bd_artifact_upload::Client>,
) -> anyhow::Result<(Uuid, CommandArtifactMetadata)> {
  let content_type = attachment.content_type.clone();
  let (persisted_tx, persisted_rx) = oneshot::channel();
  let (completion_tx, completion_rx) = oneshot::channel();
  let artifact_id = artifact_client.enqueue_command_upload(
    attachment.source,
    type_id.to_string(),
    None,
    session_id.to_string(),
    command_id.to_string(),
    attachment.content_type,
    Some(persisted_tx),
    Some(completion_tx),
  )?;
  let size_bytes = match persisted_rx.await {
    Ok(Ok(size_bytes)) => size_bytes,
    Ok(Err(error)) => return Err(error.into()),
    Err(_) => {
      return Err(anyhow!(
        "device command attachment persistence was interrupted"
      ));
    },
  };
  let metadata = CommandArtifactMetadata::new(content_type, size_bytes);
  match completion_rx.await {
    Ok(Ok(())) => Ok((artifact_id, metadata)),
    Ok(Err(error)) => Err(anyhow!(error)),
    Err(_) => Err(anyhow!("device command attachment upload was interrupted")),
  }
}

// Callers finish any declared artifact/log-batch upload before constructing Completed. Backend
// validation checks the declaration against durable results; final update delivery is separate.
fn completed_device_command_update(
  command_id: &str,
  update_sequence_number: u64,
  output_truncated: bool,
  context: Option<DeviceCommandResultContext>,
  attachment: Attachment,
) -> DeviceCommandUpdate {
  DeviceCommandUpdate {
    command_id: command_id.to_string(),
    update_sequence_number,
    update_type: Some(device_command_update::Update_type::Completed(
      device_command_update::Completed {
        output_truncated,
        context: context.into(),
        attachment: Some(attachment).into(),
        ..Default::default()
      },
    )),
    ..Default::default()
  }
}

fn no_attachment() -> Attachment {
  Attachment {
    attachment_type: Some(attachment::Attachment_type::None(
      attachment::None::default(),
    )),
    ..Default::default()
  }
}

fn artifact_attachment(artifact_id: Uuid) -> Attachment {
  Attachment {
    attachment_type: Some(attachment::Attachment_type::Artifact(
      attachment::Artifact {
        artifact_id: artifact_id.to_string(),
        ..Default::default()
      },
    )),
    ..Default::default()
  }
}

fn log_batches_attachment(total_result_bytes: u64) -> Attachment {
  Attachment {
    attachment_type: Some(attachment::Attachment_type::LogBatches(
      attachment::LogBatches {
        total_result_bytes,
        ..Default::default()
      },
    )),
    ..Default::default()
  }
}

fn device_command_context(fields: LogFields) -> DeviceCommandResultContext {
  DeviceCommandResultContext {
    fields: fields
      .into_iter()
      .map(|(key, value)| (key.into_owned(), value.into_proto()))
      .collect(),
    ..Default::default()
  }
}

fn failed_device_command_update(
  command_id: &str,
  update_sequence_number: u64,
  error: CommandError,
) -> DeviceCommandUpdate {
  failed_device_command_update_with_fields(
    command_id,
    update_sequence_number,
    error,
    LogFields::default(),
  )
}

fn failed_device_command_update_with_fields(
  command_id: &str,
  update_sequence_number: u64,
  error: CommandError,
  fields: LogFields,
) -> DeviceCommandUpdate {
  let mut message = error.into_message();
  message.truncate(message.floor_char_boundary(MAX_FAILURE_MESSAGE_BYTES));
  DeviceCommandUpdate {
    command_id: command_id.to_string(),
    update_sequence_number,
    update_type: Some(device_command_update::Update_type::Failed(
      device_command_update::Failed {
        context: (!fields.is_empty())
          .then(|| device_command_context(fields))
          .into(),
        failure_message: Some(message),
        ..Default::default()
      },
    )),
    ..Default::default()
  }
}

// Only terminal updates produce an end span; Accepted is protocol progress, not another span log.
// CommandOutcome sanitizes handler fields before inserting the SDK's result and attachment data.
fn device_command_outcome_log(
  update: &DeviceCommandUpdate,
  artifact_metadata: Option<CommandArtifactMetadata>,
  span: &CommandSpan,
  now: OffsetDateTime,
) -> Option<LogLine> {
  let (succeeded, context, artifact_id, message) = match update.update_type.as_ref()? {
    device_command_update::Update_type::Completed(completed) => {
      let artifact_id = match completed
        .attachment
        .as_ref()
        .and_then(|attachment| attachment.attachment_type.as_ref())
      {
        Some(attachment::Attachment_type::Artifact(artifact)) => {
          Uuid::parse_str(&artifact.artifact_id).ok()
        },
        _ => None,
      };
      (true, completed.context.as_ref(), artifact_id, None)
    },
    device_command_update::Update_type::Failed(failed) => (
      false,
      failed.context.as_ref(),
      None,
      failed.failure_message.clone(),
    ),
    device_command_update::Update_type::Accepted(_) => return None,
  };
  let fields: LogFields = context
    .into_iter()
    .flat_map(|context| &context.fields)
    .filter_map(|(key, value)| {
      DataValue::from_proto(value.clone()).map(|value| (key.clone().into(), value))
    })
    .collect();
  let (log_level, mut fields, command_attachment) = CommandOutcome {
    succeeded,
    message,
    fields,
    attachment: artifact_id
      .zip(artifact_metadata)
      .map(|(artifact_id, metadata)| LogAttachment {
        artifact_id: artifact_id.to_string(),
        content_type: metadata.content_type,
        size_bytes: metadata.size_bytes,
        source: AttachmentSource::DIRECT_COMMAND,
      }),
  }
  .into_log_parts();
  fields.extend(span.fields(SPAN_TYPE_END, now));
  Some(LogLine {
    log_level,
    log_type: LogType::SPAN,
    message: COMMAND_OUTCOME_MESSAGE.into(),
    fields: fields
      .into_iter()
      .map(|(key, value)| (key, AnnotatedLogField::new_ootb(value)))
      .collect(),
    matching_fields: AnnotatedLogFields::default(),
    command_attachment: command_attachment.map(Box::new),
    attributes_overrides: Some(LogAttributesOverrides::OccurredAt(now)),
    capture_session: None,
  })
}

async fn send_device_command_update(
  execution: &DeviceCommandExecution,
  update: DeviceCommandUpdate,
) -> anyhow::Result<()> {
  send_device_command_update_with_artifact(execution, update, None).await
}

async fn send_device_command_update_with_artifact(
  execution: &DeviceCommandExecution,
  update: DeviceCommandUpdate,
  artifact_metadata: Option<CommandArtifactMetadata>,
) -> anyhow::Result<()> {
  // Choose the local terminal outcome before awaiting its ACK. A later session boundary or
  // transport error must not replace an already chosen result with a second terminal end.
  if !execution.finish(&update, artifact_metadata) {
    anyhow::bail!("device command already has a terminal outcome");
  }
  submit_device_command_update(execution, update).await
}

// Transport only: an ACK failure does not reopen terminal arbitration or retry the handler.
// The fixed local retention deadline bounds submission/ACK waits; execution has its separate
// policy.
async fn submit_device_command_update(
  execution: &DeviceCommandExecution,
  update: DeviceCommandUpdate,
) -> anyhow::Result<()> {
  let senders = &execution.senders;
  // TODO: Consider scrubbing direct command result context before upload; it bypasses log
  // scrubbing.
  let (update, response_rx) = TrackedDeviceCommandUpdate::new(update.command_id.clone(), update);
  let deadline = senders
    .command_state
    .deadline(&update.payload.command_id)
    .ok_or_else(|| anyhow!("command delivery deadline elapsed before update submission"))?;
  if deadline <= Instant::now() {
    anyhow::bail!("command delivery deadline elapsed before update submission");
  }
  let update = update.with_deadline(deadline);
  // Include channel backpressure in the same budget as the ACK wait. Reconstructing a deadline
  // here would extend retention across updates or after a reconnect.
  tokio::time::timeout_at(deadline, async {
    let permit = senders
      .data_upload_tx
      .reserve()
      .await
      .map_err(|_| anyhow!("device command update channel closed"))?;
    let update = update.with_byte_budget(&senders.command_state).await?;
    execution
      .last_update_sequence
      .store(update.payload.update_sequence_number, Ordering::Relaxed);
    permit.send(DataUpload::DeviceCommandUpdate(update));
    response_rx
      .await
      .map_err(|_| anyhow!("device command update was not acknowledged"))
  })
  .await
  .map_err(|_| anyhow!("command delivery deadline elapsed while submitting update"))?
}
