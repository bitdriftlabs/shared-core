// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::setup::Setup;
use crate::logger::{Block, CaptureSession};
use crate::test::setup::SetupOptions;
use crate::{
  AnnotatedLogField,
  AppVersionExtra,
  CommandAttachment,
  CommandError,
  CommandInvocation,
  CommandRegistration,
  CommandResult,
  DataValue,
  InitParams,
  LogAttributesOverrides,
  LogMessage,
  RegisteredCommandHandler,
  log_level,
  wait_for,
};
use action_flush_buffers::Streaming as FlushStreaming;
use action_flush_buffers::streaming::{TerminationCriterion, termination_criterion};
use assert_matches::assert_matches;
use bd_api::{Metadata, Platform};
use bd_client_common::payload_conversion::{IntoRequest as _, RuntimeConfigurationUpdateAck};
use bd_client_common::safe_file_cache::load_cache_retry_count_from_file;
use bd_error_reporter::reporter::UnexpectedErrorHandler;
use bd_log_matcher::builder::{and, feature_flag_equals, field_equals, message_equals};
use bd_log_metadata::LogFields;
use bd_log_primitives::command_attachment::AttachmentSource;
use bd_log_primitives::{
  AnnotatedLogFields,
  COMMAND_OUTCOME_MESSAGE,
  COMMAND_START_MESSAGE,
  LOG_FIELD_NAME_COMMAND_DETAILS,
  LOG_FIELD_NAME_COMMAND_MESSAGE,
  LOG_FIELD_NAME_DURATION_MS,
  LOG_FIELD_NAME_RESULT,
  LOG_FIELD_NAME_SPAN_ID,
  LOG_FIELD_NAME_SPAN_NAME,
  LOG_FIELD_NAME_SPAN_TYPE,
  SPAN_NAME_DEVICE_COMMAND,
  SPAN_RESULT_FAILURE,
  SPAN_RESULT_SUCCESS,
  SPAN_TYPE_END,
  SPAN_TYPE_START,
};
use bd_noop_network::NoopNetwork;
use bd_proto::protos::bdtail::bdtail_config::{
  BdTailConfigurations,
  BdTailStream,
  DeviceCommandRequest,
};
use bd_proto::protos::client::api::api_response::Response_type;
use bd_proto::protos::client::api::configuration_update::{StateOfTheWorld, Update_type};
use bd_proto::protos::client::api::debug_data_request::WorkflowTransitionDebugData;
use bd_proto::protos::client::api::log_upload_intent_request::Intent_type;
use bd_proto::protos::client::api::{
  ApiResponse,
  ArtifactPayloadEncoding,
  BufferDumpSummary,
  ClientStateUpdate,
  ConfigurationUpdateAck,
  DebugDataRequest,
  DeviceCommandUpdate,
  HandshakeResponse,
  UploadArtifactRequest,
  client_state_update,
  debug_data_request,
  device_command_update,
};
use bd_proto::protos::config::v1::config::buffer_config::Type;
use bd_proto::protos::config::v1::config::log_matcher::{
  BaseLogMatcher,
  Match_type,
  base_log_matcher,
};
use bd_proto::protos::config::v1::config::{
  BufferConfig,
  BufferConfigList,
  LogMatcher as BufferLogMatcher,
};
use bd_proto::protos::filter::filter::Filter;
use bd_proto::protos::logging::payload::data::Data_type;
use bd_proto::protos::logging::payload::log::CompressedContents;
use bd_proto::protos::logging::payload::{Data, LogType};
use bd_proto::protos::workflow::workflow::workflow::action::action_flush_buffers;
use bd_proto::protos::workflow::workflow::workflow::rule::Rule_type;
use bd_proto::protos::workflow::workflow::workflow::{MatchRunCommand, Rule};
use bd_proto::protos::workflow::workflow_command::{
  WellKnownCommandType,
  WorkflowCommandSelector,
  workflow_command_selector,
};
use bd_runtime::runtime::FeatureFlag;
use bd_runtime::runtime::log_upload::MinLogCompressionSize;
use bd_session::test::no_timeout;
use bd_session::{Strategy, configuration};
use bd_stats_common::{Counter as _, labels};
use bd_test_helpers::config_helper::{
  self,
  BufferConfigBuilder,
  ConfigurationUpdateParts,
  configuration_update,
  configuration_update_from_parts,
  default_buffer_config,
  invalid_configuration,
  make_buffer_matcher_matching_everything,
  make_buffer_matcher_matching_everything_except_internal_logs,
  make_buffer_matcher_matching_resource_logs,
  make_configuration_update_with_workflow_flushing_buffer_on_anything,
  make_workflow_config_flushing_buffer,
  match_message,
};
use bd_test_helpers::filter::macros::regex_match_and_substitute_field;
use bd_test_helpers::filter::scrub_rule;
use bd_test_helpers::metadata::EmptyMetadata;
use bd_test_helpers::metadata_provider::LogMetadata;
use bd_test_helpers::resource_utilization::EmptyTarget;
use bd_test_helpers::runtime::{ValueKind, make_update};
use bd_test_helpers::session::in_memory_store;
use bd_test_helpers::stats::StatsRequestHelper;
use bd_test_helpers::test_api_server::StreamAction;
use bd_test_helpers::test_api_server::log_upload::WrappedLog;
use bd_test_helpers::workflow::macros::rule;
use bd_test_helpers::workflow::{
  TestFieldRef,
  TestFieldType,
  WorkflowBuilder,
  extract_log_body_tag,
  extract_metric_tag,
  extract_metric_value,
  make_emit_counter_action,
  make_emit_histogram_action,
  make_flush_buffers_action,
  make_generate_log_action_proto,
  make_save_field_extraction,
  make_save_timestamp_extraction,
  make_start_tracing_action,
  make_state_change_rule,
  metric_tag,
  metric_value,
  state,
};
use bd_test_helpers::{RecordingErrorReporter, field_value, set_field};
use bd_time::test::TestTicker;
use bd_time::{OffsetDateTimeExt, TestTimeProvider, TimestampExt as _};
use debug_data_request::workflow_transition_debug_data::Transition_type;
use debug_data_request::{WorkflowDebugData, WorkflowStateDebugData};
use flate2::write::ZlibDecoder;
use parking_lot::{Mutex, ReentrantMutex};
use pretty_assertions::assert_eq;
use protobuf::{EnumOrUnknown, Message};
use std::collections::{HashMap, VecDeque};
use std::io::Write;
use std::ops::Add;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};
use time::OffsetDateTime;
use time::ext::{NumericalDuration, NumericalStdDuration};
use time::macros::datetime;

struct LockingSessionCallbacks {
  app_lock: Arc<ReentrantMutex<()>>,
  call_count: AtomicUsize,
}

struct TestDeviceCommandHandler {
  result: Mutex<Option<CommandResult>>,
}

struct CountingDeviceCommandHandler {
  calls: AtomicUsize,
}

struct ArgumentCapturingDeviceCommandHandler {
  arguments: Mutex<Vec<HashMap<String, Data>>>,
  invoked_tx: mpsc::Sender<()>,
}

struct BlockingDeviceCommandHandler {
  started_tx: mpsc::Sender<()>,
  continue_rx: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

struct TestScreenshotTarget {
  results: Mutex<VecDeque<Result<Vec<u8>, String>>>,
}

#[async_trait::async_trait]
impl RegisteredCommandHandler for TestDeviceCommandHandler {
  async fn execute(&self, _invocation: CommandInvocation) -> CommandResult {
    self
      .result
      .lock()
      .take()
      .expect("custom device command handler invoked more than once")
  }
}

#[async_trait::async_trait]
impl RegisteredCommandHandler for CountingDeviceCommandHandler {
  async fn execute(&self, _invocation: CommandInvocation) -> CommandResult {
    self.calls.fetch_add(1, Ordering::SeqCst);
    CommandResult::Completed {
      fields: LogFields::default(),
      attachment: None,
    }
  }
}

#[async_trait::async_trait]
impl RegisteredCommandHandler for ArgumentCapturingDeviceCommandHandler {
  async fn execute(&self, invocation: CommandInvocation) -> CommandResult {
    self.arguments.lock().push(invocation.arguments);
    let _ = self.invoked_tx.send(());
    CommandResult::Completed {
      fields: LogFields::default(),
      attachment: None,
    }
  }
}

#[async_trait::async_trait]
impl RegisteredCommandHandler for BlockingDeviceCommandHandler {
  async fn execute(&self, _invocation: CommandInvocation) -> CommandResult {
    let continue_rx = self.continue_rx.lock().take().unwrap();
    self.started_tx.send(()).unwrap();
    continue_rx.await.unwrap();
    CommandResult::Completed {
      fields: LogFields::default(),
      attachment: None,
    }
  }
}

#[async_trait::async_trait]
impl RegisteredCommandHandler for TestScreenshotTarget {
  async fn execute(&self, _invocation: CommandInvocation) -> CommandResult {
    match self
      .results
      .lock()
      .pop_front()
      .expect("screenshot target invoked more than expected")
    {
      Ok(bytes) => CommandResult::Completed {
        fields: LogFields::default(),
        attachment: Some(CommandAttachment {
          source: bd_artifact_upload::UploadSource::Bytes(bytes),
          content_type: Some("image/jpeg".into()),
        }),
      },
      Err(message) => CommandResult::Failed {
        error: CommandError::HandlerFailed(message),
        fields: LogFields::default(),
      },
    }
  }
}

impl LockingSessionCallbacks {
  fn new(app_lock: Arc<ReentrantMutex<()>>) -> Self {
    Self {
      app_lock,
      call_count: AtomicUsize::new(0),
    }
  }
}

impl configuration::Callbacks for LockingSessionCallbacks {
  fn session_id_changed(&self, _session_id: &str) {
    let _guard = self.app_lock.lock();
    self.call_count.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn sleep_mode() {
  let mut setup = Setup::new_with_options(SetupOptions {
    start_in_sleep_mode: true,
    ..Default::default()
  });

  setup.logger_handle.transition_sleep_mode(false);
  setup.restart_stream(false);

  setup.logger_handle.transition_sleep_mode(true);
  setup.restart_stream(true);

  setup.flush_and_upload_stats();
  let stat_upload = StatsRequestHelper::new(setup.server.next_stat_upload().unwrap());
  assert_eq!(
    stat_upload.get_counter("sleep:transitions", labels! { "state" => "enabled" }),
    Some(1),
  );
  assert_eq!(
    stat_upload.get_counter("sleep:transitions", labels! { "state" => "disabled" }),
    Some(1),
  );
}

#[test]
fn attributes_accessors() {
  let setup = Setup::new();

  assert_eq!(36, setup.logger_handle.session_id().unwrap().len());
  assert_eq!(36, setup.logger_handle.device_id().len());
}

#[test]
fn session_id_runs_configuration_callback_on_calling_thread() {
  let sdk_directory = Arc::new(tempfile::TempDir::with_prefix("sdk").unwrap());
  let app_lock = Arc::new(ReentrantMutex::new(()));
  let callbacks = Arc::new(LockingSessionCallbacks::new(app_lock.clone()));
  let session_strategy = Strategy::configuration(
    sdk_directory.path(),
    None,
    None,
    callbacks.clone(),
    Arc::new(TestTimeProvider::new(OffsetDateTime::now_utc())),
  );

  let setup = Setup::new_with_options(SetupOptions {
    sdk_directory,
    session_strategy: Some(session_strategy),
    ..Default::default()
  });

  let _guard = app_lock.lock();
  let session_id = setup.logger_handle.session_id().unwrap();

  assert_eq!(36, session_id.len());
  assert_eq!(1, callbacks.call_count.load(Ordering::SeqCst));
}

#[test]
fn logger_shutdown_flushes_session_persistence() {
  let sdk_directory = Arc::new(tempfile::TempDir::with_prefix("sdk").unwrap());
  let session = no_timeout(sdk_directory.path());
  let session_strategy = session.strategy();
  let setup = Setup::new_with_options(SetupOptions {
    sdk_directory: sdk_directory.clone(),
    session_strategy: Some(session),
    ..Default::default()
  });

  let session_id = session_strategy.session_id().unwrap();
  setup.logger.shutdown(true);

  let restarted = no_timeout(sdk_directory.path()).strategy();
  assert_eq!(Some(session_id), restarted.previous_process_session_id());
}

#[test]
fn start_new_session_runs_configuration_callback_on_calling_thread() {
  let sdk_directory = tempfile::TempDir::with_prefix("sdk").unwrap();
  let app_lock = Arc::new(ReentrantMutex::new(()));
  let callbacks = Arc::new(LockingSessionCallbacks::new(app_lock.clone()));
  let session = Strategy::configuration(
    sdk_directory.path(),
    None,
    None,
    callbacks.clone(),
    Arc::new(TestTimeProvider::new(OffsetDateTime::now_utc())),
  );

  let mut init_params = crate::test::setup::create_minimal_init_params(sdk_directory.path());
  init_params.session = session;

  let logger = crate::LoggerBuilder::new(init_params)
    .build_dedicated_thread()
    .unwrap()
    .0;
  let logger_handle = logger.new_logger_handle();

  let initial_session_id = logger_handle.session_id().unwrap();
  let callback_count_before = callbacks.call_count.load(Ordering::SeqCst);

  let _guard = app_lock.lock();
  logger_handle.start_new_session(None).unwrap();

  assert_eq!(
    callback_count_before + 1,
    callbacks.call_count.load(Ordering::SeqCst)
  );
  let next_session_id = logger_handle.session_id().unwrap();
  assert_ne!(initial_session_id, next_session_id);

  logger.shutdown(true);
}

#[test]
fn session_id_runs_inactivity_configuration_callback_on_calling_thread() {
  let sdk_directory = Arc::new(tempfile::TempDir::with_prefix("sdk").unwrap());
  let time_provider = Arc::new(TestTimeProvider::new(OffsetDateTime::now_utc()));
  let app_lock = Arc::new(ReentrantMutex::new(()));
  let callbacks = Arc::new(LockingSessionCallbacks::new(app_lock.clone()));
  let session_strategy = Strategy::configuration(
    sdk_directory.path(),
    None,
    Some(30.seconds()),
    callbacks.clone(),
    time_provider.clone(),
  );

  let setup = Setup::new_with_options(SetupOptions {
    sdk_directory,
    time_provider: Some(time_provider),
    session_strategy: Some(session_strategy),
    ..Default::default()
  });

  let _guard = app_lock.lock();
  let session_id = setup.logger_handle.session_id().unwrap();

  assert_eq!(36, session_id.len());
  assert_eq!(1, callbacks.call_count.load(Ordering::SeqCst));
}

#[test]
fn logger_api() {
  // Test basic handshaking which is handled by Setup.
  let mut setup = Setup::new();
  let nack = setup.send_configuration_update(
    make_configuration_update_with_workflow_flushing_buffer_on_anything(
      "default",
      Type::CONTINUOUS,
    ),
  );

  assert!(nack.is_none());

  // Verify that the buffer is written to the right location.
  assert!(setup.sdk_directory.path().join("buffers/default").exists());
}

#[test]
fn log_upload() {
  let mut setup = Setup::new();
  setup.send_configuration_update(
    make_configuration_update_with_workflow_flushing_buffer_on_anything(
      "default",
      Type::CONTINUOUS,
    ),
  );

  // TODO(snowp): Either figure out how to use test time or make the
  // intervals configurable so we can avoid having to log a full batch.
  for _ in 0 .. 10 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "some log".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    uuid::Uuid::parse_str(log_upload.upload_uuid()).unwrap();
    assert_eq!(log_upload.logs().len(), 10);

    assert_eq!(log_upload.logs()[0].message(), "some log");
  });
}

#[test]
fn log_upload_with_compression() {
  let mut setup = Setup::new();
  setup.send_configuration_update(
    make_configuration_update_with_workflow_flushing_buffer_on_anything(
      "default",
      Type::CONTINUOUS,
    ),
  );
  let mut runtime_values = Setup::get_default_runtime_values();
  runtime_values.push((MinLogCompressionSize::path(), ValueKind::Int(4096)));

  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::SendRuntime(make_update(
      runtime_values,
      "version".to_string(),
    )));
  let (_, response) = setup.server.blocking_next_runtime_ack();
  assert!(response.nack.is_none());

  for i in 0 .. 10 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "some log".into(),
      AnnotatedLogFields::from([(
        "super_long".into(),
        AnnotatedLogField::new_custom("A".repeat((i + 1) * 1024)),
      )]),
      [].into(),
      None,
    );
  }

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    uuid::Uuid::parse_str(log_upload.upload_uuid()).unwrap();
    assert_eq!(log_upload.logs().len(), 10);

    // With the 4KiB limit we expect the first three logs to be inline an the rest compressed.
    for i in 0.. 10 {
      if i < 3 {
        assert_eq!(log_upload.logs()[i].message(), "some log");
        assert_eq!(log_upload.logs()[i].field("super_long"), "A".repeat((i + 1) * 1024));
      } else {
        assert!(!log_upload.logs()[i].has_message());
        assert!(!log_upload.logs()[i].has_field("super_long"));

        let decoded = Vec::new();
        let mut decoder = ZlibDecoder::new(decoded);
        decoder.write_all(log_upload.logs()[i].compressed_contents()).unwrap();
        let decoded = decoder.finish().unwrap();
        let compressed_contents = CompressedContents::parse_from_bytes(&decoded).unwrap();
        assert_eq!(compressed_contents.message.string_data(), "some log");
        assert_eq!(compressed_contents.fields[0].key, "super_long");
        assert_eq!(
          compressed_contents.fields[0].value().string_data(),
          "A".repeat((i + 1) * 1024)
        );
      }
    }
  });
}

#[test]
fn explicit_session_capture() {
  let mut setup = Setup::new();
  assert!(
    setup
      .send_configuration_update(config_helper::configuration_update_from_parts(
        "",
        ConfigurationUpdateParts {
          buffer_config: vec![
            default_buffer_config(
              Type::CONTINUOUS,
              make_buffer_matcher_matching_resource_logs().into(),
            ),
            BufferConfigBuilder {
              name: "trigger_buffer_id",
              buffer_type: Type::TRIGGER,
              filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
              non_volatile_size: 100_000,
              volatile_size: 10_000,
            }
            .build(),
          ],
          workflows: vec![],
          ..Default::default()
        },
      ))
      .is_none()
  );

  setup.send_runtime_update();

  for _ in 0 .. 9 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "some log".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  setup.log_with_session_capture(
    log_level::DEBUG,
    LogType::NORMAL,
    "some log".into(),
    [].into(),
    [].into(),
  );

  let intent_uuid = match setup.server.next_log_intent() {
    Some(intent) => intent.intent_uuid,
    None => panic!("expected log upload intent"),
  };

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    uuid::Uuid::parse_str(log_upload.upload_uuid()).unwrap();
    assert_eq!(log_upload.trigger_uuid(), Some(intent_uuid.as_str()));
    assert_eq!(log_upload.logs().len(), 10);

    assert_eq!(log_upload.logs()[0].message(), "some log");
  });

  // Verify that we start streaming logs.
  for _ in 0 .. 100 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "some log".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    uuid::Uuid::parse_str(log_upload.upload_uuid()).unwrap();
    assert_eq!(log_upload.trigger_uuid(), None);
    assert_eq!(log_upload.logs().len(), 10);

    assert_eq!(log_upload.logs()[0].message(), "some log");
  });
}

#[test]
fn explicit_session_capture_disabled_streaming() {
  let mut setup = Setup::new();
  assert!(
    setup
      .send_configuration_update(config_helper::configuration_update_from_parts(
        "",
        ConfigurationUpdateParts {
          buffer_config: vec![
            default_buffer_config(
              Type::CONTINUOUS,
              make_buffer_matcher_matching_resource_logs().into(),
            ),
            BufferConfigBuilder {
              name: "trigger_buffer_id",
              buffer_type: Type::TRIGGER,
              filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
              non_volatile_size: 100_000,
              volatile_size: 10_000,
            }
            .build(),
          ],
          workflows: vec![],
          ..Default::default()
        },
      ))
      .is_none()
  );

  let mut runtime_values = Setup::get_default_runtime_values();
  runtime_values.push((
    bd_runtime::runtime::session_capture::StreamingLogCount::path(),
    ValueKind::Int(0),
  ));

  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::SendRuntime(make_update(
      runtime_values,
      "version".to_string(),
    )));

  for _ in 0 .. 9 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "some log".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  setup.log_with_session_capture(
    log_level::DEBUG,
    LogType::NORMAL,
    "some log".into(),
    [].into(),
    [].into(),
  );

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    uuid::Uuid::parse_str(log_upload.upload_uuid()).unwrap();
    assert_eq!(log_upload.logs().len(), 10);

    assert_eq!(log_upload.logs()[0].message(), "some log");
  });

  // Verify that we do not stream further logs.
  assert_matches!(setup.server.blocking_next_log_upload(), None);
}

#[test]
fn log_upload_attributes_override() {
  let time_first = datetime!(2024-06-01 12:00:00 UTC);
  let sdk_directory = Arc::new(tempfile::TempDir::with_prefix("sdk").unwrap());
  let (previous_session, previous_session_worker) = bd_session::Strategy::configuration(
    sdk_directory.path(),
    Some("foo_overridden".into()),
    None,
    Arc::new(configuration::NoopCallbacks),
    Arc::new(TestTimeProvider::new(time_first)),
  )
  .into_parts();
  assert_eq!(
    "foo_overridden",
    previous_session.session_id().unwrap().as_ref()
  );
  tokio_test::block_on(bd_session::test::flush(
    previous_session,
    previous_session_worker,
  ));

  let mut setup = Setup::new_with_options(SetupOptions {
    sdk_directory,
    metadata_provider: Arc::new(LogMetadata {
      timestamp: Mutex::new(time_first),
      ootb_fields: LogFields::from([("_some_version".into(), "400".into())]),
      ..Default::default()
    }),
    ..Default::default()
  });

  setup.send_configuration_update(
    make_configuration_update_with_workflow_flushing_buffer_on_anything(
      "default",
      Type::CONTINUOUS,
    ),
  );

  let time_second = datetime!(2024-06-01 13:00:00 UTC);

  let error_reporter = Arc::new(RecordingErrorReporter::default());
  UnexpectedErrorHandler::set_reporter(error_reporter);

  // This log should end up being emitted with an overridden session ID and timestamp,
  // and no fields associated with the current session
  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "log with overridden attributes".into(),
    [].into(),
    [].into(),
    Some(LogAttributesOverrides::PreviousRunSessionID(time_second)),
  );

  // This log should end up being emitted with an overridden session ID, timestamp,
  // and fields
  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "log with overridden attributes and fields".into(),
    AnnotatedLogFields::from([("_some_version".into(), AnnotatedLogField::new_ootb("350"))]),
    [].into(),
    Some(LogAttributesOverrides::PreviousRunSessionID(time_second)),
  );

  for _ in 0 .. 7 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "some log".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  // This log should end up with a custom occurred_at
  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "override time only".into(),
    [].into(),
    [].into(),
    Some(LogAttributesOverrides::OccurredAt(time_first)),
  );

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    uuid::Uuid::parse_str(log_upload.upload_uuid()).unwrap();
    assert_eq!(log_upload.logs().len(), 10);

    // Confirm both session ID and timestamp are overridden.
    let first_uploaded_log = &log_upload.logs()[0];
    assert_eq!(first_uploaded_log.session_id(), "foo_overridden");
    assert_eq!(first_uploaded_log.timestamp(), time_second);
    assert_eq!(first_uploaded_log.field("_logged_at"), time_first.to_string());
    assert_eq!(first_uploaded_log.message(), "log with overridden attributes");
    // Confirm provider fields are not added to previous session logs
    assert!(!first_uploaded_log.has_field("_some_version"));

    // Confirm that session ID, timestamp, and fields are overridden
    let second_uploaded_log = &log_upload.logs()[1];
    assert_eq!(second_uploaded_log.session_id(), "foo_overridden");
    assert_eq!(second_uploaded_log.timestamp(), time_second);
    assert_eq!(second_uploaded_log.field("_logged_at"), time_first.to_string());
    assert_eq!(second_uploaded_log.message(), "log with overridden attributes and fields");
    // Confirm can override provider fields
    assert_eq!(second_uploaded_log.field("_some_version"), "350".to_string());

    // Confirm the log overriding the time worked.
    let occurred_at_overriden_log = &log_upload.logs()[9];
    assert_eq!(occurred_at_overriden_log.timestamp(), time_first);
    assert_eq!(occurred_at_overriden_log.field("_some_version"), "400".to_string());
  });
}

#[test]
fn api_bandwidth_counters() {
  let mut setup = Setup::new();
  let (stream_id, handshake) = setup.server.blocking_next_handshake_request().unwrap();
  assert_eq!(stream_id, setup.current_api_stream().id());

  // Setup has already waited for the base runtime ACK. Don't race another update with the flush.
  let base_runtime_ack = ConfigurationUpdateAck {
    last_applied_version_nonce: "base".to_string(),
    ..Default::default()
  };
  // Transmit counts the five-byte gRPC prefix; decompressed receive counts only protobuf bytes.
  let expected_tx_uncompressed = handshake.into_request().compute_size()
    + RuntimeConfigurationUpdateAck(base_runtime_ack)
      .into_request()
      .compute_size()
    + 2 * 5;
  let expected_rx_decompressed = [
    Response_type::Handshake(HandshakeResponse::default()),
    Response_type::RuntimeUpdate(make_update(
      Setup::get_default_runtime_values(),
      "base".to_string(),
    )),
  ]
  .into_iter()
  .map(|response| {
    ApiResponse {
      response_type: Some(response),
      ..Default::default()
    }
    .compute_size()
  })
  .sum::<u64>();
  setup.flush_and_upload_stats();
  assert_matches!(setup.server.next_stat_upload(), Some(upload) => {
      let upload = StatsRequestHelper::new(upload);

      let bandwidth_tx = upload.get_counter("api:bandwidth_tx", labels! {}).unwrap();
      let bandwidth_rx = upload.get_counter("api:bandwidth_rx", labels! {}).unwrap();
      assert_eq!(
        upload.get_counter("api:bandwidth_tx_uncompressed", labels! {}),
        Some(expected_tx_uncompressed)
      );
      assert!(bandwidth_tx > 100, "bandwidth_tx = {bandwidth_tx}");
      assert!(bandwidth_rx < 400, "bandwidth_rx = {bandwidth_rx}");
      assert_eq!(
        upload.get_counter("api:bandwidth_rx_decompressed", labels! {}),
        Some(expected_rx_decompressed)
      );
      assert_eq!(upload.get_counter("api:stream_total", labels! {}), Some(1));
  });
}

#[test]
fn buffer_selection_update() {
  let mut setup = Setup::new();

  setup.send_configuration_update(configuration_update(
    "",
    StateOfTheWorld {
      buffer_config_list: Some(BufferConfigList {
        buffer_config: vec![default_buffer_config(
          Type::CONTINUOUS,
          make_buffer_matcher_matching_everything().into(),
        )],
        ..Default::default()
      })
      .into(),
      ..Default::default()
    },
  ));

  for _ in 0 .. 10 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "something".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.logs().len(), 10);
  });

  // Now update the configuration to drop all logs.
  setup.send_configuration_update(configuration_update(
    "update",
    StateOfTheWorld {
      buffer_config_list: Some(BufferConfigList {
        buffer_config: vec![default_buffer_config(Type::CONTINUOUS, None)],
        ..Default::default()
      })
      .into(),
      ..Default::default()
    },
  ));

  for _ in 0 .. 10 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "something".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  assert_matches!(setup.server.blocking_next_log_upload(), None);
}

#[test]
fn bad_config() {
  let mut setup = Setup::new();

  let maybe_nack = setup.send_configuration_update(invalid_configuration());
  assert_matches!(maybe_nack, Some(nack) => {
    assert_eq!(nack.error_details,
      "An invalid match configuration was received: missing oneof");
    assert_eq!(nack.version_nonce, "");
  });
}

#[test]
fn configuration_caching() {
  let sdk_directory = Arc::new(tempfile::TempDir::with_prefix("sdk").unwrap());

  // Initialize the logger once, sending it a configuration that will upload all logs.
  {
    let mut setup = Setup::new_with_options(SetupOptions {
      sdk_directory: sdk_directory.clone(),
      ..Default::default()
    });

    setup.configure_stream_all_logs();
  }

  // After shutting down the previous logger, create a new one with the same buffer directory.
  // It should reuse the previous configuration and upload logs without receiving a configuration
  // update.
  let mut setup = Setup::new_with_options(SetupOptions {
    sdk_directory,
    ..Default::default()
  });

  setup.upload_individual_logs();

  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "foo".into(),
    [].into(),
    [].into(),
  );

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    assert_eq!(log_upload.logs().len(), 1);
  });
}

#[test]
fn trigger_buffers_not_uploaded() {
  let mut setup = Setup::new();

  let maybe_nack = setup.send_configuration_update(configuration_update(
    "",
    StateOfTheWorld {
      buffer_config_list: Some(BufferConfigList {
        buffer_config: vec![default_buffer_config(
          Type::TRIGGER,
          make_buffer_matcher_matching_everything().into(),
        )],
        ..Default::default()
      })
      .into(),
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  for _ in 0 .. 10 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "something".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  assert_matches!(setup.server.blocking_next_log_upload(), None);
}

#[test]
fn blocking_state_flush_persists_workflow_state() {
  let mut setup = Setup::new();

  setup.send_runtime_update();

  // Send down a configuration with a single 'default' buffer and a workflow that matches on 'foo'
  // log message.
  // After the log 'foo' is emitted the workflow should trigger a flush buffer action. In response
  // to this action th engine will persist workflows state to disk.
  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![config_helper::default_buffer_config(
        Type::TRIGGER,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: make_workflow_config_flushing_buffer("default", message_equals("foo")),
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "foo".into(),
    [].into(),
    [].into(),
    None,
  );

  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });

  // Confirm that workflows state is persisted to disk after the state flush completes.
  assert!(setup.workflows_state_file_path().exists());
  assert!(setup.pending_aggregation_index_file_path().exists());
}

#[test]
fn flush_state() {
  let mut setup = Setup::new();

  // Send down a configuration with a single 'default' buffer.
  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update(
    "",
    StateOfTheWorld {
      buffer_config_list: Some(BufferConfigList {
        buffer_config: vec![config_helper::default_buffer_config(
          Type::TRIGGER,
          make_buffer_matcher_matching_everything().into(),
        )],
        ..Default::default()
      })
      .into(),
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  setup.logger_handle.flush_state(Block::No);

  // File should not exist immediately after flush_state call.
  assert!(!setup.pending_aggregation_index_file_path().exists());

  // We should eventually see the stats aggregation file exist on disk.
  wait_for!(setup.pending_aggregation_index_file_path().exists());
}

#[test]
fn blocking_flush_state() {
  let mut setup = Setup::new();

  // Send down a configuration with a single 'default' buffer.
  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![config_helper::default_buffer_config(
        Type::TRIGGER,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: make_workflow_config_flushing_buffer("default", message_equals("foo")),
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "foo".into(),
    [].into(),
    [].into(),
    None,
  );

  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    assert_eq!(log_upload.logs().len(), 1);
    assert_eq!(log_upload.logs()[0].message(), "foo");
  });

  assert!(setup.workflows_state_file_path().exists());
  assert!(setup.pending_aggregation_index_file_path().exists());
}

#[test]
fn flush_state_uninitialized() {
  let setup = Setup::new();

  setup.logger_handle.flush_state(Block::No);

  // A pre-pipeline flush has no retained work to make durable, so it is a no-op rather than a
  // deferred flush that would later run after configuration.
  assert!(!setup.pending_aggregation_index_file_path().exists());
}

#[test]
fn blocking_flush_state_uninitialized() {
  let setup = Setup::new();

  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });

  // A blocking flush before the startup gate is ready completes immediately and is not deferred.
  assert!(!setup.workflows_state_file_path().exists());
  assert!(!setup.pending_aggregation_index_file_path().exists());
}

#[test]
fn log_tailing() {
  let mut setup = Setup::new();

  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update(
    "",
    StateOfTheWorld {
      bdtail_configuration: Some(BdTailConfigurations {
        active_streams: vec![BdTailStream {
          stream_id: "all".into(),
          matcher: None.into(),
          ..Default::default()
        }],
        ..Default::default()
      })
      .into(),
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "something".into(),
    [].into(),
    [].into(),
    None,
  );

  // Logs are immediately uploaded with "streamed" as the buffer id.
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "streamed");
    assert_eq!(log_upload.logs().len(), 1);
    assert_eq!("something", log_upload.logs()[0].message());
    assert_eq!(vec!["all"], *log_upload.logs()[0].stream_ids());
  });

  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update(
    "",
    StateOfTheWorld {
      bdtail_configuration: Some(BdTailConfigurations {
        active_streams: vec![
          BdTailStream {
            stream_id: "all".into(),
            matcher: None.into(),
            ..Default::default()
          },
          BdTailStream {
            stream_id: "some".into(),
            matcher: Some(message_equals("something")).into(),
            ..Default::default()
          },
        ],
        ..Default::default()
      })
      .into(),
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "something".into(),
    [].into(),
    [].into(),
    None,
  );

  // When multiple streams match the same log the log is uploaded once with multiple tagged stream
  // IDs.
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "streamed");
    assert_eq!(log_upload.logs().len(), 1);
    assert_eq!("something", log_upload.logs()[0].message());
    assert_eq!(vec!["all", "some"], *log_upload.logs()[0].stream_ids());
  });
}

#[test]
fn log_tailing_workflow_outcome_depends_on_attachment_buffer_reference() {
  for has_attachment in [false, true] {
    for buffer_accepts_outcome in [false, true] {
      let registered_command_id = "com.example.workflow.tail";
      let handler: Arc<dyn RegisteredCommandHandler> = Arc::new(TestDeviceCommandHandler {
        result: Mutex::new(Some(CommandResult::Completed {
          fields: LogFields::default(),
          attachment: has_attachment.then(|| CommandAttachment {
            source: bd_artifact_upload::UploadSource::Bytes(b"attachment".to_vec()),
            content_type: Some("application/octet-stream".to_string()),
          }),
        })),
      });
      let mut setup = Setup::new_with_options(SetupOptions {
        command_handlers: [(registered_command_id.to_string(), handler)].into(),
        ..Default::default()
      });
      let terminal = state("terminal");
      let command = state("command").declare_transition_with_actions(
        &terminal,
        workflow_command_rule(registered_command_id),
        &[make_generate_log_action_proto(
          "command finished",
          &[],
          "finished",
          LogType::NORMAL,
        )],
      );
      let start = state("start").declare_transition(&command, rule!(message_equals("start")));
      assert!(
        setup
          .send_configuration_update(configuration_update_from_parts(
            "",
            ConfigurationUpdateParts {
              buffer_config: if buffer_accepts_outcome {
                vec![default_buffer_config(
                  Type::TRIGGER,
                  Some(match_message(COMMAND_OUTCOME_MESSAGE)),
                )]
              } else {
                Vec::new()
              },
              workflows: vec![
                WorkflowBuilder::new("workflow", &[&start, &command, &terminal]).build(),
              ],
              bdtail_streams: vec![BdTailStream {
                stream_id: "all".into(),
                ..Default::default()
              }],
              ..Default::default()
            },
          ))
          .is_none()
      );

      for message in ["start", "run command"] {
        setup.log(
          log_level::DEBUG,
          LogType::NORMAL,
          message.into(),
          [].into(),
          [].into(),
          None,
        );
      }

      // The generated log follows completion replay, so it bounds the tail without timing-based
      // assertions about an omitted outcome. The trigger buffer is deliberately never flushed.
      let mut logs: Vec<WrappedLog> = Vec::new();
      while !logs.iter().any(|log| log.message() == "command finished") {
        let upload = setup.server.blocking_next_log_upload().unwrap();
        assert_eq!(upload.buffer_id(), "streamed");
        logs.extend(upload.logs());
      }
      assert!(
        logs
          .iter()
          .all(|log| log.stream_ids() == &["all".to_string()])
      );
      let mut expected_messages = vec!["start", "run command", COMMAND_START_MESSAGE];
      if !has_attachment || buffer_accepts_outcome {
        expected_messages.push(COMMAND_OUTCOME_MESSAGE);
      }
      expected_messages.push("command finished");
      assert_eq!(
        logs.iter().map(WrappedLog::message).collect::<Vec<_>>(),
        expected_messages,
      );
      let attachments = logs
        .iter()
        .filter_map(WrappedLog::command_attachment)
        .collect::<Vec<_>>();
      assert_eq!(
        attachments.len(),
        usize::from(has_attachment && buffer_accepts_outcome),
      );
      if let Some(attachment) = attachments.first() {
        assert_eq!(
          attachment.source.enum_value().unwrap(),
          AttachmentSource::WORKFLOW,
        );
      }
    }
  }
}

#[test]
fn workflow_flush_buffers_action_uploads_buffer() {
  let mut setup = Setup::new();
  let session_id = setup.logger_handle.session_id().unwrap();

  setup.send_runtime_update();

  // Send down a configuration with a single buffer ('default')
  // which accepts all logs and a single workflow which matches for logs
  // with the 'fire workflow action!' message in order to flush all buffers.
  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![config_helper::default_buffer_config(
        Type::TRIGGER,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: make_workflow_config_flushing_buffer(
        "default",
        message_equals("fire workflow action!"),
      ),
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  for _ in 0 .. 9 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "something".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "fire workflow action!".into(),
    [].into(),
    [].into(),
    None,
  );

  let intent_uuid = match setup.server.next_log_intent() {
    Some(intent) => {
      assert_eq!(intent.session_id, session_id.as_ref());
      intent.intent_uuid
    },
    None => panic!("expected log upload intent"),
  };

  // Since there are 10 logs in the buffer at this point, we should now see an upload containing
  // 10 logs.
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    assert_eq!(log_upload.trigger_uuid(), Some(intent_uuid.as_str()));
    assert_eq!(log_upload.logs().len(), 10);
    assert_eq!(vec!["flush_action_id"], *log_upload.logs()[9].workflow_action_ids());
  });
}

#[test]
fn one_log_matching_multiple_flush_actions_shares_one_intent_uuid_and_one_upload() {
  let mut setup = Setup::new();
  let session_id = setup.logger_handle.session_id().unwrap();

  let workflow_one_b = state("workflow_one_b");
  let workflow_one_a = state("workflow_one_a").declare_transition(
    &workflow_one_b,
    rule!(message_equals("advance workflow one")),
  );
  let workflow_one_c = state("workflow_one_c");
  let workflow_one_b = workflow_one_b.declare_transition_with_actions(
    &workflow_one_c,
    rule!(message_equals("fan out flush actions")),
    &[make_flush_buffers_action(
      &["default"],
      None,
      "workflow_one_flush",
    )],
  );

  let workflow_two_b = state("workflow_two_b");
  let workflow_two_a = state("workflow_two_a").declare_transition_with_actions(
    &workflow_two_b,
    rule!(message_equals("fan out flush actions")),
    &[make_flush_buffers_action(
      &["default"],
      None,
      "workflow_two_flush",
    )],
  );

  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![config_helper::default_buffer_config(
        Type::TRIGGER,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: vec![
        WorkflowBuilder::new(
          "workflow_one",
          &[&workflow_one_a, &workflow_one_b, &workflow_one_c],
        )
        .build(),
        WorkflowBuilder::new("workflow_two", &[&workflow_two_a, &workflow_two_b]).build(),
      ],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  for _ in 0 .. 8 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "something".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "advance workflow one".into(),
    [].into(),
    [].into(),
    None,
  );

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "fan out flush actions".into(),
    [].into(),
    [].into(),
    None,
  );

  let first_intent_uuid = match setup.server.next_log_intent() {
    Some(intent) => {
      assert_eq!(intent.session_id, session_id.as_ref());
      let workflow_action_ids = match intent.intent_type.as_ref() {
        Some(Intent_type::WorkflowActionUpload(upload)) => upload.workflow_action_ids.clone(),
        other => panic!("expected workflow action upload intent, got {other:?}"),
      };
      assert_eq!(vec!["workflow_one_flush".to_string()], workflow_action_ids);
      intent.intent_uuid
    },
    None => panic!("expected first log upload intent"),
  };

  let second_intent_uuid = match setup.server.next_log_intent() {
    Some(intent) => {
      assert_eq!(intent.session_id, session_id.as_ref());
      let workflow_action_ids = match intent.intent_type.as_ref() {
        Some(Intent_type::WorkflowActionUpload(upload)) => upload.workflow_action_ids.clone(),
        other => panic!("expected workflow action upload intent, got {other:?}"),
      };
      assert_eq!(vec!["workflow_two_flush".to_string()], workflow_action_ids);
      intent.intent_uuid
    },
    None => panic!("expected second log upload intent"),
  };

  assert_eq!(first_intent_uuid, second_intent_uuid);

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    assert_eq!(log_upload.trigger_uuid(), Some(first_intent_uuid.as_str()));
    assert_eq!(log_upload.logs().len(), 10);
    assert_eq!(
      vec!["workflow_one_flush", "workflow_two_flush"],
      *log_upload.logs()[9].workflow_action_ids(),
    );
    assert_eq!("fan out flush actions", log_upload.logs()[9].message());
  });

  assert_matches!(setup.server.blocking_next_log_upload(), None);
}

#[test]
fn explicit_session_capture_reuses_intent_uuid_after_restart_replay() {
  let mut setup = Setup::new();
  assert!(
    setup
      .send_configuration_update(config_helper::configuration_update_from_parts(
        "",
        ConfigurationUpdateParts {
          buffer_config: vec![
            default_buffer_config(
              Type::CONTINUOUS,
              make_buffer_matcher_matching_resource_logs().into(),
            ),
            BufferConfigBuilder {
              name: "trigger_buffer_id",
              buffer_type: Type::TRIGGER,
              filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
              non_volatile_size: 100_000,
              volatile_size: 10_000,
            }
            .build(),
          ],
          workflows: vec![],
          ..Default::default()
        },
      ))
      .is_none()
  );

  setup.send_runtime_update();

  for _ in 0 .. 9 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "some log".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  let _blocked_log_upload_response = setup.server.block_next_log_upload_response();
  setup.log_with_session_capture(
    log_level::DEBUG,
    LogType::NORMAL,
    "some log".into(),
    [].into(),
    [].into(),
  );

  let intent_uuid = match setup.server.next_log_intent() {
    Some(intent) => intent.intent_uuid,
    None => panic!("expected log upload intent"),
  };

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.trigger_uuid(), Some(intent_uuid.as_str()));
    assert_eq!(log_upload.logs().len(), 10);
  });

  let sdk_directory = setup.sdk_directory.clone();
  drop(setup);

  let mut setup = Setup::new_with_options(SetupOptions {
    sdk_directory,
    ..Default::default()
  });

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.trigger_uuid(), Some(intent_uuid.as_str()));
    assert_eq!(log_upload.logs().len(), 10);
  });
}

#[test]
fn workflow_flush_buffers_action_emits_synthetic_log_and_uploads_buffer_and_starts_streaming() {
  let b = state("B");
  let c = state("C");
  let a = state("A")
    .declare_transition_with_actions(
      &b,
      rule!(message_equals(
        "fire flush trigger buffer and start streaming action!"
      )),
      &[
        make_flush_buffers_action(
          &["trigger_buffer_id"],
          Some((vec!["default"], 10)),
          "flush_with_streaming_action_id",
        ),
        make_emit_counter_action("insight_action_id", metric_value(1), vec![]),
      ],
    )
    .declare_transition_with_actions(
      &c,
      rule!(message_equals("fire flush trigger buffer action!")),
      &[make_flush_buffers_action(
        &["trigger_buffer_id"],
        None,
        "flush_with_streaming_action_id",
      )],
    );

  let mut setup = Setup::new_with_metadata(Arc::new(LogMetadata {
    timestamp: Mutex::new(time::OffsetDateTime::now_utc()),
    custom_fields: [("k1".into(), "provider_value_1".into())].into(),
    ootb_fields: [("k2".into(), "provider_value_2".into())].into(),
  }));

  // Send down a configuration with a single buffer ('default')
  // which does not accept `InternalSDK` logs and a single workflow
  // which matches for logs with the 'fire workflow action!' message
  // in order to flush all buffers.
  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![
        default_buffer_config(
          Type::CONTINUOUS,
          make_buffer_matcher_matching_resource_logs().into(),
        ),
        BufferConfigBuilder {
          name: "trigger_buffer_id",
          buffer_type: Type::TRIGGER,
          filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
          non_volatile_size: 100_000,
          volatile_size: 10_000,
        }
        .build(),
      ],
      workflows: vec![WorkflowBuilder::new("workflow", &[&a, &b, &c]).build()],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  for _ in 0 .. 9 {
    setup.log(
      log_level::DEBUG,
      LogType::INTERNAL_SDK,
      "something".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "fire flush trigger buffer and start streaming action!".into(),
    vec![("k3".into(), DataValue::String("value_3".into()))]
      .into_iter()
      .map(|(key, value)| (key, AnnotatedLogField::new_ootb(value)))
      .collect(),
    [].into(),
    None,
  );

  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });
  setup.flush_and_upload_stats();
  let stat_upload = StatsRequestHelper::new(setup.server.next_stat_upload().unwrap());
  assert_eq!(
    stat_upload.get_workflow_counter("insight_action_id", labels! {}),
    Some(1),
  );

  // Out of 10 emitted logs none of them was stored in a configured
  // "default" buffer. Since the last of these logs triggered
  // flush buffers action a synthetic log resembling
  // the log that triggered the action was added to the "trigger_buffer_id" buffer.
  // We verify that this synthetic log is uploaded as part of flushing
  // the "trigger_buffer_id" buffer.
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.logs().len(), 1);

    assert_eq!(vec!["flush_with_streaming_action_id"], *log_upload.logs()[0].workflow_action_ids());

    assert_eq!("provider_value_1", log_upload.logs()[0].field("k1"));
    assert_eq!("provider_value_2", log_upload.logs()[0].field( "k2"));
    assert_eq!("value_3", log_upload.logs()[0].field("k3"));

    assert_eq!(LogType::NORMAL, log_upload.logs()[0].log_type());
  });

  // Emit 10 logs that should go to a "trigger_buffer_id" but due to the streaming
  // activated by the flush buffer action above the first 10 logs ends up being redirected
  // to the `default` continuous buffer instead.
  for _ in 0 .. 10 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "message that should be streamed".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  // Confirm that the logs ended up in `default` continuous buffer.
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    assert_eq!(log_upload.logs().len(), 10);
  });

  // Emit 9 logs that should go to the trigger buffer after streaming termination.
  for _ in 10 .. 19 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "message that should not be streamed".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  // Trigger the upload of a trigger "trigger_buffer_id" buffer.
  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "fire flush trigger buffer action!".into(),
    [].into(),
    [].into(),
    None,
  );

  // Confirm that the second ten out of nineteenth emitted logs ended up in `trigger_buffer_id`
  // continuous buffer. Assert for nine + the trigger log so ten logs in total.
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.logs().len(), 10, "{:?}", log_upload.logs());

    assert_eq!("fire flush trigger buffer action!", log_upload.logs().last().unwrap().message());
  });
}

#[test]
fn workflow_start_tracing_status_tracks_streaming_carryover() {
  let b = state("B");
  let a = state("A").declare_transition_with_actions(
    &b,
    rule!(message_equals("start tracing with streaming")),
    &[
      make_start_tracing_action(),
      make_flush_buffers_action(
        &["trigger_buffer_id"],
        Some((vec!["default"], 1)),
        "trace_stream_action",
      ),
    ],
  );

  let mut setup = Setup::new();
  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![
        default_buffer_config(
          Type::CONTINUOUS,
          make_buffer_matcher_matching_resource_logs().into(),
        ),
        BufferConfigBuilder {
          name: "trigger_buffer_id",
          buffer_type: Type::TRIGGER,
          filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
          non_volatile_size: 100_000,
          volatile_size: 10_000,
        }
        .build(),
      ],
      workflows: vec![WorkflowBuilder::new("workflow", &[&a, &b]).build()],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  assert!(!setup.logger_handle.is_tracing_active());

  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "start tracing with streaming".into(),
    [].into(),
    [].into(),
  );

  wait_for!(setup.logger_handle.is_tracing_active());

  // Streaming termination requires the originating flush to complete. Synchronize on the
  // corresponding intent/upload so CI scheduling does not race the termination path.
  assert_matches!(setup.server.next_log_intent(), Some(_intent));
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
  });

  // While streaming is active, tracing remains enabled.
  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "streamed once".into(),
    [].into(),
    [].into(),
  );
  wait_for!(setup.logger_handle.is_tracing_active());

  // Streaming max_logs_count=1 is enforced on the next event loop iteration.
  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "streaming should end".into(),
    [].into(),
    [].into(),
  );

  // Ensure one more engine pass after reaching max_logs_count so the action is removed.
  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "post termination tick".into(),
    [].into(),
    [].into(),
  );

  wait_for!(!setup.logger_handle.is_tracing_active());
}

#[test]
fn workflow_start_tracing_with_streaming_replays_before_new_session_after_restart() {
  // Restore tracing and the pending workflow flush after restart. Finish replay before processing
  // the new session: its first log must retire the restored stream, and both new logs must then
  // remain in the trigger buffer for a fresh flush.
  let b = state("B");
  let a = state("A").declare_transition_with_actions(
    &b,
    rule!(message_equals("start tracing with streaming")),
    &[
      make_start_tracing_action(),
      make_flush_buffers_action(
        &["trigger_buffer_id"],
        Some((vec!["default"], 10)),
        "trace_stream_action",
      ),
    ],
  );

  let mut setup = Setup::new();
  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![
        default_buffer_config(
          Type::CONTINUOUS,
          make_buffer_matcher_matching_resource_logs().into(),
        ),
        BufferConfigBuilder {
          name: "trigger_buffer_id",
          buffer_type: Type::TRIGGER,
          filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
          non_volatile_size: 100_000,
          volatile_size: 10_000,
        }
        .build(),
      ],
      workflows: vec![WorkflowBuilder::new("workflow", &[&a, &b]).build()],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  assert!(!setup.logger_handle.is_tracing_active());

  let _blocked_log_upload_response = setup.server.block_next_log_upload_response();
  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "start tracing with streaming".into(),
    [].into(),
    [].into(),
  );

  wait_for!(setup.logger_handle.is_tracing_active());
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.logs().len(), 1);
    assert_eq!(vec!["trace_stream_action"], *log_upload.logs()[0].workflow_action_ids());
  });

  let sdk_directory = setup.sdk_directory.clone();
  drop(setup);

  let mut setup = Setup::new_with_options(SetupOptions {
    sdk_directory,
    ..Default::default()
  });

  wait_for!(setup.logger_handle.is_tracing_active());
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.logs().len(), 1);
    assert_eq!(vec!["trace_stream_action"], *log_upload.logs()[0].workflow_action_ids());
  });

  // Seeing the request does not mean the ACK, durable cleanup, or manager admission-gate release
  // has completed. Tracing alone is not a barrier: session rollover can drop its lease while the
  // pending flush still keeps streaming alive.
  setup.wait_for_remote_streaming_trigger_upload_completion();
  setup.wait_for_trigger_buffer_upload_completion("trigger_buffer_id");

  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "first log after restart".into(),
    [].into(),
    [].into(),
  );

  wait_for!(!setup.logger_handle.is_tracing_active());

  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "message after streaming termination".into(),
    [].into(),
    [].into(),
  );

  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffers(vec![
      "trigger_buffer_id".to_string(),
    ]));

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    let messages: Vec<_> = log_upload
      .logs()
      .iter()
      .map(|log| log.message().to_string())
      .collect();
    assert_eq!(
      messages,
      vec![
        "first log after restart".to_string(),
        "message after streaming termination".to_string(),
      ]
    );
  });
}

#[test]
fn workflow_generate_log_to_histogram() {
  let metadata = Arc::new(LogMetadata {
    timestamp: Mutex::new(datetime!(2023-10-01 00:00:00 UTC)),
    ..Default::default()
  });
  let mut setup = Setup::new_with_metadata(metadata.clone());
  setup.send_runtime_update();

  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let d = state("D");

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("foo")),
    &[make_save_timestamp_extraction("timestamp1")],
  );

  b = b.declare_transition_with_all(
    &c,
    rule!(message_equals("bar")),
    &[
      make_flush_buffers_action(&["default"], None, "flush_action_id"),
      make_generate_log_action_proto(
        "message",
        &[
          (
            LOG_FIELD_NAME_DURATION_MS,
            TestFieldType::Subtract(
              TestFieldRef::SavedTimestampId("timestamp2"),
              TestFieldRef::SavedTimestampId("timestamp1"),
            ),
          ),
          (
            "other",
            TestFieldType::Single(TestFieldRef::SavedFieldId("id1")),
          ),
        ],
        "id",
        LogType::SPAN,
      ),
    ],
    &[make_save_timestamp_extraction("timestamp2")],
  );

  c = c.declare_transition_with_actions(
    &d,
    rule!(field_equals("_generate_log_id", "id")),
    &[make_emit_histogram_action(
      "foo_id",
      extract_metric_value(LOG_FIELD_NAME_DURATION_MS),
      vec![metric_tag("fixed_key", "fixed_value")],
    )],
  );

  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![config_helper::default_buffer_config(
        Type::TRIGGER,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: vec![WorkflowBuilder::new("workflow_1", &[&a, &b, &c, &d]).build()],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "foo".into(),
    [].into(),
    [].into(),
  );

  *metadata.timestamp.lock() = datetime!(2023-10-01 00:00:01.003 UTC);

  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "bar".into(),
    [].into(),
    [].into(),
  );

  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });

  let stat_upload = StatsRequestHelper::new(setup.server.next_stat_upload().unwrap());
  assert_eq!(
    stat_upload.get_inline_histogram(
      "foo_id",
      labels! {
        "fixed_key" => "fixed_value",
      }
    ),
    Some(vec![1003.0]),
  );

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    assert_eq!(log_upload.logs().len(), 3);
    assert_eq!(log_upload.logs()[2].message(), "message");
    assert_eq!(log_upload.logs()[2].log_type(), LogType::SPAN);
    assert_eq!(log_upload.logs()[2].field(LOG_FIELD_NAME_DURATION_MS), "1003");
    assert_ne!(log_upload.logs()[2].session_id(), "");
    assert_ne!(log_upload.logs()[2].timestamp(), OffsetDateTime::UNIX_EPOCH);
  });
}

#[test]
fn workflow_debugging() {
  let time_provider = Arc::new(TestTimeProvider::new(datetime!(2023-10-01 00:00:00 UTC)));
  let mut setup = Setup::new_with_options(SetupOptions {
    time_provider: Some(time_provider.clone()),
    ..Default::default()
  });
  setup.send_runtime_update();

  let b = state("B");
  let a = state("A").declare_transition_with_actions(
    &b,
    rule!(message_equals("fire workflow action!")),
    &[make_emit_counter_action(
      "foo_id",
      metric_value(123),
      vec![],
    )],
  );

  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "1",
    ConfigurationUpdateParts {
      debug_workflows: vec![WorkflowBuilder::new("workflow_1", &[&a, &b]).build()],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  // We should send a debug data upload even when there is no state change every 1s driven by
  // when logs are processed.
  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "something else".into(),
    [].into(),
    [].into(),
    None,
  );
  let debug_data = setup.server.next_debug_data_request().unwrap();
  assert_eq!(
    debug_data,
    DebugDataRequest {
      workflow_debug_data: [(
        "workflow_1".into(),
        WorkflowDebugData {
          start_reset: Some(WorkflowTransitionDebugData {
            transition_count: 1,
            last_transition_time: datetime!(2023-10-01 00:00:00 UTC).into_proto(),
            ..Default::default()
          })
          .into(),
          ..Default::default()
        }
      )]
      .into(),
      ..Default::default()
    }
  );

  // Now send a log that will match.
  time_provider.advance(1.minutes());
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "fire workflow action!".into(),
    [].into(),
    [].into(),
  );

  // Make sure there is no metric as we are only in debug mode.
  setup.flush_and_upload_stats();
  let stat_upload = StatsRequestHelper::new(setup.server.next_stat_upload().unwrap());
  assert!(
    stat_upload
      .get_workflow_counter("foo_id", labels! {})
      .is_none()
  );

  let debug_data = setup.server.next_debug_data_request().unwrap();
  assert_eq!(
    debug_data,
    DebugDataRequest {
      workflow_debug_data: [(
        "workflow_1".into(),
        WorkflowDebugData {
          start_reset: Some(WorkflowTransitionDebugData {
            transition_count: 1,
            last_transition_time: datetime!(2023-10-01 00:00:00 UTC).into_proto(),
            ..Default::default()
          })
          .into(),
          states: [(
            "A".into(),
            WorkflowStateDebugData {
              transitions: vec![WorkflowTransitionDebugData {
                transition_type: Some(Transition_type::TransitionIndex(0)),
                transition_count: 1,
                last_transition_time: datetime!(2023-10-01 00:01:00 UTC).into_proto(),
                ..Default::default()
              }],
              ..Default::default()
            }
          )]
          .into(),
          ..Default::default()
        }
      )]
      .into(),
      ..Default::default()
    }
  );

  // Deploy the workflow and also send it in debug mode, so it should send debug data and also
  // emit metrics.
  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "2",
    ConfigurationUpdateParts {
      workflows: vec![WorkflowBuilder::new("workflow_1", &[&a, &b]).build()],
      debug_workflows: vec![WorkflowBuilder::new("workflow_1", &[&a, &b]).build()],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  time_provider.advance(1.minutes());
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "fire workflow action!".into(),
    [].into(),
    [].into(),
  );

  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });
  let stat_upload = StatsRequestHelper::new(setup.server.next_stat_upload().unwrap());
  assert_eq!(
    stat_upload.get_workflow_counter("foo_id", labels! {}),
    Some(123),
  );

  let debug_data = setup.server.next_debug_data_request().unwrap();
  assert_eq!(
    debug_data,
    DebugDataRequest {
      workflow_debug_data: [(
        "workflow_1".into(),
        WorkflowDebugData {
          start_reset: Some(WorkflowTransitionDebugData {
            transition_count: 1,
            last_transition_time: datetime!(2023-10-01 00:00:00 UTC).into_proto(),
            ..Default::default()
          })
          .into(),
          states: [(
            "A".into(),
            WorkflowStateDebugData {
              transitions: vec![WorkflowTransitionDebugData {
                transition_type: Some(Transition_type::TransitionIndex(0)),
                transition_count: 2,
                last_transition_time: datetime!(2023-10-01 00:02:00 UTC).into_proto(),
                ..Default::default()
              }],
              ..Default::default()
            }
          )]
          .into(),
          ..Default::default()
        }
      )]
      .into(),
      ..Default::default()
    }
  );
}

#[test]
fn workflow_emit_metric_action_emits_metric() {
  let mut setup = Setup::new();

  setup.send_runtime_update();

  let b = state("B");
  let a = state("A").declare_transition_with_actions(
    &b,
    rule!(message_equals("fire workflow action!")),
    &[make_emit_counter_action(
      "foo_id",
      metric_value(123),
      vec![
        metric_tag("fixed_key", "fixed_value"),
        extract_metric_tag("extraction_key_from", "extraction_key_to"),
        extract_log_body_tag(),
      ],
    )],
  );

  // Send down a configuration with a single buffer ('default') buffer
  // and our workflow that matches on "fire workflow action!" log.
  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![config_helper::default_buffer_config(
        Type::TRIGGER,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: vec![
        WorkflowBuilder::new("workflow_1", &[&a, &b]).build(),
        WorkflowBuilder::new("workflow_2", &[&a, &b]).build(),
      ],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "fire workflow action!".into(),
    std::iter::once((
      "extraction_key_from".into(),
      DataValue::String("extracted_value".into()),
    ))
    .map(|(key, value)| (key, AnnotatedLogField::new_ootb(value)))
    .collect(),
    [].into(),
  );

  setup.flush_and_upload_stats();
  let stat_upload = StatsRequestHelper::new(setup.server.next_stat_upload().unwrap());
  assert_eq!(
    stat_upload.get_workflow_counter(
      "foo_id",
      labels! {
        "fixed_key" => "fixed_value",
        "extraction_key_to" => "extracted_value",
        "__log_body__" => "fire workflow action!",
      }
    ),
    // There are 2 emit metric actions that increment a counter with `_id=foo_id` by 123
    // but since both of them have the same action ID we dedup them and perform action only once.
    Some(123),
  );
  assert_eq!(
    stat_upload.request.snapshot[0].workflow_debug_data,
    [
      (
        "workflow_1".into(),
        WorkflowDebugData {
          states: [(
            "A".into(),
            WorkflowStateDebugData {
              transitions: vec![WorkflowTransitionDebugData {
                transition_type: Some(Transition_type::TransitionIndex(0)),
                transition_count: 1,
                ..Default::default()
              }],
              ..Default::default()
            }
          )]
          .into(),
          start_reset: Some(WorkflowTransitionDebugData {
            transition_count: 1,
            ..Default::default()
          })
          .into(),
          ..Default::default()
        }
      ),
      (
        "workflow_2".into(),
        WorkflowDebugData {
          states: [(
            "A".into(),
            WorkflowStateDebugData {
              transitions: vec![WorkflowTransitionDebugData {
                transition_type: Some(Transition_type::TransitionIndex(0)),
                transition_count: 1,
                ..Default::default()
              }],
              ..Default::default()
            }
          )]
          .into(),
          start_reset: Some(WorkflowTransitionDebugData {
            transition_count: 1,
            ..Default::default()
          })
          .into(),
          ..Default::default()
        }
      ),
    ]
    .into()
  );
}

#[test]
fn workflow_emit_metric_action_does_not_dedupe_across_parallel_runs() {
  let mut setup = Setup::new();

  setup.send_runtime_update();

  let b = state("B");
  let mut c = state("C");
  let d = state("D");

  let b = b.declare_transition(&c, rule!(message_equals("start parallel")));
  c = c.declare_transition_with_actions(
    &d,
    rule!(message_equals("fire parallel metric")),
    &[make_emit_counter_action(
      "foo_parallel",
      metric_value(123),
      vec![
        metric_tag("fixed_key", "fixed_value"),
        extract_metric_tag("extraction_key_from", "extraction_key_to"),
        extract_log_body_tag(),
      ],
    )],
  );

  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![config_helper::default_buffer_config(
        Type::TRIGGER,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: vec![
        WorkflowBuilder::new("workflow_parallel", &[&b, &c, &d])
          .with_parallel_execution(Some(2))
          .build(),
      ],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  // Build two active runs at state C.
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "start parallel".into(),
    [].into(),
    [].into(),
  );
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "start parallel".into(),
    [].into(),
    [].into(),
  );

  // One log matches both runs, so emit metric should execute twice.
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "fire parallel metric".into(),
    std::iter::once((
      "extraction_key_from".into(),
      DataValue::String("extracted_value".into()),
    ))
    .map(|(key, value)| (key, AnnotatedLogField::new_ootb(value)))
    .collect(),
    [].into(),
  );

  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });
  let stat_upload = StatsRequestHelper::new(setup.server.next_stat_upload().unwrap());
  assert_eq!(
    stat_upload.get_workflow_counter(
      "foo_parallel",
      labels! {
        "fixed_key" => "fixed_value",
        "extraction_key_to" => "extracted_value",
        "__log_body__" => "fire parallel metric",
      }
    ),
    Some(246),
  );
}

#[test]
fn workflow_emit_metric_action_parallel_same_save_field_reset_persists_across_restart() {
  let mut setup = Setup::new();

  setup.send_runtime_update();

  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let d = state("D");

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("start parallel")),
    &[make_save_field_extraction("saved_user", "user")],
  );
  b = b.declare_transition(&c, rule!(message_equals("promote parallel")));
  b = b.declare_transition_with_actions(
    &d,
    rule!(message_equals("fire parallel reset metric")),
    &[make_emit_counter_action(
      "foo_parallel_reset",
      metric_value(123),
      vec![],
    )],
  );
  c = c.declare_transition_with_actions(
    &d,
    rule!(message_equals("fire parallel reset metric")),
    &[make_emit_counter_action(
      "foo_parallel_reset",
      metric_value(123),
      vec![],
    )],
  );

  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![config_helper::default_buffer_config(
        Type::TRIGGER,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: vec![
        WorkflowBuilder::new("workflow_parallel_persist", &[&a, &b, &c, &d])
          .with_parallel_execution(Some(3))
          .build(),
      ],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  // Build a run and advance it so SaveField extraction state is persisted on a non-initial run.
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "start parallel".into(),
    std::iter::once(("user".into(), DataValue::String("u1".into())))
      .map(|(key, value)| (key, AnnotatedLogField::new_ootb(value)))
      .collect(),
    [].into(),
  );
  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "promote parallel".into(),
    [].into(),
    [].into(),
  );

  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });
  assert!(setup.workflows_state_file_path().exists());

  let sdk_directory = setup.sdk_directory.clone();
  std::mem::drop(setup);

  let mut setup = Setup::new_with_options(SetupOptions {
    sdk_directory,
    ..Default::default()
  });

  setup.send_runtime_update();

  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![config_helper::default_buffer_config(
        Type::TRIGGER,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: vec![
        WorkflowBuilder::new("workflow_parallel_persist", &[&a, &b, &c, &d])
          .with_parallel_execution(Some(3))
          .build(),
      ],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  // Same SaveField values should reset the persisted matching run back to B instead of keeping
  // both B and C active in parallel.
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "start parallel".into(),
    std::iter::once(("user".into(), DataValue::String("u1".into())))
      .map(|(key, value)| (key, AnnotatedLogField::new_ootb(value)))
      .collect(),
    [].into(),
  );

  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "fire parallel reset metric".into(),
    [].into(),
    [].into(),
  );

  setup.flush_and_upload_stats();
  let stat_upload = StatsRequestHelper::new(setup.server.next_stat_upload().unwrap());
  assert_eq!(
    stat_upload.get_workflow_counter("foo_parallel_reset", labels! {}),
    Some(123),
  );
}

#[test]
fn workflow_emit_metric_action_triggers_runtime_limits() {
  let mut setup = Setup::new();

  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::SendRuntime(make_update(
      vec![(
        bd_runtime::runtime::stats::MaxDynamicCountersFlag::path(),
        ValueKind::Int(1),
      )],
      "stats cap".to_string(),
    )));

  let b = state("b");
  let c = state("c");

  let a = state("a")
    .declare_transition_with_actions(
      &b,
      rule!(message_equals("first log")),
      &[make_emit_counter_action(
        "foo",
        metric_value(1),
        vec![extract_metric_tag("extracted", "extracted")],
      )],
    )
    .declare_transition_with_actions(
      &c,
      rule!(message_equals("second log")),
      &[make_emit_counter_action("bar", metric_value(1), vec![])],
    );

  let workflow = WorkflowBuilder::new("1", &[&a, &b, &c]).build();

  let maybe_nack = setup.send_configuration_update(configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      workflows: vec![workflow],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "first log".into(),
    [("extracted".into(), AnnotatedLogField::new_custom("hello"))].into(),
    [].into(),
  );

  // Blocked due to cardinality limits on the action ID.
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "first log".into(),
    [("extracted".into(), AnnotatedLogField::new_custom("world"))].into(),
    [].into(),
  );

  // Allowed as it is a different action ID.
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "second log".into(),
    [].into(),
    [].into(),
  );

  setup.send_runtime_update();
  setup.flush_and_upload_stats();
  let stat_upload = StatsRequestHelper::new(setup.server.next_stat_upload().unwrap());

  assert_eq!(
    stat_upload.get_workflow_counter(
      "foo",
      labels!(
        "extracted" => "hello",
      )
    ),
    Some(1)
  );
  assert_eq!(
    stat_upload.get_workflow_counter(
      "foo",
      labels!(
        "extracted" => "world",
      )
    ),
    None
  );

  assert_eq!(stat_upload.get_workflow_counter("bar", labels! {}), Some(1));
  assert_eq!(stat_upload.overflows().len(), 1);
  assert_eq!(stat_upload.overflows()["foo"], 1);
}

#[test]
fn transforms_emitted_logs_according_to_filters() {
  let mut setup = Setup::new();

  setup.send_runtime_update();

  // Send down a configuration:
  //  * with a single buffer ('default') which accepts all logs
  //  * a single workflow which flushes all buffers when it sees a log with field "foo" equal to
  //    'fire workflow action!'
  //  * a filter that adds a field "foo" with value 'fire workflow action!'
  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![config_helper::default_buffer_config(
        Type::TRIGGER,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: make_workflow_config_flushing_buffer(
        "default",
        field_equals("foo", "fire workflow action!"),
      ),
      filters_configuration: vec![Filter {
        matcher: Some(message_equals("yet another message!")).into(),
        transforms: vec![set_field!(
          captured("foo") = field_value!("fire workflow action!")
        )],
        ..Default::default()
      }],
      ..Default::default()
    },
  ));

  assert!(maybe_nack.is_none());

  for _ in 0 .. 9 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "message".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "yet another message!".into(),
    [(
      "foo".into(),
      AnnotatedLogField::new_custom("do not fire workflow action!"),
    )]
    .into(),
    [].into(),
    None,
  );

  // Since there are 10 logs in the buffer at this point, we should now see an upload containing
  // 10 logs.
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    assert_eq!(log_upload.logs().len(), 10);
    assert_eq!("fire workflow action!", log_upload.logs()[9].field("foo"));
    assert_eq!(vec!["flush_action_id"], *log_upload.logs()[9].workflow_action_ids());
  });
}

#[test]
fn scrub_rules_apply_before_filters_and_workflows() {
  let mut setup = Setup::new();

  setup.send_runtime_update();

  // Send down a configuration:
  //  * a single trigger buffer ('default') which accepts all logs
  //  * a workflow which flushes the buffers when it sees "copy" equal to the scrubbed value
  //  * a filter that copies "secret" into "copy", as the `_path_template` filter does
  //  * a scrub rule that redacts "secret"
  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![config_helper::default_buffer_config(
        Type::TRIGGER,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: make_workflow_config_flushing_buffer(
        "default",
        field_equals("copy", "<redacted>"),
      ),
      filters_configuration: vec![Filter {
        matcher: Some(message_equals("copy me")).into(),
        transforms: vec![set_field!(captured("copy") = field_value!(field "secret"))],
        ..Default::default()
      }],
      scrub_rules: vec![scrub_rule(regex_match_and_substitute_field!(
        "secret",
        ".+",
        "<redacted>"
      ))],
      ..Default::default()
    },
  ));

  assert!(maybe_nack.is_none());

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "copy me".into(),
    [("secret".into(), AnnotatedLogField::new_custom("hunter2"))].into(),
    [].into(),
    None,
  );

  // The workflow only fires if the filter copied the scrubbed value, so an upload proves both
  // the ordering and that workflows see scrubbed fields.
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    let log = log_upload.logs().into_iter().find(|log| log.message() == "copy me").unwrap();
    assert_eq!("<redacted>", log.field("secret"));
    assert_eq!("<redacted>", log.field("copy"));
  });
}

#[test]
fn remote_buffer_upload() {
  let mut setup = Setup::new();

  // Send down a configuration with a trigger buffer ('default') which accepts all logs with no
  // local listeners that would cause it to trigger.
  let maybe_nack = setup.send_configuration_update(configuration_update(
    "",
    StateOfTheWorld {
      buffer_config_list: Some(BufferConfigList {
        buffer_config: vec![
          BufferConfigBuilder {
            name: "default",
            buffer_type: Type::TRIGGER,
            filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
            non_volatile_size: 100_000,
            volatile_size: 10_000,
          }
          .build(),
        ],
        ..Default::default()
      })
      .into(),
      ..Default::default()
    },
  ));

  assert!(maybe_nack.is_none());

  // Do some logging.
  for _ in 0 .. 10 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "test".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  // No logs should be uploaded at this point.
  assert_matches!(setup.server.blocking_next_log_upload(), None);

  // Trigger a remote upload with an empty buffer list. This should flush all eligible trigger
  // buffers, which in this test is only `default`.
  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffers(vec![]));

  // We receive a log upload without intent negotiation.
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
      assert_eq!(log_upload.logs().len(), 10);
      assert!(log_upload.logs().iter().all(|log| log.stream_ids().is_empty()));
      assert!(log_upload.command_id().is_none());
  });
}

#[test]
fn buffer_dump_device_command_uploads_and_reports_terminal_context() {
  assert_buffer_dump_result(false);
}

#[test]
fn buffer_dump_reports_independent_drains_and_exact_same_run_overwrites() {
  let mut setup = Setup::new();
  let payload = "x".repeat(3_000);
  let buffers = [
    BufferConfigBuilder {
      name: "rotating",
      buffer_type: Type::TRIGGER,
      filter: Some(match_message(&payload)),
      non_volatile_size: 4_096,
      volatile_size: 3_700,
    }
    .build(),
    BufferConfigBuilder {
      name: "other",
      buffer_type: Type::TRIGGER,
      filter: Some(match_message("other history")),
      non_volatile_size: 4_096,
      volatile_size: 3_700,
    }
    .build(),
  ];
  assert!(
    setup
      .send_configuration_update(configuration_update_from_parts(
        "accounting",
        ConfigurationUpdateParts {
          buffer_config: buffers.to_vec(),
          workflows: make_workflow_config_flushing_buffer(
            "rotating",
            message_equals("drain rotating")
          ),
          ..Default::default()
        },
      ))
      .is_none()
  );

  let write = |setup: &Setup, message: &str| {
    setup.log_then_flush(
      log_level::DEBUG,
      LogType::NORMAL,
      message.to_owned().into(),
      [].into(),
      [].into(),
    );
  };
  write(&setup, &payload);
  let workflow_drain_started = OffsetDateTime::now_utc().unix_timestamp_micros();
  write(&setup, "drain rotating");
  let upload = setup
    .server
    .blocking_next_log_upload()
    .expect("workflow upload");
  assert_eq!(upload.buffer_id(), "rotating");
  assert!(upload.logs().iter().any(|log| log.message() == payload));
  setup.wait_for_trigger_buffer_upload_completion("rotating");
  let workflow_drain_finished = OffsetDateTime::now_utc().unix_timestamp_micros();

  write(&setup, "other history");
  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffers(vec!["other".into()]));
  assert_eq!(
    setup.server.blocking_next_log_upload().unwrap().buffer_id(),
    "other"
  );
  setup.wait_for_trigger_buffer_upload_completion("other");

  // Only one of these payloads fits on disk. Flush between writes so the two evictions
  // happen in the disk ring, rather than dropping records in the RAM writer.
  for _ in 0 .. 3 {
    write(&setup, &payload);
  }
  let (bytes, summaries) = dump_accounting(&mut setup, &buffers);
  assert!(bytes > 0);
  assert_eq!(
    setup
      .server
      .blocking_next_log_upload()
      .unwrap()
      .logs()
      .len(),
    1
  );
  let rotating = &summaries["rotating"];
  assert_eq!(rotating.records_overwritten_since_last_drain, Some(2));
  let workflow_drain = rotating
    .last_drained_at
    .as_ref()
    .unwrap()
    .to_offset_date_time();
  assert!(
    (workflow_drain_started ..= workflow_drain_finished)
      .contains(&workflow_drain.unix_timestamp_micros())
  );
  assert!(summaries["other"].last_drained_at.is_some());
  assert_eq!(
    summaries["other"].records_overwritten_since_last_drain,
    Some(0)
  );

  let (bytes, empty) = dump_accounting(&mut setup, &buffers);
  assert_eq!(bytes, 0);
  assert_eq!(empty["other"], summaries["other"]);
  assert_ne!(empty["rotating"].last_drained_at, rotating.last_drained_at);
  assert_eq!(
    empty["rotating"].records_overwritten_since_last_drain,
    Some(0)
  );
  let (next_bytes, next_empty) = dump_accounting(&mut setup, &buffers);
  assert_eq!(next_bytes, 0);
  assert_eq!(
    next_empty, empty,
    "empty dumps must not move either baseline"
  );
}

fn dump_accounting(
  setup: &mut Setup,
  buffers: &[BufferConfig],
) -> (u64, HashMap<String, BufferDumpSummary>) {
  let id = uuid::Uuid::new_v4().to_string();
  assert!(
    setup
      .send_configuration_update(configuration_update(
        &id,
        StateOfTheWorld {
          buffer_config_list: Some(BufferConfigList {
            buffer_config: buffers.to_vec(),
            ..Default::default()
          })
          .into(),
          bdtail_configuration: Some(BdTailConfigurations {
            active_streams: vec![BdTailStream {
              stream_id: id.clone().into(),
              device_command: Some(DeviceCommandRequest {
                command_id: id.clone().into(),
                command_selector: Some(
                  builtin_command_selector(WellKnownCommandType::DUMP_DEVICE_BUFFER).unwrap()
                )
                .into(),
                ..Default::default()
              })
              .into(),
              ..Default::default()
            }],
            ..Default::default()
          })
          .into(),
          ..Default::default()
        },
      ))
      .is_none()
  );
  let accepted = setup.server.blocking_next_device_command_update().unwrap();
  assert_eq!(accepted.command_id, id);
  let Some(device_command_update::Update_type::Accepted(accepted)) = accepted.update_type else {
    panic!("expected dump acceptance");
  };
  let completed = setup.server.blocking_next_device_command_update().unwrap();
  assert_eq!(completed.command_id, id);
  let Some(device_command_update::Update_type::Completed(completed)) = completed.update_type else {
    panic!("expected dump completion");
  };
  let ids: Vec<_> = buffers.iter().map(|buffer| buffer.id.as_str()).collect();
  setup.wait_for_trigger_buffer_upload_completions(&ids);
  let summaries = completed.context.unwrap().buffer_dump_summaries;
  assert_eq!(summaries.len(), buffers.len());
  (
    accepted.total_result_bytes.unwrap(),
    summaries
      .into_iter()
      .map(|row| (row.buffer_id.clone(), row))
      .collect(),
  )
}

#[test]
fn blocking_flush_finishes_while_accounting_checkpoint_is_paused() {
  let mut setup = Setup::new();
  let buffers = [default_buffer_config(
    Type::TRIGGER,
    Some(match_message("drain me")),
  )];
  assert!(
    setup
      .send_configuration_update(configuration_update_from_parts(
        "accounting",
        ConfigurationUpdateParts {
          buffer_config: buffers.to_vec(),
          ..Default::default()
        },
      ))
      .is_none()
  );
  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "drain me".into(),
    [].into(),
    [].into(),
  );
  let (bytes, _) = dump_accounting(&mut setup, &buffers);
  assert!(bytes > 0);

  let paused = setup.pause_next_buffer_checkpoint();
  setup
    .logger_handle
    .flush_state_with_result(Block::No)
    .unwrap();
  let resume = paused
    .recv_timeout(5.std_seconds())
    .expect("checkpoint worker reached gate");
  let flush_result = setup.logger_handle.flush_state_with_result(Block::Yes {
    timeout: 5.std_seconds(),
    poll_callback: None,
  });
  resume.send(()).expect("checkpoint worker still paused");
  flush_result.expect("blocking flush must not wait for the accounting worker");
}

#[test]
fn custom_device_command_returns_a_buffer_dump_attachment() {
  assert_buffer_dump_result(true);
}

fn assert_buffer_dump_result(wrapped: bool) {
  let mut setup = Setup::new();
  let selector = if wrapped {
    setup
      .logger_handle
      .register_command(CommandRegistration::Registered(
        "wrapped_dump".into(),
        Arc::new(TestDeviceCommandHandler {
          result: Mutex::new(Some(CommandResult::BuiltinAttachment {
            fields: [("caller".into(), "wrapper".into())].into(),
            command_type: WellKnownCommandType::DUMP_DEVICE_BUFFER as i32,
            arguments: HashMap::new(),
          })),
        }),
      ))
      .unwrap();
    WorkflowCommandSelector {
      command_selector: Some(
        workflow_command_selector::Command_selector::RegisteredCommand(
          workflow_command_selector::RegisteredCommand {
            registered_command_id: "wrapped_dump".into(),
            ..Default::default()
          },
        ),
      ),
      ..Default::default()
    }
  } else {
    builtin_command_selector(WellKnownCommandType::DUMP_DEVICE_BUFFER).unwrap()
  };
  let command_id = "a51bce65-a56f-46ac-a1a1-3bcc3a4b6a1e";
  let buffer_config = BufferConfigBuilder {
    name: "default",
    buffer_type: Type::TRIGGER,
    filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
    non_volatile_size: 100_000,
    volatile_size: 10_000,
  }
  .build();

  assert!(
    setup
      .send_configuration_update(configuration_update(
        "",
        StateOfTheWorld {
          buffer_config_list: Some(BufferConfigList {
            buffer_config: vec![buffer_config.clone()],
            ..Default::default()
          })
          .into(),
          ..Default::default()
        },
      ))
      .is_none()
  );
  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "buffered before command".into(),
    [].into(),
    [].into(),
  );

  assert!(
    setup
      .send_configuration_update(configuration_update(
        "command",
        StateOfTheWorld {
          buffer_config_list: Some(BufferConfigList {
            buffer_config: vec![buffer_config],
            ..Default::default()
          })
          .into(),
          bdtail_configuration: Some(BdTailConfigurations {
            active_streams: vec![BdTailStream {
              stream_id: command_id.into(),
              device_command: Some(DeviceCommandRequest {
                command_id: command_id.into(),
                command_selector: Some(selector).into(),
                ..Default::default()
              })
              .into(),
              ..Default::default()
            }],
            ..Default::default()
          })
          .into(),
          ..Default::default()
        },
      ))
      .is_none()
  );

  let accepted_total_result_bytes = match setup.server.blocking_next_device_command_update() {
    Some(DeviceCommandUpdate {
      command_id: received_command_id,
      update_sequence_number: 1,
      update_type: Some(device_command_update::Update_type::Accepted(accepted)),
      ..
    }) if received_command_id == command_id => accepted
      .total_result_bytes
      .expect("buffer dump accepted total"),
    update => panic!("unexpected device command accepted update: {update:?}"),
  };
  let dump = setup.server.blocking_next_log_upload().unwrap();
  let dump_logs = dump.logs();
  let dumped_count = u64::try_from(dump_logs.len()).unwrap();
  assert!(
    dump_logs
      .iter()
      .any(|log| log.message() == "buffered before command")
  );
  assert!(dump_logs.iter().all(|log| {
    matches!(
      log.message(),
      "buffered before command" | COMMAND_START_MESSAGE
    ) && log.stream_ids() == &[command_id]
  }));
  assert_eq!(dump.proto_log_payload_bytes(), accepted_total_result_bytes);
  assert_eq!(dump.command_id(), Some(command_id));
  assert_matches!(setup.server.blocking_next_device_command_update(), Some(DeviceCommandUpdate {
    command_id: received_command_id,
    update_sequence_number: 2,
    update_type: Some(device_command_update::Update_type::Completed(completed)),
    ..
  }) => {
    assert_eq!(received_command_id.as_str(), command_id);
    assert!(!completed.output_truncated);
    assert_eq!(completed.context.fields.get("caller").map(Data::string_data), wrapped.then_some("wrapper"));
    assert_matches!(
      completed.context.as_ref().and_then(|context| context.fields.get("uploaded_log_count")),
      Some(value) if value.data_type == Some(Data_type::IntData(dumped_count))
    );
    assert_matches!(
      completed.attachment.as_ref().and_then(|attachment| attachment.attachment_type.as_ref()),
      Some(device_command_update::completed::attachment::Attachment_type::LogBatches(batches))
        if batches.total_result_bytes == accepted_total_result_bytes
    );
  });
  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });
  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffers(vec![]));
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    let mut lifecycle_logs: Vec<_> = dump_logs.into_iter()
      .filter(|log| log.message() == COMMAND_START_MESSAGE).collect();
    let remaining = log_upload.logs();
    let end = remaining.iter().find(|log| log.message() == COMMAND_OUTCOME_MESSAGE).unwrap();
    assert_eq!(end.field(LOG_FIELD_NAME_RESULT), SPAN_RESULT_SUCCESS);
    assert_eq!(
      end
        .typed_fields()
        .into_iter()
        .find(|(key, _)| key == "uploaded_log_count")
        .map(|(_, value)| value),
      Some(DataValue::U64(dumped_count))
    );
    assert_eq!(
      end.field(LOG_FIELD_NAME_COMMAND_DETAILS),
      if wrapped {
        r#"{"key":"wrapped_dump","args":{}}"#
      } else {
        r#"{"key":"dump_device_buffer","args":{}}"#
      },
    );
    lifecycle_logs.extend(remaining);
    assert_command_span_pair(&lifecycle_logs, Some(command_id));
  });
}

#[test]
fn buffer_dump_device_command_bypasses_generic_lookback() {
  let mut setup = Setup::new();
  let command_id = "0f6a4eeb-0575-40df-8b5c-69c7b09d386c";
  let buffer_config = BufferConfigBuilder {
    name: "default",
    buffer_type: Type::TRIGGER,
    filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
    non_volatile_size: 100_000,
    volatile_size: 10_000,
  }
  .build();

  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::SendRuntime(make_update(
      vec![(
        bd_runtime::runtime::log_upload::FlushBufferLookbackWindow::path(),
        ValueKind::Int(1.minutes().whole_milliseconds().try_into().unwrap()),
      )],
      "lookback".to_string(),
    )));
  let (_, ack) = setup.server.blocking_next_runtime_ack();
  assert!(ack.nack.is_none());
  assert!(
    setup
      .send_configuration_update(configuration_update(
        "",
        StateOfTheWorld {
          buffer_config_list: Some(BufferConfigList {
            buffer_config: vec![buffer_config.clone()],
            ..Default::default()
          })
          .into(),
          ..Default::default()
        },
      ))
      .is_none()
  );
  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "expired before command".into(),
    [].into(),
    [].into(),
    Some(LogAttributesOverrides::OccurredAt(
      datetime!(2023-10-01 00:00:00 UTC),
    )),
  );
  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });

  assert!(
    setup
      .send_configuration_update(configuration_update(
        "command",
        StateOfTheWorld {
          buffer_config_list: Some(BufferConfigList {
            buffer_config: vec![buffer_config],
            ..Default::default()
          })
          .into(),
          bdtail_configuration: Some(BdTailConfigurations {
            active_streams: vec![BdTailStream {
              stream_id: command_id.into(),
              device_command: Some(DeviceCommandRequest {
                command_id: command_id.into(),
                command_selector: builtin_command_selector(
                  WellKnownCommandType::DUMP_DEVICE_BUFFER
                ),
                ..Default::default()
              })
              .into(),
              ..Default::default()
            }],
            ..Default::default()
          })
          .into(),
          ..Default::default()
        },
      ))
      .is_none()
  );

  assert_matches!(
    setup.server.blocking_next_device_command_update(),
    Some(DeviceCommandUpdate {
      update_sequence_number: 1,
      update_type: Some(device_command_update::Update_type::Accepted(_)),
      ..
    })
  );
  let dump = setup.server.blocking_next_log_upload().unwrap();
  let logs = dump.logs();
  let dumped_count = u64::try_from(logs.len()).unwrap();
  assert!(
    logs
      .iter()
      .any(|log| log.message() == "expired before command")
  );
  assert!(logs.iter().all(|log| {
    matches!(
      log.message(),
      "expired before command" | COMMAND_START_MESSAGE
    ) && log.stream_ids() == &[command_id]
  }));
  assert_eq!(dump.command_id(), Some(command_id));
  assert_matches!(setup.server.blocking_next_device_command_update(), Some(DeviceCommandUpdate {
    update_sequence_number: 2,
    update_type: Some(device_command_update::Update_type::Completed(completed)),
    ..
  }) => {
    assert!(!completed.output_truncated);
    assert_matches!(
      completed.context.as_ref().and_then(|context| context.fields.get("uploaded_log_count")),
      Some(value) if value.data_type == Some(Data_type::IntData(dumped_count))
    );
    assert_matches!(
      completed.attachment.as_ref().and_then(|attachment| attachment.attachment_type.as_ref()),
      Some(device_command_update::completed::attachment::Attachment_type::LogBatches(_))
    );
  });
}

fn custom_device_command_configuration(
  command_id: &str,
  registered_command_id: &str,
) -> bd_proto::protos::client::api::ConfigurationUpdate {
  custom_device_command_configuration_with_arguments(
    command_id,
    registered_command_id,
    HashMap::new(),
  )
}

fn with_command_outcome_buffer(
  mut configuration: bd_proto::protos::client::api::ConfigurationUpdate,
) -> bd_proto::protos::client::api::ConfigurationUpdate {
  let Some(Update_type::StateOfTheWorld(sow)) = &mut configuration.update_type else {
    panic!("expected state-of-the-world command configuration");
  };
  sow.buffer_config_list = Some(BufferConfigList {
    buffer_config: vec![default_buffer_config(
      Type::TRIGGER,
      Some(BufferLogMatcher {
        match_type: Some(Match_type::BaseMatcher(BaseLogMatcher {
          match_type: Some(base_log_matcher::Match_type::TypeMatch(
            base_log_matcher::TypeMatch {
              type_: LogType::SPAN as u32,
              ..Default::default()
            },
          )),
          ..Default::default()
        })),
        ..Default::default()
      }),
    )],
    ..Default::default()
  })
  .into();
  configuration
}

fn assert_command_span_pair(logs: &[WrappedLog], expected_id: Option<&str>) {
  assert_eq!(logs.len(), 2);
  let start = &logs[0];
  let end = &logs[1];
  assert_eq!(start.message(), COMMAND_START_MESSAGE);
  assert_eq!(end.message(), COMMAND_OUTCOME_MESSAGE);
  assert_eq!(start.field(LOG_FIELD_NAME_SPAN_TYPE), SPAN_TYPE_START);
  assert_eq!(end.field(LOG_FIELD_NAME_SPAN_TYPE), SPAN_TYPE_END);
  assert_eq!(
    start.field(LOG_FIELD_NAME_SPAN_ID),
    end.field(LOG_FIELD_NAME_SPAN_ID)
  );
  assert_ne!(start.field(LOG_FIELD_NAME_SPAN_ID), "");
  assert_ne!(start.field(LOG_FIELD_NAME_COMMAND_DETAILS), "");
  assert_eq!(
    start.field(LOG_FIELD_NAME_COMMAND_DETAILS),
    end.field(LOG_FIELD_NAME_COMMAND_DETAILS),
  );
  if let Some(expected_id) = expected_id {
    assert_eq!(start.field(LOG_FIELD_NAME_SPAN_ID), expected_id);
  }
  assert_eq!(start.session_id(), end.session_id());
  for log in logs {
    assert_eq!(log.log_type(), LogType::SPAN);
    assert_eq!(
      log.field(LOG_FIELD_NAME_SPAN_NAME),
      SPAN_NAME_DEVICE_COMMAND
    );
  }
  assert!(!start.has_field(LOG_FIELD_NAME_DURATION_MS));
  assert!(!start.has_field(LOG_FIELD_NAME_RESULT));
  assert!(start.command_attachment().is_none());
  assert!(
    end
      .field(LOG_FIELD_NAME_DURATION_MS)
      .parse::<f64>()
      .unwrap()
      >= 0.0
  );
}

fn builtin_command_selector(
  type_: impl Into<EnumOrUnknown<WellKnownCommandType>>,
) -> protobuf::MessageField<WorkflowCommandSelector> {
  Some(WorkflowCommandSelector {
    command_selector: Some(workflow_command_selector::Command_selector::BuiltinCommand(
      workflow_command_selector::BuiltinCommand {
        type_: type_.into(),
        ..Default::default()
      },
    )),
    ..Default::default()
  })
  .into()
}

fn custom_device_command_configuration_with_arguments(
  command_id: &str,
  registered_command_id: &str,
  arguments: HashMap<String, Data>,
) -> bd_proto::protos::client::api::ConfigurationUpdate {
  configuration_update(
    "custom-command",
    StateOfTheWorld {
      bdtail_configuration: Some(BdTailConfigurations {
        active_streams: vec![BdTailStream {
          stream_id: command_id.to_string().into(),
          device_command: Some(DeviceCommandRequest {
            command_id: command_id.to_string().into(),
            command_selector: Some(WorkflowCommandSelector {
              command_selector: Some(
                workflow_command_selector::Command_selector::RegisteredCommand(
                  workflow_command_selector::RegisteredCommand {
                    registered_command_id: registered_command_id.to_string(),
                    ..Default::default()
                  },
                ),
              ),
              arguments,
              ..Default::default()
            })
            .into(),
            ..Default::default()
          })
          .into(),
          ..Default::default()
        }],
        ..Default::default()
      })
      .into(),
      ..Default::default()
    },
  )
}

fn workflow_command_rule(registered_command_id: &str) -> Rule {
  workflow_command_rule_with_arguments(registered_command_id, HashMap::new())
}

fn workflow_command_rule_with_arguments(
  registered_command_id: &str,
  arguments: HashMap<String, Data>,
) -> Rule {
  Rule {
    rule_type: Some(Rule_type::MatchRunCommand(MatchRunCommand {
      command_selector: Some(WorkflowCommandSelector {
        command_selector: Some(
          workflow_command_selector::Command_selector::RegisteredCommand(
            workflow_command_selector::RegisteredCommand {
              registered_command_id: registered_command_id.to_string(),
              ..Default::default()
            },
          ),
        ),
        arguments,
        ..Default::default()
      })
      .into(),
      minimum_execution_interval: Some(protobuf::well_known_types::duration::Duration {
        seconds: 60,
        ..Default::default()
      })
      .into(),
      ..Default::default()
    })),
    ..Default::default()
  }
}

fn workflow_screenshot_command_rule() -> Rule {
  workflow_builtin_command_rule(WellKnownCommandType::TAKE_SCREENSHOT)
}

fn workflow_builtin_command_rule(type_: impl Into<EnumOrUnknown<WellKnownCommandType>>) -> Rule {
  Rule {
    rule_type: Some(Rule_type::MatchRunCommand(MatchRunCommand {
      command_selector: builtin_command_selector(type_),
      minimum_execution_interval: Some(protobuf::well_known_types::duration::Duration {
        seconds: 60,
        ..Default::default()
      })
      .into(),
      ..Default::default()
    })),
    ..Default::default()
  }
}

fn screenshot_device_command_configuration(
  command_id: &str,
) -> bd_proto::protos::client::api::ConfigurationUpdate {
  builtin_device_command_configuration(command_id, WellKnownCommandType::TAKE_SCREENSHOT)
}

fn builtin_device_command_configuration(
  command_id: &str,
  type_: impl Into<EnumOrUnknown<WellKnownCommandType>>,
) -> bd_proto::protos::client::api::ConfigurationUpdate {
  configuration_update(
    "screenshot-command",
    StateOfTheWorld {
      bdtail_configuration: Some(BdTailConfigurations {
        active_streams: vec![BdTailStream {
          stream_id: command_id.to_string().into(),
          device_command: Some(DeviceCommandRequest {
            command_id: command_id.to_string().into(),
            command_selector: builtin_command_selector(type_),
            ..Default::default()
          })
          .into(),
          ..Default::default()
        }],
        ..Default::default()
      })
      .into(),
      ..Default::default()
    },
  )
}

//
// CommandMetadata
//

struct CommandMetadata;

impl Metadata for CommandMetadata {
  fn sdk_version(&self) -> &'static str {
    EmptyMetadata.sdk_version()
  }

  fn platform(&self) -> &Platform {
    EmptyMetadata.platform()
  }

  fn os(&self) -> String {
    EmptyMetadata.os()
  }

  fn device_id(&self) -> String {
    EmptyMetadata.device_id()
  }

  fn collect_inner(&self) -> HashMap<String, String> {
    [("custom".to_string(), "not-command-metadata".to_string())].into()
  }

  fn command_artifact_metadata(&self) -> HashMap<String, String> {
    [
      ("platform".to_string(), "apple".to_string()),
      ("app_id".to_string(), "io.bitdrift.test".to_string()),
      ("app_version".to_string(), "01.2".to_string()),
      ("_build_number".to_string(), "0007".to_string()),
    ]
    .into()
  }
}

fn command_state_metadata() -> HashMap<String, Data> {
  CommandMetadata
    .command_artifact_metadata()
    .into_iter()
    .map(|(key, value)| {
      (
        key,
        Data {
          data_type: Some(Data_type::StringData(value)),
          ..Default::default()
        },
      )
    })
    .collect()
}

fn assert_single_fragment_upload(
  setup: &mut Setup,
  begin: &UploadArtifactRequest,
  expected: &[u8],
) {
  assert_eq!(begin.chunk_index, None);
  assert_eq!(begin.contents.as_slice(), b"");
  assert_eq!(begin.chunks.len(), 1);
  let fragment = setup.server.blocking_next_artifact_upload().unwrap();
  assert_eq!(fragment.artifact_id, begin.artifact_id);
  assert_eq!(fragment.command_id, begin.command_id);
  assert_eq!(fragment.chunk_index, Some(0));
  assert_eq!(fragment.logical_bytes, begin.logical_bytes);
  assert_eq!(fragment.chunks, []);
  let mut decoder = ZlibDecoder::new(Vec::new());
  decoder.write_all(&fragment.contents).unwrap();
  assert_eq!(decoder.finish().unwrap(), expected);
}

#[test]
fn screenshot_device_command_stages_correlated_attachment() {
  let command_id = "d4a6e1e7-4bf8-434e-b42b-fde1a3d9d0cb";
  let screenshot = vec![0xff, 0xd8, 1, 2, 3, 0xff, 0xd9];
  let mut setup = Setup::new_with_options(SetupOptions {
    static_metadata: Arc::new(CommandMetadata),
    ..Default::default()
  });
  setup
    .logger_handle
    .register_command(CommandRegistration::Builtin {
      command_type: WellKnownCommandType::TAKE_SCREENSHOT as i32,
      key: "take_screenshot".into(),
      artifact_type_id: "screenshot".into(),
      timeout: None,
      handler: Arc::new(TestScreenshotTarget {
        results: Mutex::new(VecDeque::from([Ok(screenshot.clone())])),
      }),
    })
    .unwrap();

  assert!(
    setup
      .send_configuration_update(with_command_outcome_buffer(
        screenshot_device_command_configuration(command_id)
      ))
      .is_none()
  );
  let artifact = assert_matches!(
    setup.server.blocking_next_artifact_upload(),
    Some(artifact) => {
      assert_eq!(artifact.command_id.as_deref(), Some(command_id));
      assert_eq!(artifact.type_id, "screenshot");
      assert_eq!(artifact.state_metadata, command_state_metadata());
      assert_eq!(
        artifact.payload_encoding.enum_value_or_default(),
        ArtifactPayloadEncoding::ARTIFACT_PAYLOAD_ENCODING_ZLIB
      );
      artifact
    }
  );
  assert_single_fragment_upload(&mut setup, &artifact, &screenshot);
  let artifact_id = artifact.artifact_id;
  assert_matches!(
    setup.server.blocking_next_device_command_update(),
    Some(DeviceCommandUpdate {
      command_id: received_command_id,
      update_sequence_number: 1,
      update_type: Some(device_command_update::Update_type::Completed(completed)),
      ..
    }) if received_command_id == command_id => {
      assert_matches!(
        completed.attachment.as_ref().and_then(|attachment| attachment.attachment_type.as_ref()),
        Some(device_command_update::completed::attachment::Attachment_type::Artifact(artifact))
          if artifact.artifact_id == artifact_id
      );
    }
  );
  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });
  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffers(vec![]));
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    let logs = log_upload.logs();
    assert_command_span_pair(&logs, Some(command_id));
    let log = &logs[1];
    assert_eq!(log.message(), COMMAND_OUTCOME_MESSAGE);
    assert_eq!(log.field(LOG_FIELD_NAME_RESULT), SPAN_RESULT_SUCCESS);
    assert_eq!(
      log.field(LOG_FIELD_NAME_COMMAND_DETAILS),
      r#"{"key":"take_screenshot","args":{}}"#,
    );
    let attachment = log.command_attachment().unwrap();
    assert_eq!(attachment.artifact_id, artifact_id);
    assert_eq!(attachment.content_type, "image/jpeg");
    assert_eq!(attachment.source.enum_value().unwrap(), AttachmentSource::DIRECT_COMMAND);
    assert_eq!(attachment.size_bytes, u64::try_from(screenshot.len()).unwrap());
  });
}

#[test]
fn screenshot_device_command_reports_platform_handler_failures() {
  let capture_command_id = "b4a6e1e7-4bf8-434e-b42b-fde1a3d9d0cb";
  let invalid_image_command_id = "c4a6e1e7-4bf8-434e-b42b-fde1a3d9d0cb";
  let mut setup = Setup::new();
  setup
    .logger_handle
    .register_command(CommandRegistration::Builtin {
      command_type: WellKnownCommandType::TAKE_SCREENSHOT as i32,
      key: "take_screenshot".into(),
      artifact_type_id: "screenshot".into(),
      timeout: None,
      handler: Arc::new(TestScreenshotTarget {
        results: Mutex::new(VecDeque::from([
          Err("capture failed".to_string()),
          Err("screenshot is not a JPEG image".to_string()),
        ])),
      }),
    })
    .unwrap();

  for (command_id, expected_error) in [
    (capture_command_id, "capture failed"),
    (invalid_image_command_id, "screenshot is not a JPEG image"),
  ] {
    assert!(
      setup
        .send_configuration_update(with_command_outcome_buffer(
          screenshot_device_command_configuration(command_id)
        ))
        .is_none()
    );
    assert_matches!(
      setup.server.blocking_next_device_command_update(),
      Some(DeviceCommandUpdate {
        command_id: received_command_id,
        update_sequence_number: 1,
        update_type: Some(device_command_update::Update_type::Failed(failed)),
        ..
      }) if received_command_id == command_id => {
        assert_eq!(failed.failure_message.as_deref(), Some(expected_error));
      }
    );
    setup.logger_handle.flush_state(Block::Yes {
      timeout: 15.std_seconds(),
      poll_callback: None,
    });
    setup
      .current_api_stream()
      .blocking_stream_action(StreamAction::FlushBuffers(vec![]));
    assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
      let logs = log_upload.logs();
      assert_command_span_pair(&logs, Some(command_id));
      let log = &logs[1];
      assert_eq!(log.message(), COMMAND_OUTCOME_MESSAGE);
      assert_eq!(log.field(LOG_FIELD_NAME_RESULT), SPAN_RESULT_FAILURE);
      assert_eq!(log.field(LOG_FIELD_NAME_COMMAND_MESSAGE), expected_error);
    });
  }
}

#[test]
fn registered_custom_device_command_completes_without_attachment() {
  let command_id = "5164d8d6-72b1-4b57-8d6f-997633e3f54a";
  let registered_command_id = "com.example.capture";
  let handler: Arc<dyn RegisteredCommandHandler> = Arc::new(TestDeviceCommandHandler {
    result: Mutex::new(Some(CommandResult::Completed {
      fields: [("result".into(), "completed".into())].into(),
      attachment: None,
    })),
  });
  let mut setup = Setup::new_with_options(SetupOptions {
    command_handlers: [(registered_command_id.to_string(), handler)].into(),
    ..Default::default()
  });

  assert!(
    setup
      .send_configuration_update(with_command_outcome_buffer(
        custom_device_command_configuration(command_id, registered_command_id)
      ))
      .is_none()
  );
  assert_matches!(setup.server.blocking_next_device_command_update(), Some(DeviceCommandUpdate {
    update_sequence_number: 1,
    update_type: Some(device_command_update::Update_type::Completed(completed)),
    ..
  }) => {
    assert_matches!(
      completed.context.as_ref().and_then(|context| context.fields.get("result")),
      Some(value) if value.data_type == Some(Data_type::StringData("completed".to_string()))
    );
    assert_matches!(
      completed.attachment.as_ref().and_then(|attachment| attachment.attachment_type.as_ref()),
      Some(device_command_update::completed::attachment::Attachment_type::None(_))
    );
  });
  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });
  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffers(vec![]));
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    let logs = log_upload.logs();
    assert_command_span_pair(&logs, Some(command_id));
    let log = &logs[1];
    assert_eq!(log.message(), COMMAND_OUTCOME_MESSAGE);
    assert_eq!(log.field(LOG_FIELD_NAME_RESULT), SPAN_RESULT_SUCCESS);
    assert_eq!(log.field("result"), "completed");
  });
}

#[test]
fn runtime_device_command_handlers_follow_registration_changes() {
  let registered_command_id = "com.example.runtime";
  let original = Arc::new(CountingDeviceCommandHandler {
    calls: AtomicUsize::new(0),
  });
  let replacement = Arc::new(CountingDeviceCommandHandler {
    calls: AtomicUsize::new(0),
  });
  let mut setup = Setup::new_with_options(SetupOptions {
    command_handlers: [(
      registered_command_id.to_string(),
      original.clone() as Arc<dyn RegisteredCommandHandler>,
    )]
    .into(),
    ..Default::default()
  });
  let other_handle = setup.logger.new_logger_handle();

  let command_id = "029fc247-250b-423b-bf92-2b7b84ba4923";
  assert!(
    setup
      .send_configuration_update(custom_device_command_configuration(
        command_id,
        registered_command_id
      ))
      .is_none()
  );
  assert_matches!(
    setup.server.blocking_next_device_command_update(),
    Some(DeviceCommandUpdate {
      update_sequence_number: 1,
      update_type: Some(device_command_update::Update_type::Completed(_)),
      ..
    })
  );
  assert_eq!(original.calls.load(Ordering::SeqCst), 1);

  other_handle
    .register_command(CommandRegistration::Registered(
      registered_command_id.to_string(),
      replacement.clone(),
    ))
    .unwrap();
  let command_id = "b8bc127a-9073-4c97-bcf4-2c0e6f028b93";
  assert!(
    setup
      .send_configuration_update(custom_device_command_configuration(
        command_id,
        registered_command_id
      ))
      .is_none()
  );
  assert_matches!(
    setup.server.blocking_next_device_command_update(),
    Some(DeviceCommandUpdate {
      update_sequence_number: 1,
      update_type: Some(device_command_update::Update_type::Completed(_)),
      ..
    })
  );
  assert_eq!(original.calls.load(Ordering::SeqCst), 1);
  assert_eq!(replacement.calls.load(Ordering::SeqCst), 1);

  assert!(
    setup
      .logger_handle
      .unregister_command(registered_command_id)
  );
  assert!(!other_handle.unregister_command(registered_command_id));
  let command_id = "a4b229ba-69d4-4690-89fa-cc64bb7d65fa";
  assert!(
    setup
      .send_configuration_update(custom_device_command_configuration(
        command_id,
        registered_command_id
      ))
      .is_none()
  );
  assert_matches!(setup.server.blocking_next_device_command_update(), Some(DeviceCommandUpdate {
    update_sequence_number: 1,
    update_type: Some(device_command_update::Update_type::Failed(failed)),
    ..
  }) => {
    assert_eq!(failed.failure_message.as_deref(), Some("command unknown"));
  });

  other_handle
    .register_command(CommandRegistration::Registered(
      registered_command_id.to_string(),
      replacement.clone(),
    ))
    .unwrap();
  let command_id = "d4f32d58-4270-40a7-8c61-169f506d0c45";
  assert!(
    setup
      .send_configuration_update(custom_device_command_configuration(
        command_id,
        registered_command_id
      ))
      .is_none()
  );
  assert_matches!(
    setup.server.blocking_next_device_command_update(),
    Some(DeviceCommandUpdate {
      update_sequence_number: 1,
      update_type: Some(device_command_update::Update_type::Completed(_)),
      ..
    })
  );
  assert_eq!(replacement.calls.load(Ordering::SeqCst), 2);
}

#[test]
fn runtime_device_command_keeps_selected_handler_after_unregistration() {
  let command_id = "608848fd-ac8a-4d3b-b2c1-61c28043a343";
  let registered_command_id = "com.example.in.flight";
  let (started_tx, started_rx) = mpsc::channel();
  let (continue_tx, continue_rx) = tokio::sync::oneshot::channel();
  let handler = Arc::new(BlockingDeviceCommandHandler {
    started_tx,
    continue_rx: Mutex::new(Some(continue_rx)),
  });
  let mut setup = Setup::new();
  setup
    .logger_handle
    .register_command(CommandRegistration::Registered(
      registered_command_id.to_string(),
      handler,
    ))
    .unwrap();

  assert!(
    setup
      .send_configuration_update(custom_device_command_configuration(
        command_id,
        registered_command_id
      ))
      .is_none()
  );
  started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
  assert!(
    setup
      .logger_handle
      .unregister_command(registered_command_id)
  );
  continue_tx.send(()).unwrap();
  assert_matches!(
    setup.server.blocking_next_device_command_update(),
    Some(DeviceCommandUpdate {
      update_sequence_number: 1,
      update_type: Some(device_command_update::Update_type::Completed(_)),
      ..
    })
  );
}

#[test]
fn registered_custom_device_command_delivers_arguments() {
  let command_id = "a52206b4-d8f7-4d7d-a3f4-55ded4f82f9a";
  let registered_command_id = "com.example.capture.arguments";
  let arguments = HashMap::from([
    (
      "mode".to_string(),
      Data {
        data_type: Some(Data_type::StringData("capture".to_string())),
        ..Default::default()
      },
    ),
    (
      "limit".to_string(),
      Data {
        data_type: Some(Data_type::IntData(42)),
        ..Default::default()
      },
    ),
    (
      "upload".to_string(),
      Data {
        data_type: Some(Data_type::BoolData(true)),
        ..Default::default()
      },
    ),
  ]);
  let (invoked_tx, invoked_rx) = mpsc::channel();
  let handler = Arc::new(ArgumentCapturingDeviceCommandHandler {
    arguments: Mutex::new(vec![]),
    invoked_tx,
  });
  let registered_handler: Arc<dyn RegisteredCommandHandler> = handler.clone();
  let mut setup = Setup::new_with_options(SetupOptions {
    command_handlers: [(registered_command_id.to_string(), registered_handler)].into(),
    ..Default::default()
  });

  assert!(
    setup
      .send_configuration_update(custom_device_command_configuration_with_arguments(
        command_id,
        registered_command_id,
        arguments.clone(),
      ))
      .is_none()
  );
  assert_matches!(
    setup.server.blocking_next_device_command_update(),
    Some(DeviceCommandUpdate {
      update_sequence_number: 1,
      update_type: Some(device_command_update::Update_type::Completed(_)),
      ..
    })
  );
  assert!(invoked_rx.recv_timeout(Duration::from_secs(5)).is_ok());
  assert_eq!(*handler.arguments.lock(), vec![arguments]);
}

#[test]
fn removed_device_command_id_remains_a_live_instance_tombstone() {
  let command_id = "f4b6d461-4bfe-4bc6-a8b9-3bf16d83c62e";
  let registered_command_id = "com.example.reused";
  let handler = Arc::new(CountingDeviceCommandHandler {
    calls: AtomicUsize::new(0),
  });
  let registered_handler: Arc<dyn RegisteredCommandHandler> = handler.clone();
  let mut setup = Setup::new_with_options(SetupOptions {
    command_handlers: [(registered_command_id.to_string(), registered_handler)].into(),
    ..Default::default()
  });

  for configuration in [
    custom_device_command_configuration(command_id, registered_command_id),
    configuration_update(
      "command-removed",
      StateOfTheWorld {
        bdtail_configuration: Some(BdTailConfigurations::default()).into(),
        ..Default::default()
      },
    ),
    custom_device_command_configuration(command_id, registered_command_id),
  ] {
    assert!(setup.send_configuration_update(configuration).is_none());
  }

  for _ in 0 .. 1 {
    assert_matches!(
      setup.server.blocking_next_device_command_update(),
      Some(DeviceCommandUpdate {
        update_sequence_number: 1,
        update_type: Some(device_command_update::Update_type::Completed(_)),
        ..
      })
    );
  }
  assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
  let (_, original_handshake) = setup.server.blocking_next_handshake_request().unwrap();
  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::CloseStream);
  let (_, reconnected_handshake) = setup.server.blocking_next_handshake_request().unwrap();
  assert_eq!(
    reconnected_handshake.sdk_instance_id,
    original_handshake.sdk_instance_id
  );
}

#[test]
fn registered_custom_device_command_reports_failure_context() {
  let command_id = "ca7d5b51-d97a-4a46-87c5-4d2f19332088";
  let registered_command_id = "com.example.capture.failure";
  let handler: Arc<dyn RegisteredCommandHandler> = Arc::new(TestDeviceCommandHandler {
    result: Mutex::new(Some(CommandResult::Failed {
      error: CommandError::HandlerFailed("profiling_failed".to_string()),
      fields: [("error".into(), "ERROR_FAILED_RATE_LIMIT_PROCESS".into())].into(),
    })),
  });
  let mut setup = Setup::new_with_options(SetupOptions {
    command_handlers: [(registered_command_id.to_string(), handler)].into(),
    ..Default::default()
  });

  assert!(
    setup
      .send_configuration_update(custom_device_command_configuration(
        command_id,
        registered_command_id,
      ))
      .is_none()
  );
  assert_matches!(setup.server.blocking_next_device_command_update(), Some(DeviceCommandUpdate {
    update_sequence_number: 1,
    update_type: Some(device_command_update::Update_type::Failed(failed)),
    ..
  }) => {
    let fields = &failed.context.as_ref().unwrap().fields;
    assert_eq!(failed.failure_message.as_deref(), Some("profiling_failed"));
    assert_eq!(fields["error"].string_data(), "ERROR_FAILED_RATE_LIMIT_PROCESS");
  });
}

#[test]
fn registered_custom_device_command_stages_correlated_attachment() {
  let command_id = "d4a6e1e7-4bf8-434e-b42b-fde1a3d9d0cb";
  let registered_command_id = "com.example.capture.attachment";
  let sdk_directory = Arc::new(tempfile::TempDir::with_prefix("sdk").unwrap());
  let attachment_path = tempfile::NamedTempFile::new_in(sdk_directory.path())
    .unwrap()
    .into_temp_path();
  std::fs::write(&attachment_path, b"custom-command-attachment").unwrap();
  let attachment_path = attachment_path.keep().unwrap();
  let handler: Arc<dyn RegisteredCommandHandler> = Arc::new(TestDeviceCommandHandler {
    result: Mutex::new(Some(CommandResult::Completed {
      fields: [("result".into(), "attached".into())].into(),
      attachment: Some(CommandAttachment {
        source: bd_artifact_upload::UploadSource::Path(attachment_path.file_name().unwrap().into()),
        content_type: Some("application/vnd.example.capture".to_string()),
      }),
    })),
  });
  let mut setup = Setup::new_with_options(SetupOptions {
    sdk_directory,
    static_metadata: Arc::new(CommandMetadata),
    command_handlers: [(registered_command_id.to_string(), handler)].into(),
    ..Default::default()
  });

  assert!(
    setup
      .send_configuration_update(with_command_outcome_buffer(
        custom_device_command_configuration(command_id, registered_command_id,)
      ))
      .is_none()
  );
  let artifact = assert_matches!(
    setup.server.blocking_next_artifact_upload(),
    Some(artifact) => {
      assert_eq!(artifact.command_id.as_deref(), Some(command_id));
      assert_eq!(artifact.type_id, "device_command_attachment");
      assert_eq!(artifact.state_metadata, command_state_metadata());
      assert_eq!(artifact.content_type.as_deref(), Some("application/vnd.example.capture"));
      assert_eq!(
        artifact.payload_encoding.enum_value_or_default(),
        ArtifactPayloadEncoding::ARTIFACT_PAYLOAD_ENCODING_ZLIB
      );
      artifact
    }
  );
  assert_single_fragment_upload(&mut setup, &artifact, b"custom-command-attachment");
  let artifact_id = artifact.artifact_id;
  assert_matches!(setup.server.blocking_next_device_command_update(), Some(DeviceCommandUpdate {
    update_sequence_number: 1,
    update_type: Some(device_command_update::Update_type::Completed(completed)),
    ..
  }) => {
    assert_matches!(
      completed.attachment.as_ref().and_then(|attachment| attachment.attachment_type.as_ref()),
      Some(device_command_update::completed::attachment::Attachment_type::Artifact(artifact))
        if artifact.artifact_id == artifact_id
    );
  });
  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });
  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffers(vec![]));
  let upload = setup.server.blocking_next_log_upload().unwrap();
  let logs = upload.logs();
  assert_command_span_pair(&logs, Some(command_id));
  let log = &logs[1];
  assert_eq!(log.message(), COMMAND_OUTCOME_MESSAGE);
  assert_eq!(log.field(LOG_FIELD_NAME_RESULT), SPAN_RESULT_SUCCESS);
  let attachment = log.command_attachment().unwrap();
  assert_eq!(attachment.artifact_id, artifact_id);
  assert_eq!(attachment.content_type, "application/vnd.example.capture");
  assert_eq!(
    attachment.source.enum_value().unwrap(),
    AttachmentSource::DIRECT_COMMAND
  );
  assert!(!log.has_field("_command_artifact_id"));
  assert!(!log.has_field("_command_artifact_content_type"));
  assert!(!log.has_field("_command_artifact_size_bytes"));
  assert_eq!(
    attachment.size_bytes,
    u64::try_from(b"custom-command-attachment".len()).unwrap()
  );
  assert!(!attachment_path.exists());
}

#[test]
fn serialized_configuration_dispatches_unknown_builtin_for_direct_and_workflow_commands() {
  // Not defined in WellKnownCommandType: verifies future IDs survive real config serialization.
  const FUTURE_BUILTIN_COMMAND_TYPE: i32 = 4711;
  let (invoked_tx, invoked_rx) = mpsc::channel();
  let handler = Arc::new(ArgumentCapturingDeviceCommandHandler {
    arguments: Mutex::new(vec![]),
    invoked_tx,
  });
  let mut setup = Setup::new();
  setup
    .logger_handle
    .register_command(CommandRegistration::Builtin {
      command_type: FUTURE_BUILTIN_COMMAND_TYPE,
      key: "future_platform_command".into(),
      artifact_type_id: "future_artifact".into(),
      timeout: None,
      handler: handler.clone(),
    })
    .unwrap();
  assert!(
    setup
      .send_configuration_update(builtin_device_command_configuration(
        "3a91cf11-8ad9-4096-9648-726d8a210b18",
        EnumOrUnknown::from_i32(FUTURE_BUILTIN_COMMAND_TYPE),
      ))
      .is_none()
  );
  assert_matches!(
    setup.server.blocking_next_device_command_update(),
    Some(DeviceCommandUpdate {
      update_sequence_number: 1,
      update_type: Some(device_command_update::Update_type::Completed(_)),
      ..
    })
  );
  invoked_rx.recv_timeout(Duration::from_secs(5)).unwrap();

  let terminal = state("terminal");
  let command = state("command").declare_transition(
    &terminal,
    workflow_builtin_command_rule(EnumOrUnknown::from_i32(FUTURE_BUILTIN_COMMAND_TYPE)),
  );
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));
  assert!(
    setup
      .send_configuration_update(config_helper::configuration_update_from_parts(
        "",
        ConfigurationUpdateParts {
          buffer_config: vec![default_buffer_config(
            Type::CONTINUOUS,
            make_buffer_matcher_matching_everything().into(),
          )],
          workflows: vec![WorkflowBuilder::new("workflow", &[&start, &command, &terminal]).build()],
          ..Default::default()
        },
      ))
      .is_none()
  );
  setup.upload_individual_logs();
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "start".into(),
    [].into(),
    [].into(),
  );
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "run command".into(),
    [].into(),
    [].into(),
  );
  invoked_rx.recv_timeout(Duration::from_secs(5)).unwrap();
  assert_eq!(
    *handler.arguments.lock(),
    vec![HashMap::new(), HashMap::new()]
  );
}

#[test]
fn runtime_workflow_command_uses_registered_handler() {
  let registered_command_id = "com.example.runtime.workflow";
  let (invoked_tx, invoked_rx) = mpsc::channel();
  let handler = Arc::new(ArgumentCapturingDeviceCommandHandler {
    arguments: Mutex::new(vec![]),
    invoked_tx,
  });
  let mut setup = Setup::new();
  let terminal = state("terminal");
  let command =
    state("command").declare_transition(&terminal, workflow_command_rule(registered_command_id));
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));

  assert!(
    setup
      .send_configuration_update(config_helper::configuration_update_from_parts(
        "",
        ConfigurationUpdateParts {
          buffer_config: vec![default_buffer_config(
            Type::CONTINUOUS,
            make_buffer_matcher_matching_everything().into(),
          )],
          workflows: vec![WorkflowBuilder::new("workflow", &[&start, &command, &terminal]).build()],
          ..Default::default()
        },
      ))
      .is_none()
  );
  setup.upload_individual_logs();
  setup
    .logger_handle
    .register_command(CommandRegistration::Registered(
      registered_command_id.to_string(),
      handler.clone(),
    ))
    .unwrap();

  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "start".into(),
    [].into(),
    [].into(),
  );
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "run command".into(),
    [].into(),
    [].into(),
  );

  invoked_rx.recv_timeout(Duration::from_secs(5)).unwrap();
  assert_eq!(*handler.arguments.lock(), vec![HashMap::new()]);
}

#[test]
fn workflow_command_attachment_emits_metadata_and_uploads_zlib() {
  let registered_command_id = "com.example.workflow.attachment";
  let attachment = b"workflow-command-attachment".to_vec();
  let handler: Arc<dyn RegisteredCommandHandler> = Arc::new(TestDeviceCommandHandler {
    result: Mutex::new(Some(CommandResult::Completed {
      fields: [
        ("result".into(), "attached".into()),
        ("_command_artifact_content_type".into(), "spoofed".into()),
        ("_command_artifact_size_bytes".into(), DataValue::U64(999)),
      ]
      .into(),
      attachment: Some(CommandAttachment {
        source: bd_artifact_upload::UploadSource::Bytes(attachment.clone()),
        content_type: Some("application/vnd.example.capture".to_string()),
      }),
    })),
  });
  let mut setup = Setup::new_with_options(SetupOptions {
    static_metadata: Arc::new(CommandMetadata),
    command_handlers: [(registered_command_id.to_string(), handler)].into(),
    ..Default::default()
  });
  let session_id = setup.logger_handle.session_id().unwrap();
  let terminal = state("terminal");
  let command =
    state("command").declare_transition(&terminal, workflow_command_rule(registered_command_id));
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));

  assert!(
    setup
      .send_configuration_update(config_helper::configuration_update_from_parts(
        "",
        ConfigurationUpdateParts {
          buffer_config: vec![default_buffer_config(
            Type::CONTINUOUS,
            make_buffer_matcher_matching_everything().into(),
          )],
          workflows: vec![WorkflowBuilder::new("workflow", &[&start, &command, &terminal]).build()],
          ..Default::default()
        },
      ))
      .is_none()
  );
  setup.upload_individual_logs();

  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "start".into(),
    [].into(),
    [].into(),
  );
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "run command".into(),
    [].into(),
    [].into(),
  );

  let artifact = setup.server.blocking_next_artifact_upload().unwrap();
  let artifact_id = uuid::Uuid::parse_str(&artifact.artifact_id).unwrap();
  assert_eq!(artifact.type_id, "workflow_attachment");
  assert_eq!(artifact.state_metadata, command_state_metadata());
  assert_eq!(artifact.session_id, session_id.as_ref());
  assert_eq!(artifact.command_id, None);
  assert_eq!(
    artifact.content_type.as_deref(),
    Some("application/vnd.example.capture")
  );
  assert_eq!(
    artifact.payload_encoding.enum_value_or_default(),
    ArtifactPayloadEncoding::ARTIFACT_PAYLOAD_ENCODING_ZLIB
  );
  assert_single_fragment_upload(&mut setup, &artifact, &attachment);

  let payload_path = setup
    .sdk_directory
    .path()
    .join("workflow-attachments")
    .join(format!("{artifact_id}.raw"));
  assert_eq!(
    setup.wait_for_workflow_attachment_upload_completion(),
    artifact_id
  );
  assert!(!payload_path.exists());
  let mut lifecycle_logs = Vec::new();
  for message in [
    "start",
    "run command",
    COMMAND_START_MESSAGE,
    COMMAND_OUTCOME_MESSAGE,
  ] {
    let upload = setup.server.blocking_next_log_upload().unwrap();
    let logs = upload.logs();
    assert_eq!(logs.len(), 1);
    let log = &logs[0];
    assert_eq!(log.message(), message);
    if message == COMMAND_OUTCOME_MESSAGE {
      assert_eq!(log.field(LOG_FIELD_NAME_RESULT), SPAN_RESULT_SUCCESS);
      assert_eq!(log.field("result"), "attached");
      let metadata = log.command_attachment().unwrap();
      assert_eq!(metadata.artifact_id, artifact_id.to_string());
      assert_eq!(metadata.content_type, "application/vnd.example.capture");
      assert_eq!(
        metadata.source.enum_value().unwrap(),
        AttachmentSource::WORKFLOW
      );
      assert!(!log.has_field("_command_artifact_id"));
      assert!(!log.has_field("_command_artifact_content_type"));
      assert!(!log.has_field("_command_artifact_size_bytes"));
      assert_eq!(
        metadata.size_bytes,
        u64::try_from(attachment.len()).unwrap()
      );
    }
    if message.starts_with("Command ") {
      lifecycle_logs.extend(logs);
    }
  }
  assert_command_span_pair(&lifecycle_logs, None);
}

#[test]
fn workflow_registered_command_delivers_arguments() {
  let registered_command_id = "com.example.workflow.arguments";
  let arguments = HashMap::from([
    (
      "mode".to_string(),
      Data {
        data_type: Some(Data_type::StringData("workflow".to_string())),
        ..Default::default()
      },
    ),
    (
      "rate".to_string(),
      Data {
        data_type: Some(Data_type::DoubleData(3.5)),
        ..Default::default()
      },
    ),
    (
      "upload".to_string(),
      Data {
        data_type: Some(Data_type::BoolData(false)),
        ..Default::default()
      },
    ),
  ]);
  let (invoked_tx, invoked_rx) = mpsc::channel();
  let handler = Arc::new(ArgumentCapturingDeviceCommandHandler {
    arguments: Mutex::new(vec![]),
    invoked_tx,
  });
  let registered_handler: Arc<dyn RegisteredCommandHandler> = handler.clone();
  let mut setup = Setup::new_with_options(SetupOptions {
    command_handlers: [(registered_command_id.to_string(), registered_handler)].into(),
    ..Default::default()
  });
  let terminal = state("terminal");
  let command = state("command").declare_transition(
    &terminal,
    workflow_command_rule_with_arguments(registered_command_id, arguments.clone()),
  );
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));

  assert!(
    setup
      .send_configuration_update(config_helper::configuration_update_from_parts(
        "",
        ConfigurationUpdateParts {
          buffer_config: vec![default_buffer_config(
            Type::CONTINUOUS,
            make_buffer_matcher_matching_everything().into(),
          )],
          workflows: vec![WorkflowBuilder::new("workflow", &[&start, &command, &terminal]).build()],
          ..Default::default()
        },
      ))
      .is_none()
  );
  setup.upload_individual_logs();
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "start".into(),
    [].into(),
    [].into(),
  );
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "run command".into(),
    [].into(),
    [].into(),
  );

  assert!(invoked_rx.recv_timeout(Duration::from_secs(5)).is_ok());
  assert_eq!(*handler.arguments.lock(), vec![arguments]);
}

#[test]
fn workflow_screenshot_command_uploads_attachment() {
  let screenshot = vec![0xff, 0xd8, 1, 2, 3, 0xff, 0xd9];
  let mut setup = Setup::new();
  setup
    .logger_handle
    .register_command(CommandRegistration::Builtin {
      command_type: WellKnownCommandType::TAKE_SCREENSHOT as i32,
      key: "take_screenshot".into(),
      artifact_type_id: "screenshot".into(),
      timeout: None,
      handler: Arc::new(TestScreenshotTarget {
        results: Mutex::new(VecDeque::from([Ok(screenshot.clone())])),
      }),
    })
    .unwrap();
  let session_id = setup.logger_handle.session_id().unwrap();
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_screenshot_command_rule());
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));

  assert!(
    setup
      .send_configuration_update(config_helper::configuration_update_from_parts(
        "",
        ConfigurationUpdateParts {
          buffer_config: vec![default_buffer_config(
            Type::CONTINUOUS,
            make_buffer_matcher_matching_everything().into(),
          )],
          workflows: vec![WorkflowBuilder::new("workflow", &[&start, &command, &terminal]).build()],
          ..Default::default()
        },
      ))
      .is_none()
  );
  setup.upload_individual_logs();

  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "start".into(),
    [].into(),
    [].into(),
  );
  setup.log_then_wait_for_workflow_event(
    log_level::DEBUG,
    LogType::NORMAL,
    "run command".into(),
    [].into(),
    [].into(),
  );

  let artifact = setup.server.blocking_next_artifact_upload().unwrap();
  let artifact_id = uuid::Uuid::parse_str(&artifact.artifact_id).unwrap();
  assert_eq!(artifact.type_id, "workflow_attachment");
  assert_eq!(artifact.session_id, session_id.as_ref());
  assert_eq!(artifact.content_type.as_deref(), Some("image/jpeg"));
  assert_eq!(
    artifact.payload_encoding.enum_value_or_default(),
    ArtifactPayloadEncoding::ARTIFACT_PAYLOAD_ENCODING_ZLIB
  );
  assert_single_fragment_upload(&mut setup, &artifact, &screenshot);

  let payload_path = setup
    .sdk_directory
    .path()
    .join("workflow-attachments")
    .join(format!("{artifact_id}.raw"));
  assert_eq!(
    setup.wait_for_workflow_attachment_upload_completion(),
    artifact_id
  );
  assert!(!payload_path.exists());
  let mut lifecycle_logs = Vec::new();
  for message in [
    "start",
    "run command",
    COMMAND_START_MESSAGE,
    COMMAND_OUTCOME_MESSAGE,
  ] {
    let upload = setup.server.blocking_next_log_upload().unwrap();
    let logs = upload.logs();
    assert_eq!(logs.len(), 1);
    let log = &logs[0];
    assert_eq!(log.message(), message);
    if message == COMMAND_OUTCOME_MESSAGE {
      assert_eq!(log.field(LOG_FIELD_NAME_RESULT), SPAN_RESULT_SUCCESS);
      let metadata = log.command_attachment().unwrap();
      assert_eq!(metadata.artifact_id, artifact_id.to_string());
      assert_eq!(metadata.content_type, "image/jpeg");
      assert_eq!(
        metadata.source.enum_value().unwrap(),
        AttachmentSource::WORKFLOW
      );
      assert!(!log.has_field("_command_artifact_id"));
      assert!(!log.has_field("_command_artifact_content_type"));
      assert!(!log.has_field("_command_artifact_size_bytes"));
      assert_eq!(
        metadata.size_bytes,
        u64::try_from(screenshot.len()).unwrap()
      );
    }
    if message.starts_with("Command ") {
      lifecycle_logs.extend(logs);
    }
  }
  assert_command_span_pair(&lifecycle_logs, None);
}

#[test]
fn unregistered_custom_device_command_fails_without_acceptance() {
  let command_id = "c0ee8078-e590-427e-90dd-f6d2401ca688";
  let registered_command_id = "com.example.unregistered";
  let mut setup = Setup::new();

  assert!(
    setup
      .send_configuration_update(with_command_outcome_buffer(
        custom_device_command_configuration(command_id, registered_command_id,)
      ))
      .is_none()
  );
  assert_matches!(setup.server.blocking_next_device_command_update(), Some(DeviceCommandUpdate {
    update_sequence_number: 1,
    update_type: Some(device_command_update::Update_type::Failed(failed)),
    ..
  }) => {
    assert_eq!(failed.failure_message.as_deref(), Some("command unknown"));
  });
  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });
  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffers(vec![]));
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    let logs = log_upload.logs();
    assert_command_span_pair(&logs, Some(command_id));
    let log = &logs[1];
    assert_eq!(log.message(), COMMAND_OUTCOME_MESSAGE);
    assert_eq!(log.field(LOG_FIELD_NAME_RESULT), SPAN_RESULT_FAILURE);
    assert_eq!(log.field(LOG_FIELD_NAME_COMMAND_MESSAGE), "command unknown");
  });
}

#[test]
fn device_command_dispatch_rejects_mismatched_tail_id() {
  let mut setup = Setup::new();
  let nack = setup.send_configuration_update(configuration_update(
    "command",
    StateOfTheWorld {
      bdtail_configuration: Some(BdTailConfigurations {
        active_streams: vec![BdTailStream {
          stream_id: "19dfb301-9d56-4c80-b7d5-5be1b579f472".into(),
          device_command: Some(DeviceCommandRequest {
            command_id: "4dd3d61e-4621-4d4e-97df-ed1c91d484a9".into(),
            command_selector: builtin_command_selector(WellKnownCommandType::DUMP_DEVICE_BUFFER),
            ..Default::default()
          })
          .into(),
          ..Default::default()
        }],
        ..Default::default()
      })
      .into(),
      ..Default::default()
    },
  ));

  assert_matches!(nack, Some(nack) if nack.error_details.contains("does not match BDTail"));
}

#[test]
fn cached_device_command_is_not_dispatched_after_restart() {
  let sdk_directory = Arc::new(tempfile::TempDir::with_prefix("sdk").unwrap());
  let command_id = "df5d61d9-8f5b-4bcf-aa74-46d591519045";

  {
    let mut setup = Setup::new_with_options(SetupOptions {
      sdk_directory: sdk_directory.clone(),
      ..Default::default()
    });
    assert!(
      setup
        .send_configuration_update(configuration_update(
          "command",
          StateOfTheWorld {
            bdtail_configuration: Some(BdTailConfigurations {
              active_streams: vec![BdTailStream {
                stream_id: command_id.into(),
                device_command: Some(DeviceCommandRequest {
                  command_id: command_id.into(),
                  command_selector: builtin_command_selector(
                    WellKnownCommandType::DUMP_DEVICE_BUFFER
                  ),
                  ..Default::default()
                })
                .into(),
                ..Default::default()
              }],
              ..Default::default()
            })
            .into(),
            ..Default::default()
          },
        ))
        .is_none()
    );
    assert_matches!(
      setup.server.blocking_next_device_command_update(),
      Some(DeviceCommandUpdate {
        update_sequence_number: 1,
        update_type: Some(device_command_update::Update_type::Accepted(_)),
        ..
      })
    );
    assert_matches!(
      setup.server.blocking_next_device_command_update(),
      Some(DeviceCommandUpdate {
        update_sequence_number: 2,
        update_type: Some(device_command_update::Update_type::Completed(_)),
        ..
      })
    );
  }

  let mut setup = Setup::new_with_options(SetupOptions {
    sdk_directory,
    ..Default::default()
  });
  setup.wait_for_startup_gate_ready();

  assert_matches!(setup.server.try_next_device_command_update(), None);
}

#[test]
fn remote_buffer_upload_with_streaming_matches_workflow_streaming_behavior() {
  // This is the same-process semantic baseline for the remote-command path. It proves that a
  // server-initiated flush-with-streaming behaves like the workflow-owned streaming feature in the
  // steady state: the trigger buffer is uploaded immediately, later logs are rerouted into the
  // destination continuous buffer, and the stream terminates once its log-count criterion is met.
  //
  // Gaps: this test intentionally stays away from restart recovery, multi-buffer partial success,
  // and mpsc backpressure. Those cases are covered elsewhere because they are difficult to make
  // truthful at this layer without asserting on unstable scheduling details.
  //
  // Future work for restart safety: if the harness gains a deterministic way to observe the moment
  // a remote streaming action becomes active, we can add a higher-level restart integration that
  // checks post-restart rerouting here rather than only at the lower consumer/workflow layers.
  let mut setup = Setup::new();

  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![
        default_buffer_config(
          Type::CONTINUOUS,
          make_buffer_matcher_matching_resource_logs().into(),
        ),
        BufferConfigBuilder {
          name: "trigger_buffer_id",
          buffer_type: Type::TRIGGER,
          filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
          non_volatile_size: 100_000,
          volatile_size: 10_000,
        }
        .build(),
      ],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());
  setup.wait_for_startup_gate_ready();
  setup.wait_for_startup_replay_gate_opening();

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "buffered before remote flush".into(),
    [].into(),
    [].into(),
    None,
  );

  assert_matches!(setup.server.blocking_next_log_upload(), None);

  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffersWithStreaming {
      buffers: vec!["trigger_buffer_id".to_string()],
      streaming: FlushStreaming {
        destination_streaming_buffer_ids: vec!["default".to_string()],
        termination_criteria: vec![TerminationCriterion {
          type_: Some(termination_criterion::Type::LogsCount(
            termination_criterion::LogsCount {
              max_logs_count: 10,
              ..Default::default()
            },
          )),
          ..Default::default()
        }],
        ..Default::default()
      },
    });
  // Wait until the remote action has installed its streaming route before emitting logs for it.
  setup.wait_for_remote_streaming_action_processing();

  // Activation is delivered before the originating trigger upload is marked complete. Wait for
  // that completion before exercising the steady-state streaming behavior.
  setup.wait_for_remote_streaming_trigger_upload_completion();

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.logs().len(), 1);
  });

  for _ in 0 .. 10 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "message that should be remotely streamed".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    assert_eq!(log_upload.logs().len(), 10);
  });

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "message after remote streaming termination".into(),
    [].into(),
    [].into(),
    None,
  );

  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffers(vec![
      "trigger_buffer_id".to_string(),
    ]));

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.logs().len(), 1);
  });
}

#[test]
fn remote_buffer_upload_replays_after_restart_with_blocked_response() {
  // This restart integration exercises the durable in-flight remote-upload window.
  //
  // What is being tested:
  // 1. the remote-command trigger upload is durably recorded once the server has received the log
  //    upload request but before the response comes back,
  // 2. dropping the logger in that state leaves enough on disk for a fresh process to replay the
  //    trigger upload after restart, and
  // 3. the replayed upload is visible at logger-integration level without re-sending config.
  //
  // Why the test uses a blocked response instead of a suppressed response: a blocked response
  // proves the request really made it to the server and then stalled in the in-flight state. That
  // is the narrow restart-safety window we care about here.
  //
  // Gaps: we intentionally do not assert that remote log streaming is already active after the
  // replayed upload in this integration. At this layer the replay upload, trigger-buffer unlock,
  // and remote streaming activation all happen on neighboring async boundaries, which makes a
  // post-restart streaming assertion noisy and timing-sensitive. The durable replay semantics for
  // remote streaming itself are covered below this layer by consumer/workflow tests.
  //
  // Future work for restart safety: add an explicit test hook that waits for "replayed remote
  // stream activated" after the replayed upload completes, so logger_integration can cover the
  // full end-to-end remote restart path without sleeps or scheduler assumptions.
  let mut setup = Setup::new();

  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![
        default_buffer_config(
          Type::CONTINUOUS,
          make_buffer_matcher_matching_resource_logs().into(),
        ),
        BufferConfigBuilder {
          name: "trigger_buffer_id",
          buffer_type: Type::TRIGGER,
          filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
          non_volatile_size: 100_000,
          volatile_size: 10_000,
        }
        .build(),
      ],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "buffered before remote flush".into(),
    [].into(),
    [].into(),
    None,
  );

  assert_matches!(setup.server.blocking_next_log_upload(), None);

  let _blocked_log_upload_response = setup.server.block_next_log_upload_response();
  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffersWithStreaming {
      buffers: vec!["trigger_buffer_id".to_string()],
      streaming: FlushStreaming {
        destination_streaming_buffer_ids: vec!["default".to_string()],
        termination_criteria: vec![TerminationCriterion {
          type_: Some(termination_criterion::Type::LogsCount(
            termination_criterion::LogsCount {
              max_logs_count: 10,
              ..Default::default()
            },
          )),
          ..Default::default()
        }],
        ..Default::default()
      },
    });

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.logs().len(), 1);
    assert_eq!(log_upload.logs()[0].message(), "buffered before remote flush");
    assert_eq!(log_upload.trigger_uuid(), None);
  });

  let sdk_directory = setup.sdk_directory.clone();
  drop(setup);

  let mut setup = Setup::new_with_options(SetupOptions {
    sdk_directory,
    ..Default::default()
  });

  // The stable contract at this layer is the replayed upload itself. Streaming re-activation after
  // that replay is intentionally left to lower-level tests until the harness can observe it
  // deterministically.
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.logs().len(), 1);
    assert_eq!(log_upload.logs()[0].message(), "buffered before remote flush");
    assert_eq!(log_upload.trigger_uuid(), None);
  });
}

#[test]
fn replayed_remote_upload_does_not_resurrect_stale_trigger_payload_on_later_remote_flush() {
  // This is the integration check for the restart contract behind the stale-cleanup work.
  // The primary path is still: persist the remote upload, restart, replay it, and let that replay
  // drain the old buffer contents normally. The buffer-scoped pruning we added is defense in
  // depth for cases where stale durable state survives longer than it should, not the main way a
  // healthy restart is expected to make progress.
  //
  // What this test proves:
  // 1. a remote trigger upload survives process death and is replayed after restart,
  // 2. that replay drains the pre-restart buffered data once, and
  // 3. a later same-buffer remote flush does not resurrect that stale trigger payload.
  //
  // Gap: this test intentionally does not try to pin down the narrower race where a second remote
  // flush arrives while the replayed upload is still in flight. That timing-sensitive active gate
  // behavior is covered in the lower consumer tests where we can drive the state deterministically.
  let mut setup = Setup::new();

  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![
        default_buffer_config(
          Type::CONTINUOUS,
          make_buffer_matcher_matching_resource_logs().into(),
        ),
        BufferConfigBuilder {
          name: "trigger_buffer_id",
          buffer_type: Type::TRIGGER,
          filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
          non_volatile_size: 100_000,
          volatile_size: 10_000,
        }
        .build(),
      ],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "buffered before remote flush".into(),
    [].into(),
    [].into(),
    None,
  );

  assert_matches!(setup.server.blocking_next_log_upload(), None);

  let _blocked_log_upload_response = setup.server.block_next_log_upload_response();
  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffersWithStreaming {
      buffers: vec!["trigger_buffer_id".to_string()],
      streaming: FlushStreaming {
        destination_streaming_buffer_ids: vec!["default".to_string()],
        termination_criteria: vec![TerminationCriterion {
          type_: Some(termination_criterion::Type::LogsCount(
            termination_criterion::LogsCount {
              max_logs_count: 10,
              ..Default::default()
            },
          )),
          ..Default::default()
        }],
        ..Default::default()
      },
    });

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.logs().len(), 1);
    assert_eq!(log_upload.logs()[0].message(), "buffered before remote flush");
  });

  let sdk_directory = setup.sdk_directory.clone();
  drop(setup);

  let mut setup = Setup::new_with_options(SetupOptions {
    sdk_directory,
    ..Default::default()
  });

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.logs().len(), 1);
    assert_eq!(log_upload.logs()[0].message(), "buffered before remote flush");
  });

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "buffered after restart".into(),
    [].into(),
    [].into(),
    None,
  );

  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffers(vec![
      "trigger_buffer_id".to_string(),
    ]));

  assert_matches!(setup.server.blocking_next_log_upload(), maybe_log_upload => {
    // Both outcomes are valid here. Once the replayed upload has drained the pre-restart
    // payload, the carried-over remote stream may or may not reactivate before the post-restart
    // log is written. If it does, the later explicit flush sees nothing. If it does not, the
    // later flush uploads only the post-restart payload. What must never happen is re-uploading
    // the stale pre-restart log.
    if let Some(log_upload) = maybe_log_upload {
      assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
      let messages: Vec<_> = log_upload
        .logs()
        .iter()
        .map(|log| log.message().to_string())
        .collect();
      assert_eq!(messages, vec!["buffered after restart".to_string()]);
    }
  });
}

#[test]
fn remote_buffer_upload_with_streaming_does_not_extend_active_workflow_streaming() {
  let b = state("B");
  let a = state("A").declare_transition_with_actions(
    &b,
    rule!(message_equals("start workflow stream")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      Some((vec!["default"], 10)),
      "workflow_stream_action_id",
    )],
  );

  let mut setup = Setup::new();

  let maybe_nack = setup.send_configuration_update(config_helper::configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![
        default_buffer_config(
          Type::CONTINUOUS,
          make_buffer_matcher_matching_resource_logs().into(),
        ),
        BufferConfigBuilder {
          name: "trigger_buffer_id",
          buffer_type: Type::TRIGGER,
          filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
          non_volatile_size: 100_000,
          volatile_size: 10_000,
        }
        .build(),
      ],
      workflows: vec![WorkflowBuilder::new("workflow", &[&a, &b]).build()],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "start workflow stream".into(),
    [].into(),
    [].into(),
    None,
  );

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.logs().len(), 1);
    assert_eq!(vec!["workflow_stream_action_id"], *log_upload.logs()[0].workflow_action_ids());
  });

  for _ in 0 .. 5 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "message streamed before remote duplicate".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffersWithStreaming {
      buffers: vec!["trigger_buffer_id".to_string()],
      streaming: FlushStreaming {
        destination_streaming_buffer_ids: vec!["default".to_string()],
        termination_criteria: vec![TerminationCriterion {
          type_: Some(termination_criterion::Type::LogsCount(
            termination_criterion::LogsCount {
              max_logs_count: 50,
              ..Default::default()
            },
          )),
          ..Default::default()
        }],
        ..Default::default()
      },
    });

  setup.wait_for_remote_streaming_action_processing();

  for _ in 0 .. 5 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "message streamed after remote duplicate".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    assert_eq!(log_upload.logs().len(), 10);
  });
  for _ in 0 .. 5 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "message after workflow streaming should end".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::FlushBuffers(vec![
      "trigger_buffer_id".to_string(),
    ]));

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger_buffer_id");
    assert_eq!(log_upload.logs().len(), 5, "{:?}", log_upload.logs());
    assert!(log_upload.logs().iter().all(|log| log.message() == "message after workflow streaming should end"));
  });
}

#[test]
fn continuous_and_trigger_buffer() {
  let mut setup = Setup::new();

  // Send down a configuration with a trigger buffer ('trigger')
  // which accepts all logs and a single workflow which matches for logs
  // with the 'fire!' message in order to flush the default buffer.
  // Also send down a continuous buffer which matches a smaller subset of the logs.
  let maybe_nack = setup.send_configuration_update(configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![
        default_buffer_config(
          Type::CONTINUOUS,
          make_buffer_matcher_matching_everything_except_internal_logs().into(),
        ),
        BufferConfigBuilder {
          name: "trigger",
          buffer_type: Type::TRIGGER,
          filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
          non_volatile_size: 100_000,
          volatile_size: 10_000,
        }
        .build(),
      ],
      workflows: make_workflow_config_flushing_buffer("trigger", message_equals("fire!")),
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  for _ in 0 .. 10 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "test".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    assert_eq!(log_upload.logs().len(), 10);
    assert_eq!(log_upload.logs()[0].message(), "test");
  });

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "fire!".into(),
    [].into(),
    [].into(),
    None,
  );

  // After writing this log we expect to see two uploads:
  // * from the trigger upload uploading
  // * from the continuous buffer uploading the single trigger line.

  assert_matches!(setup.server.next_log_intent(), Some(_intent));
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger");
    assert_eq!(log_upload.logs().len(), 10);
    assert_eq!(log_upload.logs()[0].message(), "test");
  });

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger");
    assert_eq!(log_upload.logs().len(), 1);
    assert_eq!(log_upload.logs()[0].message(), "fire!");
  });

  // Write an additional 9 logs to trigger an immediate continuous log batch upload, to avoid
  // waiting for the batch deadline.
  // TODO(snowp): Configurable batch timeouts or test time to better manage this kinda stuff.
  for _ in 0 .. 9 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "test".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    assert_eq!(log_upload.logs().len(), 10);
    assert_eq!(log_upload.logs()[0].message(), "fire!");
    assert_eq!(log_upload.logs()[1].message(), "test");
  });
}

#[test]
fn device_id_matching() {
  let mut setup = Setup::new();

  let device_id = setup.logger.new_logger_handle().device_id();

  // Send down a configuration with a trigger buffer ('trigger') which accepts all logs and a
  // single workflow which matches for logs with the 'fire!' message in order to flush the
  // default buffer.
  let maybe_nack = setup.send_configuration_update(configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![
        BufferConfigBuilder {
          name: "trigger",
          buffer_type: Type::TRIGGER,
          filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
          non_volatile_size: 100_000,
          volatile_size: 10_000,
        }
        .build(),
      ],
      workflows: make_workflow_config_flushing_buffer(
        "trigger",
        field_equals("_device_id", &device_id),
      ),
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  for _ in 0 .. 9 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "test".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  setup.log(
    log_level::DEBUG,
    LogType::INTERNAL_SDK,
    "fire!".into(),
    [].into(),
    [].into(),
    None,
  );

  assert_matches!(setup.server.next_log_intent(), Some(_intent));
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger");
    assert_eq!(log_upload.logs().len(), 10);

    for log in &log_upload.logs() {
      assert!(!log.has_field("device_id"));
    }
  });
}

#[test]
fn matching_on_but_not_capturing_matching_fields() {
  let mut setup = Setup::new();

  // Send down a configuration with a trigger buffer ('trigger') which accepts all logs and a
  // single workflow which matches for logs with the 'fire!' message in order to flush the
  // default buffer.
  let maybe_nack = setup.send_configuration_update(configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![
        BufferConfigBuilder {
          name: "trigger",
          buffer_type: Type::TRIGGER,
          filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
          non_volatile_size: 100_000,
          volatile_size: 10_000,
        }
        .build(),
      ],
      workflows: make_workflow_config_flushing_buffer("trigger", field_equals("key", "value")),
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  for _ in 0 .. 9 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "test".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  setup.log(
    log_level::DEBUG,
    LogType::INTERNAL_SDK,
    "fire!".into(),
    [
      (
        "_should_be_dropped_starting_with_underscore_key".into(),
        AnnotatedLogField::new_custom("should be dropped value"),
      ),
      (
        "_key".into(),
        AnnotatedLogField::new_custom("_should_be_overridden_due_to_conflict_with_ootb_field"),
      ),
      ("_key".into(), AnnotatedLogField::new_ootb("_value")),
      ("key".into(), AnnotatedLogField::new_custom("value")),
    ]
    .into(),
    [(
      "_phantom_key".into(),
      AnnotatedLogField::new_ootb("_phantom_value"),
    )]
    .into(),
    None,
  );

  // After writing this log we expect to see two uploads:
  //  1. from the trigger upload uploading
  //  2. from the continuous buffer uploading the single trigger line.
  assert_matches!(setup.server.next_log_intent(), Some(_intent));
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "trigger");
    assert_eq!(log_upload.logs().len(), 10);

    let log = &log_upload.logs()[9];
    assert_eq!(log.message(), "fire!");
    assert_eq!(log.field("key"), "value");
    assert_eq!(log.field("_key"), "_value");
    assert!(!log.has_field("_should_be_dropped_starting_with_underscore_key"));
    assert!(!log.has_field("_phantom_key"));
  });
}

#[test]
fn log_app_update() {
  let mut setup = Setup::new();

  setup.configure_stream_all_logs();

  setup.logger_handle.log_app_update(
    "1".to_string(),
    AppVersionExtra::BuildNumber("2".to_string()),
    Some(123),
    [].into(),
    time::Duration::seconds(1),
  );
  setup.logger_handle.log_app_update(
    "2".to_string(),
    AppVersionExtra::BuildNumber("3".to_string()),
    Some(123),
    [].into(),
    time::Duration::seconds(1),
  );

  for _ in 0 .. 9 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      "test".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    assert_eq!(log_upload.logs().len(), 10);

    let app_update_log = &log_upload.logs()[0];
    assert_eq!("AppUpdated", app_update_log.message());
    assert_eq!("1", app_update_log.field("_previous_app_version"));
    assert_eq!("2", app_update_log.field("_previous_build_number"));

    let test_log = &log_upload.logs()[1];
    assert_eq!("test", test_log.message());
  });
}

#[test]
fn continuous_buffer_resume_with_full_buffer() {
  let mut setup = Setup::new();

  // Start by making a simple buffer configuration with a single continuous buffer with a
  // relatively small capacity.
  let maybe_nack = setup.send_configuration_update(configuration_update(
    "",
    StateOfTheWorld {
      buffer_config_list: Some(BufferConfigList {
        buffer_config: vec![
          BufferConfigBuilder {
            name: "continuous",
            buffer_type: Type::CONTINUOUS,
            filter: make_buffer_matcher_matching_everything_except_internal_logs().into(),
            non_volatile_size: 264,
            volatile_size: 200,
          }
          .build(),
        ],
        ..Default::default()
      })
      .into(),
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  // Log a single log to the continuous buffer.
  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "test".into(),
    [].into(),
    [].into(),
  );

  // Shut down the logger. The buffer should now be "full" and only have a single log in place.

  let sdk_directory = setup.sdk_directory.clone();
  std::mem::drop(setup);

  // Restart the logger + server from the previous directory. This should resume us from a full
  // buffer.
  let mut setup = Setup::new_with_options(SetupOptions {
    sdk_directory,
    ..Default::default()
  });

  setup.upload_individual_logs();

  // Despite being full on startup the logger is able to free up space by immediately starting
  // uploading, allowing us to capture both the new and old log.
  //
  // Note that as the first log is being uploaded, the second log is stuck in the volatile buffer
  // due to the continuous buffer blocking writes into concurrent reads (and the logs pending
  // uploads are still being read). Because of this we must first complete an upload for the
  // log taking up space in the non-volatile buffer before the second log can be written to
  // disk and be considered for an upload. In prod this would fix itself due to upload deadlines
  // for pending batches, but in test we rely on setting a low batch size to avoid the extra
  // wait.

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "after startup".into(),
    [].into(),
    [].into(),
    None,
  );
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "continuous");
    assert_eq!(log_upload.logs().len(), 1);
    assert_eq!(log_upload.logs()[0].message(), "test");
  });

  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "continuous");
    assert_eq!(log_upload.logs().len(), 1);
    assert_eq!(log_upload.logs()[0].message(), "after startup");
  });
}

#[test]
fn runtime_update() {
  let mut setup = Setup::new();

  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::SendRuntime(make_update(
      vec![("test", ValueKind::Bool(true))],
      "something".to_string(),
    )));

  let (_, update) = setup.server.blocking_next_runtime_ack();
  assert_eq!(update.last_applied_version_nonce, "something");
  assert!(update.nack.is_none());

  let snapshot = setup.logger.runtime_snapshot();
  assert!(snapshot.get_bool("test", false));
}

// Verifies that stat uploading works by checking that we record stats for the number of error
// logs written (amongst other stats).
#[test]
fn stats_upload() {
  let mut setup = Setup::new();

  // Note that we need to send a configuration update due to how we propagate the counter for
  // error logs. As we add better support for log tagging this can probably be improved.
  let maybe_nack = setup.send_configuration_update(configuration_update(
    "",
    StateOfTheWorld {
      buffer_config_list: Some(BufferConfigList {
        buffer_config: vec![default_buffer_config(
          Type::TRIGGER,
          make_buffer_matcher_matching_everything().into(),
        )],
        ..Default::default()
      })
      .into(),
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  // Log error and info logs twice, other levels once.
  for level in &[
    log_level::ERROR,
    log_level::INFO,
    log_level::ERROR,
    log_level::INFO,
    log_level::TRACE,
    log_level::DEBUG,
    log_level::WARNING,
  ] {
    setup.log(
      *level,
      LogType::NORMAL,
      "log".into(),
      [].into(),
      [].into(),
      None,
    );
  }

  let stats = setup.logger.stats();

  // Create an unused stat that will not be incremented.
  let _counter = stats.scope("test").counter("unused");

  // Create one stat that is incremented.
  stats.scope("test").counter("used").inc();

  setup.send_runtime_update();
  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });
  setup.flush_and_upload_stats();
  let stat_upload = StatsRequestHelper::new(setup.server.next_stat_upload().unwrap());
  assert_eq!(
    stat_upload.get_counter("logger:logs_received", labels! {}),
    Some(7),
  );
  assert_eq!(stat_upload.get_counter("test:used", labels! {}), Some(1));
  assert_eq!(stat_upload.get_counter("test:unused", labels! {}), None);
}

// Verifies end to end processing of binary messages and fields, ensuring that the binary data
// is preserved all the way to the test server.
#[test]
fn binary_message_and_fields() {
  let mut setup = Setup::new();

  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::SendRuntime(make_update(
      vec![
        (
          bd_runtime::runtime::log_upload::BatchSizeFlag::path(),
          ValueKind::Int(1),
        ),
        (
          bd_runtime::runtime::resource_utilization::ResourceUtilizationEnabledFlag::path(),
          ValueKind::Bool(false),
        ),
      ],
      "version".to_string(),
    )));

  setup.send_configuration_update(
    make_configuration_update_with_workflow_flushing_buffer_on_anything(
      "default",
      Type::CONTINUOUS,
    ),
  );

  setup.log(
    log_level::DEBUG,
    LogType::NORMAL,
    LogMessage::Bytes(vec![1, 2, 3].into()),
    [
      ("str".into(), DataValue::String("str-data".to_string())),
      ("binary".into(), DataValue::Bytes(vec![0, 0, 0].into())),
    ]
    .into_iter()
    .map(|(key, value)| (key, AnnotatedLogField::new_ootb(value)))
    .collect(),
    [].into(),
    None,
  );
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!([1, 2, 3], log_upload.logs()[0].binary_message());
    assert_eq!("str-data", log_upload.logs()[0].field("str"));
    assert_eq!([0, 0, 0], log_upload.logs()[0].binary_field("binary"));
  });
}

#[test]
fn logs_before_cache_load() {
  let mut setup = Setup::new();

  // Write logs *before* configuration arrives.

  // These first ten logs should be continuously uploaded.
  for i in 0 .. 9 {
    let msg = i.to_string();

    setup.logger_handle.log(
      log_level::ERROR,
      LogType::NORMAL,
      msg.as_str().into(),
      [].into(),
      [].into(),
      None,
      &CaptureSession::default(),
    );
  }

  // This log should trigger a trigger buffer upload.
  setup.logger_handle.log(
    log_level::DEBUG,
    LogType::NORMAL,
    "trigger".into(),
    [].into(),
    [].into(),
    None,
    &CaptureSession::default(),
  );

  setup
    .current_api_stream()
    .blocking_stream_action(StreamAction::SendConfiguration(
      configuration_update_from_parts(
        "test",
        ConfigurationUpdateParts {
          buffer_config: vec![
            default_buffer_config(
              Type::CONTINUOUS,
              make_buffer_matcher_matching_everything().into(),
            ),
            BufferConfigBuilder {
              name: "trigger",
              buffer_type: Type::TRIGGER,
              non_volatile_size: 100_000,
              volatile_size: 10_000,
              filter: match_message("trigger").into(),
            }
            .build(),
          ],
          workflows: make_workflow_config_flushing_buffer("trigger", message_equals("trigger")),
          ..Default::default()
        },
      ),
    ));

  setup.server.blocking_next_configuration_ack();

  // At this point we should see both a trigger upload and a continuous upload.
  let mut verify_upload = || {
    assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
        match log_upload.buffer_id() {
            "trigger" => {
                assert_eq!(log_upload.logs().len(), 1);
            }
            "default" => {
            assert_eq!(log_upload.logs().len(), 10);
            for i in 0..9 {
                assert_eq!(log_upload.logs()[i].message(), i.to_string());
            }
            }
            buffer => panic!("unknown buffer {buffer}"),
        }

        log_upload
    })
  };

  verify_upload();
  verify_upload();
}

#[test]
fn runtime_caching() {
  let sdk_directory = {
    let mut setup = Setup::new();

    setup.upload_individual_logs();

    setup.sdk_directory.clone()
  };

  let state_file = sdk_directory.path().join("runtime").join("state.pb");
  assert!(
    sdk_directory
      .path()
      .join("runtime")
      .join("protobuf.pb")
      .exists()
  );
  assert!(state_file.exists());
  assert_eq!(load_cache_retry_count_from_file(&state_file).unwrap(), 0);

  let network = Box::new(NoopNetwork);
  let (_flush_tick_tx, flush_ticker) = TestTicker::new();
  let (_upload_tick_tx, upload_ticker) = TestTicker::new();

  // Start up a new logger that won't be able to connect to the server.
  {
    let store = in_memory_store();
    let device = Arc::new(bd_device::Device::new(store.clone()));

    let session = no_timeout(sdk_directory.path());
    let logger = crate::LoggerBuilder::new(InitParams {
      api_key: "foo-api-key".to_string(),
      target_domain: "https://api.bitdrift.io:443".to_string(),
      network,
      session,
      static_metadata: Arc::new(EmptyMetadata),
      initial_ootb_fields: [].into(),
      initial_custom_fields: [].into(),
      store,
      resource_utilization_target: Box::new(EmptyTarget),
      session_replay_target: Box::new(bd_test_helpers::session_replay::NoOpTarget),
      events_listener_target: Box::new(bd_test_helpers::events::NoOpListenerTarget),
      sdk_directory: sdk_directory.path().into(),
      metadata_provider: Arc::new(LogMetadata::default()),
      device,
      start_in_sleep_mode: false,
    })
    .with_client_stats_tickers_for_test(Box::new(flush_ticker), Box::new(upload_ticker))
    .build_dedicated_thread()
    .unwrap()
    .0;

    // The runtime configuration should use the cached value. As we load the cached config from
    // the event loop thread, there is a slight delay before we pick up on this cached value.

    let deadline = Instant::now().add(1.seconds());

    let mut deadline_elapsed = true;
    while Instant::now() < deadline {
      if 1
        == logger
          .runtime_snapshot()
          .get_integer(bd_runtime::runtime::log_upload::BatchSizeFlag::path(), 0)
      {
        deadline_elapsed = false;
        break;
      }
    }

    assert!(!deadline_elapsed);
    logger.shutdown(true);
  }

  assert_eq!(load_cache_retry_count_from_file(&state_file).unwrap(), 1);

  // Now start another logger with the same directory, this time going through the standard
  // handshake initialization.
  let _setup = Setup::new_with_options(SetupOptions {
    sdk_directory,
    ..Default::default()
  });

  // At this point the retry count should have been reset since we were able to verify that we
  // can connect to the backend with this runtime configuration.
  assert_eq!(load_cache_retry_count_from_file(&state_file).unwrap(), 0);
}

#[test]
fn workflow_state_change_match_advances_workflow() {
  let mut setup = Setup::new();

  setup.send_runtime_update();

  // Create a workflow that:
  // - Initial state A
  // - Transitions to B when feature flag "test_flag" is set to "enabled"
  // - B transitions to C and emits a metric when feature flag "test_flag" is set to "disabled"
  let c = state("C");
  let b = state("B").declare_transition_with_actions(
    &c,
    make_state_change_rule(
      bd_proto::protos::state::scope::StateScope::FEATURE_FLAG,
      "test_flag",
      Some("disabled"),
    ),
    &[make_emit_counter_action(
      "state_change_action",
      metric_value(42),
      vec![],
    )],
  );
  let a = state("A").declare_transition(
    &b,
    make_state_change_rule(
      bd_proto::protos::state::scope::StateScope::FEATURE_FLAG,
      "test_flag",
      Some("enabled"),
    ),
  );

  // Send down the configuration with the workflow
  let maybe_nack = setup.send_configuration_update(configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![default_buffer_config(
        Type::CONTINUOUS,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: vec![WorkflowBuilder::new("state_workflow", &[&a, &b, &c]).build()],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  // Set the feature flag to "enabled" - should transition from A to B
  setup
    .logger_handle
    .set_feature_flag_exposure("test_flag".to_string(), Some("enabled".to_string()));

  // Set the feature flag to "disabled" - should transition from B to C and emit metric
  setup
    .logger_handle
    .set_feature_flag_exposure("test_flag".to_string(), Some("disabled".to_string()));

  // The startup gate intentionally holds ordinary ingress briefly after configuration. A
  // blocking flush is also the compatibility barrier for callers that need those exposures
  // applied before reading workflow output.
  setup.logger_handle.flush_state(Block::Yes {
    timeout: 15.std_seconds(),
    poll_callback: None,
  });

  // Flush stats and verify the metric was emitted
  setup.flush_and_upload_stats();
  let stat_upload = StatsRequestHelper::new(setup.server.next_stat_upload().unwrap());
  assert_eq!(
    stat_upload.get_workflow_counter("state_change_action", labels! {}),
    Some(42),
  );
}

fn make_server_pushed_feature_flag_update(flag: &str, value: &str) -> ClientStateUpdate {
  let mut update = ClientStateUpdate::new();
  update.set_set_client_state(client_state_update::SetClientState {
    scope: bd_proto::protos::state::scope::StateScope::FEATURE_FLAG.into(),
    state_key: flag.to_string(),
    state_value: Some(bd_state::string_value(value)).into(),
    ..Default::default()
  });
  update
}

#[test]
fn workflow_log_match_uses_server_pushed_feature_flag_state() {
  let mut setup = Setup::new();

  setup.send_runtime_update();

  let b = state("B");
  let a = state("A").declare_transition_with_actions(
    &b,
    rule!(and(vec![
      message_equals("server pushed state match"),
      feature_flag_equals("server_flag", "enabled"),
    ])),
    &[make_emit_counter_action(
      "server_pushed_state_action",
      metric_value(1),
      vec![],
    )],
  );

  let mut config = configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![default_buffer_config(
        Type::CONTINUOUS,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: vec![WorkflowBuilder::new("server_pushed_state_workflow", &[&a, &b]).build()],
      ..Default::default()
    },
  );
  config
    .client_state_updates
    .push(make_server_pushed_feature_flag_update(
      "server_flag",
      "enabled",
    ));

  let maybe_nack = setup.send_configuration_update(config);
  assert!(maybe_nack.is_none());

  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "server pushed state match".into(),
    [].into(),
    [].into(),
  );

  setup.flush_and_upload_stats();
  let stat_upload = StatsRequestHelper::new(setup.server.next_stat_upload().unwrap());
  assert_eq!(
    stat_upload.get_workflow_counter("server_pushed_state_action", labels! {}),
    Some(1),
  );
}

#[test]
fn state_change_flush_scrubs_global_fields() {
  let mut setup = Setup::new();

  setup.send_runtime_update();

  // A workflow that flushes the buffer when a feature flag is set, and a scrub rule redacting a
  // global field.
  let b = state("B");
  let a = state("A").declare_transition_with_actions(
    &b,
    make_state_change_rule(
      bd_proto::protos::state::scope::StateScope::FEATURE_FLAG,
      "trigger_flush",
      Some("true"),
    ),
    &[make_flush_buffers_action(
      &["default"],
      None,
      "flush_action_id",
    )],
  );
  let maybe_nack = setup.send_configuration_update(configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![default_buffer_config(
        Type::TRIGGER,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: vec![WorkflowBuilder::new("flush_workflow", &[&a, &b]).build()],
      scrub_rules: vec![scrub_rule(regex_match_and_substitute_field!(
        "secret",
        ".+",
        "<redacted>"
      ))],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  // A field set on the logger is carried by every log, including the synthetic log a state change
  // adds when it triggers a flush.
  setup
    .logger_handle
    .add_log_field("secret".to_string(), "hunter2".into());

  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "ordinary log".into(),
    [].into(),
    [].into(),
  );

  setup
    .logger_handle
    .set_feature_flag_exposure("trigger_flush".to_string(), Some("true".to_string()));

  // Both the ordinary log and the synthetic log the state change adds carry the global field,
  // redacted.
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    let logs = log_upload.logs();
    let ordinary = logs.iter().find(|log| log.message() == "ordinary log").unwrap();
    assert_eq!(ordinary.field("secret"), "<redacted>");
    let synthetic = logs.iter().find(|log| log.message() == "State Change").unwrap();
    assert_eq!(synthetic.field("secret"), "<redacted>");
  });
}

#[test]
fn workflow_state_change_match_flush_buffers() {
  let mut setup = Setup::new();

  setup.send_runtime_update();

  // Create a workflow that flushes buffers when a feature flag is set
  let b = state("B");
  let a = state("A").declare_transition_with_actions(
    &b,
    make_state_change_rule(
      bd_proto::protos::state::scope::StateScope::FEATURE_FLAG,
      "trigger_flush",
      Some("true"),
    ),
    &[make_flush_buffers_action(
      &["default"],
      None,
      "flush_action_id",
    )],
  );

  // Send down the configuration with a trigger buffer and the workflow
  let maybe_nack = setup.send_configuration_update(configuration_update_from_parts(
    "",
    ConfigurationUpdateParts {
      buffer_config: vec![default_buffer_config(
        Type::TRIGGER,
        make_buffer_matcher_matching_everything().into(),
      )],
      workflows: vec![WorkflowBuilder::new("flush_workflow", &[&a, &b]).build()],
      ..Default::default()
    },
  ));
  assert!(maybe_nack.is_none());

  // Write some logs to the buffer
  for i in 0 .. 4 {
    setup.log(
      log_level::DEBUG,
      LogType::NORMAL,
      format!("test log {i}").into(),
      [].into(),
      [].into(),
      None,
    );
  }

  // Use blocking log for the last one to ensure all logs are written before triggering the flush
  setup.log_then_flush(
    log_level::DEBUG,
    LogType::NORMAL,
    "test log 4".into(),
    [].into(),
    [].into(),
  );

  // Set the feature flag to trigger the flush
  setup
    .logger_handle
    .set_feature_flag_exposure("trigger_flush".to_string(), Some("true".to_string()));

  // The workflow should trigger a buffer flush, which should result in an upload
  assert_matches!(setup.server.blocking_next_log_upload(), Some(log_upload) => {
    assert_eq!(log_upload.buffer_id(), "default");
    // Should have 5 regular logs + 1 synthetic "State Change" log
    assert_eq!(log_upload.logs().len(), 6);

    // Verify the last log is the synthetic state change log with the flush action ID
    let last_log = &log_upload.logs()[5];
    assert_eq!(last_log.message(), "State Change");
    assert_eq!(vec!["flush_action_id"], *last_log.workflow_action_ids());
  });
}
