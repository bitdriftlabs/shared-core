// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::{Driver, stop_worker, wait_for_configuration};
use crate::issue_report::{IssueKind, IssueReport, StackFrame};
use crate::logger::{InitialLabels, LoggerArgs, MuxTransport, SessionStrategyConfig};
use crate::types::Platform;
use bd_client_common::artifact::CLIENT_REPORT_ARTIFACT_TYPE_ID;
use bd_client_common::file::read_compressed;
use bd_logger::{AdmissionError, Block, FlushError, SdkStatusTracker, TestHooks};
use bd_proto::protos::bdtail::bdtail_config::{
  BdTailConfigurations,
  BdTailStream,
  DeviceCommandRequest,
};
use bd_proto::protos::client::api::configuration_update::StateOfTheWorld;
use bd_proto::protos::client::api::{BufferDumpSummary, device_command_update};
use bd_proto::protos::config::v1::config::{
  BufferConfig,
  BufferConfigList,
  LogMatcher,
  buffer_config,
  log_matcher,
};
use bd_proto::protos::logging::payload::{Log, LogType};
use bd_proto::protos::workflow::workflow::workflow::action::action_flush_buffers::Streaming;
use bd_proto::protos::workflow::workflow::workflow::action::action_flush_buffers::streaming::{
  TerminationCriterion,
  termination_criterion,
};
use bd_proto::protos::workflow::workflow_command::{
  WellKnownCommandType,
  WorkflowCommandSelector,
  workflow_command_selector,
};
use bd_test_helpers::config_helper::{
  BufferConfigBuilder,
  configuration_update,
  default_buffer_config,
  make_buffer_matcher_matching_everything,
  make_buffer_matcher_matching_resource_logs,
};
use bd_test_helpers::runtime::{ValueKind, make_update};
use bd_test_helpers::test_api_server::log_upload::hydrate_logs;
use bd_test_helpers::test_api_server::{ServerHandle, StreamAction, StreamHandle, start_server};
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, mpsc as std_mpsc};
use std::time::Duration;
use tempfile::TempDir;
use time::OffsetDateTime;
use tokio::sync::{Notify, mpsc};
use uuid::Uuid;

#[tokio::test(start_paused = true)]
async fn readiness_waits_for_config_and_rejects_disabled_sdk() {
  let tracker = SdkStatusTracker::new();
  let waiting = wait_for_configuration(Duration::from_secs(1), || tracker.get());
  tokio::pin!(waiting);
  // Poll through the first status check, registering the monitor's timer.
  assert!(futures::poll!(&mut waiting).is_pending());
  tracker.record_config_delivery(OffsetDateTime::UNIX_EPOCH);
  tokio::time::advance(Duration::from_millis(100)).await;
  assert!(futures::poll!(&mut waiting).is_pending());
  tracker.record_running();
  waiting.await.unwrap();
  tracker.record_disabled();
  assert_eq!(
    wait_for_configuration(Duration::from_secs(1), || tracker.get())
      .await
      .unwrap_err()
      .to_string(),
    "SDK disabled"
  );
}

#[tokio::test(start_paused = true)]
async fn readiness_times_out_without_config() {
  let tracker = SdkStatusTracker::new();
  let error = wait_for_configuration(Duration::from_secs(1), || tracker.get())
    .await
    .unwrap_err();
  assert!(error.is::<tokio::time::error::Elapsed>());
}

/// Starts a driver that uploads each log as soon as it is available and stops within the test
/// deadline.
async fn start_streaming_driver(server: &mut ServerHandle, directory: &Path) -> Driver {
  let driver = Driver::start(directory, &args(server.port)).await.unwrap();
  let stream = server.next_initialized_stream(false).await.unwrap();
  stream
    .stream_action(StreamAction::SendConfiguration(configuration_update(
      "driver-config",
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
    )))
    .await;
  server.next_configuration_ack(&stream).await;
  driver.ready(Duration::from_secs(1)).await.unwrap();
  // Upload each log as soon as it is available, using the runtime acknowledgment as a gate.
  stream
    .stream_action(StreamAction::SendRuntime(make_update(
      vec![
        ("log_uploader.batch_size", ValueKind::Int(1)),
        // A stop's explicit flush starts this interval, so the stop-time stats upload is held
        // back and only the periodic upload that follows it can send the final snapshot.
        ("stats.minimum_upload_interval_ms", ValueKind::Int(5_000)),
        ("stats.upload_flush_interval_ms", ValueKind::Int(500)),
      ],
      "driver-runtime".into(),
    )))
    .await;
  server.next_runtime_ack(&stream).await;
  driver
}

/// Receives log uploads until a log with each wanted message has arrived.
async fn next_logs(server: &mut ServerHandle, wanted: &[&str]) -> Vec<Log> {
  let mut logs = Vec::new();
  while !wanted.iter().all(|message| {
    logs
      .iter()
      .any(|log: &Log| log.message.string_data() == *message)
  }) {
    let upload = server.next_log_upload().await.unwrap();
    // Interned logs carry their persistent fields only after hydration.
    logs.extend(hydrate_logs(&upload));
  }
  logs
}

#[tokio::test]
async fn driver_preserves_sessions_timestamps_and_stops_successfully() {
  let mut server = start_server(false, None);
  let directory = TempDir::new().unwrap();
  let driver = start_streaming_driver(&mut server, directory.path()).await;
  let at = OffsetDateTime::UNIX_EPOCH + time::Duration::days(20_000);
  let first = driver.begin_session("first").unwrap();
  assert_eq!(driver.holder.current_entity_id().as_deref(), Some("first"));
  driver.log_at(
    at,
    "first event",
    [("cause".into(), "timeout".into())].into(),
  );
  let second = driver.begin_session("second").unwrap();
  assert_ne!(first, second);
  assert_eq!(driver.holder.current_entity_id().as_deref(), Some("second"));
  driver.log_at(at + time::Duration::seconds(1), "second event", [].into());
  driver.flush().await.unwrap();
  let logs = next_logs(&mut server, &["first event", "second event"]).await;
  let first_log = logs
    .iter()
    .find(|log| log.message.string_data() == "first event")
    .unwrap();
  let second_log = logs
    .iter()
    .find(|log| log.message.string_data() == "second event")
    .unwrap();
  assert_eq!(first_log.session_id, first);
  assert_eq!(second_log.session_id, second);
  assert_eq!(
    first_log.timestamp_unix_micro,
    u64::try_from(at.unix_timestamp_nanos() / 1000).unwrap()
  );
  assert_eq!(
    second_log.timestamp_unix_micro,
    first_log.timestamp_unix_micro + 1_000_000
  );
  assert_eq!(field(first_log, "cause"), "timeout");
  assert_eq!(field(first_log, "app_id"), "driver-test");
  assert_eq!(field(first_log, "app_version"), "1.2.3");
  // Exercise healthy stop directly, without pre-shutting down the SDK.
  let worker = driver.worker.abort_handle();
  driver.stop().await.unwrap();
  assert!(worker.is_finished());
  // Shutting down before the stop-time stats upload is acknowledged would leave its snapshot
  // behind.
  assert_eq!(stats_snapshot_files(directory.path()), Vec::<String>::new());
}

#[tokio::test]
async fn driver_reports_issues_in_the_current_session() {
  let mut server = start_server(false, None);
  let directory = TempDir::new().unwrap();
  let driver = start_streaming_driver(&mut server, directory.path()).await;
  driver
    .set_feature_flag("payment_sdk_v2", Some("enabled"))
    .await
    .unwrap();
  let session = driver.begin_session("crasher").unwrap();
  let report = handled_error("CheckoutError");
  driver.report_issue(&report).await.unwrap();
  driver.flush().await.unwrap();

  let upload = server.next_artifact_upload().await.unwrap();
  assert_eq!(upload.type_id, CLIENT_REPORT_ARTIFACT_TYPE_ID);
  assert_eq!(upload.chunk_index, None);
  assert_eq!(upload.contents, b"");
  assert_eq!(upload.chunks.len(), 1);
  assert_eq!(upload.session_id, session);
  assert_eq!(upload.feature_flags, []);
  let chunk = server.next_artifact_upload().await.unwrap();
  assert_eq!(chunk.artifact_id, upload.artifact_id);
  assert_eq!(chunk.chunk_index, Some(0));
  assert_eq!(
    read_compressed(&chunk.contents).unwrap(),
    report.to_bytes().unwrap()
  );
  assert!(
    chunk
      .feature_flags
      .iter()
      .any(|flag| flag.name == "payment_sdk_v2" && flag.variant.as_deref() == Some("enabled"))
  );
  let logs = next_logs(&mut server, &["AppExit"]).await;
  let exit = logs
    .iter()
    .find(|log| log.message.string_data() == "AppExit")
    .unwrap();
  assert_eq!(exit.session_id, session);
  assert_eq!(field(exit, "_app_exit_reason"), "Handled Error");
  assert_eq!(field(exit, "_app_exit_info"), "CheckoutError");
  assert_eq!(field(exit, "_crash_artifact_id"), upload.artifact_id);

  driver.stop().await.unwrap();
  let pending: Vec<_> = std::fs::read_dir(directory.path().join("report_uploads"))
    .unwrap()
    .map(|entry| entry.unwrap().file_name().into_string().unwrap())
    .filter(|name| name != "report_index.pb")
    .collect();
  assert_eq!(pending, Vec::<String>::new());
}

#[tokio::test]
async fn driver_takes_every_concurrent_issue_report() {
  let mut server = start_server(false, None);
  let directory = TempDir::new().unwrap();
  let driver = start_streaming_driver(&mut server, directory.path()).await;
  driver.begin_session("crasher").unwrap();
  // The SDK's report watcher drops notifications that arrive while one is pending, so reports
  // handed over together would otherwise time out unprocessed.
  let reports = ["FirstError", "SecondError", "ThirdError"].map(handled_error);
  let (first, second, third) = tokio::join!(
    driver.report_issue(&reports[0]),
    driver.report_issue(&reports[1]),
    driver.report_issue(&reports[2]),
  );
  first.unwrap();
  second.unwrap();
  third.unwrap();

  let mut uploaded = Vec::new();
  while uploaded.len() < reports.len() {
    let request = server.next_artifact_upload().await.unwrap();
    if let Some(index) = request.chunk_index {
      assert_eq!(index, 0);
      uploaded.push(read_compressed(&request.contents).unwrap());
    } else {
      assert_eq!(request.chunks.len(), 1);
    }
  }
  let mut expected: Vec<_> = reports
    .iter()
    .map(|report| report.to_bytes().unwrap())
    .collect();
  uploaded.sort();
  expected.sort();
  assert_eq!(uploaded, expected);
  driver.stop().await.unwrap();
}

#[tokio::test]
async fn artifact_wait_holds_until_the_report_upload_is_acknowledged() {
  let mut server = start_server(false, None);
  let directory = TempDir::new().unwrap();
  let driver = start_streaming_driver(&mut server, directory.path()).await;
  driver.begin_session("crasher").unwrap();
  let blocked = server.block_next_artifact_finalization();
  driver
    .report_issue(&handled_error("CheckoutError"))
    .await
    .unwrap();
  let begin = server.next_artifact_upload().await.unwrap();
  let chunk = server.next_artifact_upload().await.unwrap();
  assert_eq!(chunk.artifact_id, begin.artifact_id);
  assert_eq!(chunk.chunk_index, Some(0));

  // With no time to wait, the queued upload must make the wait fail instead of returning early.
  let pending = driver
    .wait_for_artifact_uploads(Duration::ZERO)
    .await
    .unwrap_err();
  assert!(
    pending
      .to_string()
      .starts_with("artifacts were not acknowledged within 0ns"),
    "{pending:#}"
  );

  blocked.release();
  driver
    .wait_for_artifact_uploads(Duration::from_secs(30))
    .await
    .unwrap();
  driver.stop().await.unwrap();
}

#[tokio::test]
async fn driver_rejects_reports_and_flags_before_ready() {
  let server = start_server(false, None);
  let directory = TempDir::new().unwrap();
  let driver = Driver::start(directory.path(), &args(server.port))
    .await
    .unwrap();
  // No configuration has been delivered, so the SDK could drop either without an error.
  let not_ready = "the SDK is not ready; await Driver::ready first";
  assert_eq!(
    driver
      .report_issue(&handled_error("EarlyError"))
      .await
      .unwrap_err()
      .to_string(),
    not_ready
  );
  assert_eq!(
    driver
      .set_feature_flag("payment_sdk_v2", None)
      .await
      .unwrap_err()
      .to_string(),
    not_ready
  );
  let worker = driver.worker.abort_handle();
  let logger = driver.holder.logger.clone();
  tokio::task::spawn_blocking(move || logger.lock().shutdown(true))
    .await
    .unwrap();
  let _flush_error = driver.stop().await;
  assert!(worker.is_finished());
}

#[tokio::test]
async fn logger_labels_are_sent_at_startup_and_replaced_on_reconnect() {
  let mut server = start_server(false, None);
  let directory = TempDir::new().unwrap();
  let mut args = args(server.port);
  args.initial_labels = InitialLabels::Set(
    [
      ("channel".into(), "beta".into()),
      ("tier".into(), "qa".into()),
    ]
    .into(),
  );
  let driver = Driver::start(directory.path(), &args).await.unwrap();

  let mut stream = server.next_initialized_stream(false).await.unwrap();
  let (_, handshake) = server.blocking_next_handshake_request().unwrap();
  let labels = &handshake.state_update.labels_update.labels;
  assert_eq!(labels.get("channel").map(String::as_str), Some("beta"));
  assert_eq!(labels.get("tier").map(String::as_str), Some("qa"));

  for labels in [
    BTreeMap::from([("channel".to_owned(), "production".to_owned())]),
    BTreeMap::new(),
  ] {
    driver.holder.replace_labels(labels.clone()).unwrap();
    stream.stream_action(StreamAction::CloseStream).await;
    stream = server.next_initialized_stream(false).await.unwrap();
    let (_, handshake) = server.blocking_next_handshake_request().unwrap();
    assert_eq!(
      handshake.state_update.labels_update.labels,
      labels.into_iter().collect()
    );
    assert!(handshake.state_update.labels_update.is_some());
  }
  driver.stop().await.unwrap();
}

fn handled_error(name: &str) -> IssueReport {
  IssueReport {
    kind: IssueKind::HandledError,
    platform: Platform::Apple,
    app_id: "driver-test".into(),
    app_version: "1.2.3".into(),
    app_build_id: "123".into(),
    name: name.into(),
    reason: "payment declined".into(),
    frames: vec![StackFrame {
      class_name: "Checkout".into(),
      symbol_name: "confirm".into(),
      file: "Checkout.swift".into(),
      line: 12,
    }],
    feature_flags: Vec::new(),
    timestamp: OffsetDateTime::UNIX_EPOCH + time::Duration::days(20_000),
  }
}

fn stats_snapshot_files(directory: &Path) -> Vec<String> {
  std::fs::read_dir(directory.join("stats_uploads"))
    .unwrap()
    .map(|entry| entry.unwrap().file_name().into_string().unwrap())
    .filter(|name| !name.starts_with("pending_aggregation_index"))
    .collect()
}

#[tokio::test]
async fn stopped_driver_reports_flush_error_and_joins_worker() {
  let server = start_server(false, None);
  let directory = TempDir::new().unwrap();
  let driver = Driver::start(directory.path(), &args(server.port))
    .await
    .unwrap();
  let logger = driver.holder.logger.clone();
  tokio::task::spawn_blocking(move || logger.lock().shutdown(true))
    .await
    .unwrap();
  assert!(matches!(
    driver
      .flush()
      .await
      .unwrap_err()
      .downcast_ref::<FlushError>(),
    Some(FlushError::Admission(AdmissionError::Closed))
  ));
  let worker = driver.worker.abort_handle();
  let error = driver.stop().await.unwrap_err();
  assert!(matches!(
    error.downcast_ref::<FlushError>(),
    Some(FlushError::Admission(AdmissionError::Closed))
  ));
  assert!(worker.is_finished());
}

fn field<'a>(log: &'a Log, key: &str) -> &'a str {
  log
    .fields
    .iter()
    .find(|field| field.key == key)
    .unwrap()
    .value()
    .string_data()
}

fn dump_buffer_fixture(id: &'static str, kind: buffer_config::Type) -> BufferConfig {
  BufferConfigBuilder {
    name: id,
    buffer_type: kind,
    non_volatile_size: 12_000,
    volatile_size: 8_000,
    filter: Some(LogMatcher {
      match_type: Some(log_matcher::Match_type::BaseMatcher(
        log_matcher::BaseLogMatcher {
          match_type: Some(log_matcher::base_log_matcher::Match_type::TypeMatch(
            log_matcher::base_log_matcher::TypeMatch {
              type_: LogType::NORMAL as u32,
              ..Default::default()
            },
          )),
          ..Default::default()
        },
      )),
      ..Default::default()
    }),
  }
  .build()
}

async fn configure_dump_driver(
  server: &mut ServerHandle,
  stream: &StreamHandle,
  buffers: &[BufferConfig],
  command_id: Option<&str>,
) {
  let bdtail_configuration = command_id.map(|id| BdTailConfigurations {
    active_streams: vec![BdTailStream {
      stream_id: id.to_owned().into(),
      device_command: Some(DeviceCommandRequest {
        command_id: id.to_owned().into(),
        command_selector: Some(WorkflowCommandSelector {
          command_selector: Some(workflow_command_selector::Command_selector::BuiltinCommand(
            workflow_command_selector::BuiltinCommand {
              type_: WellKnownCommandType::DUMP_DEVICE_BUFFER.into(),
              ..Default::default()
            },
          )),
          ..Default::default()
        })
        .into(),
        ..Default::default()
      })
      .into(),
      ..Default::default()
    }],
    ..Default::default()
  });
  stream
    .stream_action(StreamAction::SendConfiguration(configuration_update(
      command_id.unwrap_or("dump-fixture"),
      StateOfTheWorld {
        buffer_config_list: Some(BufferConfigList {
          buffer_config: buffers.to_vec(),
          ..Default::default()
        })
        .into(),
        bdtail_configuration: bdtail_configuration.into(),
        ..Default::default()
      },
    )))
    .await;
  tokio::time::timeout(
    Duration::from_secs(5),
    server.next_configuration_ack(stream),
  )
  .await
  .unwrap_or_else(|_| panic!("no configuration ACK for {command_id:?}"));
  if command_id.is_none() {
    stream
      .stream_action(StreamAction::SendRuntime(make_update(
        vec![("log_uploader.batch_size", ValueKind::Int(1))],
        Uuid::new_v4().to_string(),
      )))
      .await;
    tokio::time::timeout(Duration::from_secs(5), server.next_runtime_ack(stream))
      .await
      .expect("no runtime ACK");
  }
}

async fn manual_dump(
  server: &mut ServerHandle,
  stream: &StreamHandle,
  buffers: &[BufferConfig],
) -> (u64, BufferDumpSummary) {
  let id = Uuid::new_v4().to_string();
  configure_dump_driver(server, stream, buffers, Some(&id)).await;
  let accepted = tokio::time::timeout(Duration::from_secs(5), server.next_device_command_update())
    .await
    .expect("no dump acceptance")
    .unwrap();
  assert_eq!(accepted.command_id, id);
  let Some(device_command_update::Update_type::Accepted(accepted)) = accepted.update_type else {
    panic!("buffer dump not accepted: {accepted:?}");
  };
  let completed = tokio::time::timeout(Duration::from_secs(5), server.next_device_command_update())
    .await
    .expect("no dump completion")
    .unwrap();
  assert_eq!(completed.command_id, id);
  let Some(device_command_update::Update_type::Completed(completed)) = completed.update_type else {
    panic!("buffer dump not completed: {completed:?}");
  };
  let mut summaries = completed.context.unwrap().buffer_dump_summaries;
  assert_eq!(summaries.len(), 1);
  (accepted.total_result_bytes.unwrap(), summaries.remove(0))
}

async fn stop_dump_driver(driver: Driver) {
  // Use normal SDK shutdown without waiting on unrelated final stats and artifact uploads.
  driver.holder.logger.lock().shutdown(false);
  drop(driver.holder);
  stop_worker(driver.worker, Duration::from_secs(5))
    .await
    .unwrap();
}

struct CheckpointHook(mpsc::UnboundedSender<bool>);

impl TestHooks for CheckpointHook {
  fn buffer_checkpoint_finished(&self, written: bool) {
    self.0.send(written).unwrap();
  }
}

async fn next_checkpoint(checkpoints: &mut mpsc::UnboundedReceiver<bool>) -> bool {
  tokio::time::timeout(Duration::from_secs(5), checkpoints.recv())
    .await
    .expect("checkpoint worker did not process the flush request")
    .expect("checkpoint worker stopped")
}

async fn checkpoint_overwrites(
  server: &mut ServerHandle,
  directory: &Path,
  buffers: &[BufferConfig],
) {
  let (checkpoint_tx, mut checkpoints) = mpsc::unbounded_channel();
  let driver = Driver::start_with_test_hooks(
    directory,
    &args(server.port),
    Some(Arc::new(CheckpointHook(checkpoint_tx))),
  )
  .await
  .unwrap();
  let stream = server.next_initialized_stream(false).await.unwrap();
  configure_dump_driver(server, &stream, buffers, None).await;
  driver.ready(Duration::from_secs(5)).await.unwrap();

  driver.log_at(
    OffsetDateTime::now_utc(),
    "before the drain",
    HashMap::new(),
  );
  driver.flush().await.unwrap();
  assert!(!next_checkpoint(&mut checkpoints).await);
  let (bytes, summary) = manual_dump(server, &stream, buffers).await;
  assert!(bytes > 0);
  assert!(summary.last_drained_at.is_none());
  let _uploaded = tokio::time::timeout(Duration::from_secs(5), server.next_log_upload())
    .await
    .expect("no upload from the first dump")
    .unwrap();

  let logger = driver.holder.logger.lock().new_logger_handle();
  // Partially fill the 12 KB disk ring: it has records to evict but hasn't
  // overwritten any yet. The 8 KB volatile ring can stage each burst without dropping it.
  for i in 0 .. 6 {
    driver.log_at(
      OffsetDateTime::now_utc(),
      &format!("record warmup/{i}: {}", "x".repeat(1000)),
      HashMap::new(),
    );
  }
  driver.flush().await.unwrap();
  // A pending warm-up request could otherwise sample the final burst during its cooldown
  // and mask a missing notification from the non-blocking flush.
  assert!(!next_checkpoint(&mut checkpoints).await);

  for i in 0 .. 6 {
    driver.log_at(
      OffsetDateTime::now_utc(),
      &format!("record final/{i}: {}", "x".repeat(1000)),
      HashMap::new(),
    );
  }
  logger.flush_state_with_result(Block::No).unwrap();
  assert!(
    next_checkpoint(&mut checkpoints).await,
    "non-blocking flush did not checkpoint disk overwrites"
  );
  drop(logger);
  stop_dump_driver(driver).await;
}

#[tokio::test]
async fn nonblocking_flush_checkpoints_overwrites_for_the_next_dump_after_restart() {
  let directory = TempDir::new().unwrap();
  let mut server = start_server(false, None);
  let buffers = [dump_buffer_fixture("trigger", buffer_config::Type::TRIGGER)];
  checkpoint_overwrites(&mut server, directory.path(), &buffers).await;

  let driver = Driver::start(directory.path(), &args(server.port))
    .await
    .unwrap();
  let stream = server.next_initialized_stream(false).await.unwrap();
  configure_dump_driver(&mut server, &stream, &buffers, None).await;
  driver.ready(Duration::from_secs(5)).await.unwrap();
  let (bytes, summary) = manual_dump(&mut server, &stream, &buffers).await;
  assert!(bytes > 0);
  assert_eq!(summary.buffer_id, "trigger");
  assert!(summary.last_drained_at.is_some());
  assert!(summary.records_overwritten_since_last_drain.unwrap() > 0);
  stop_dump_driver(driver).await;
}

#[tokio::test]
async fn recreated_buffer_does_not_restore_overwrites_even_after_another_restart() {
  let directory = TempDir::new().unwrap();
  let mut server = start_server(false, None);
  let buffers = [dump_buffer_fixture("trigger", buffer_config::Type::TRIGGER)];
  checkpoint_overwrites(&mut server, directory.path(), &buffers).await;

  tokio::fs::remove_file(directory.path().join("buffers/trigger"))
    .await
    .unwrap();
  let args = args(server.port);
  let driver = Driver::start(directory.path(), &args).await.unwrap();
  let stream = server.next_initialized_stream(false).await.unwrap();
  configure_dump_driver(&mut server, &stream, &buffers, None).await;
  driver.ready(Duration::from_secs(5)).await.unwrap();
  // Reopen the recreated file in a new process without any intervening flush or drain.
  stop_dump_driver(driver).await;

  let driver = Driver::start(directory.path(), &args).await.unwrap();
  let stream = server.next_initialized_stream(false).await.unwrap();
  configure_dump_driver(&mut server, &stream, &buffers, None).await;
  driver.ready(Duration::from_secs(5)).await.unwrap();
  let (bytes, summary) = manual_dump(&mut server, &stream, &buffers).await;
  assert_eq!(bytes, 0);
  assert!(summary.last_drained_at.is_some());
  assert_eq!(summary.records_overwritten_since_last_drain, None);
  stop_dump_driver(driver).await;
}

#[derive(Default)]
struct StreamingDumpHooks {
  streaming_processed: Notify,
  routing_reply: Mutex<Option<std_mpsc::Sender<()>>>,
}

impl TestHooks for StreamingDumpHooks {
  fn remote_streaming_action_processed(&self) {
    self.streaming_processed.notify_one();
  }

  fn buffer_routing_reply_sent(&self) {
    if let Some(reply) = self.routing_reply.lock().take() {
      let _ignored = reply.send(());
    }
  }
}

async fn manual_dump_while_streaming(
  server: &mut ServerHandle,
  stream: &StreamHandle,
  buffers: &[BufferConfig],
  hooks: &StreamingDumpHooks,
) -> (u64, BufferDumpSummary) {
  let (reply_tx, reply_rx) = std_mpsc::channel();
  assert!(hooks.routing_reply.lock().replace(reply_tx).is_none());
  // Freeze the real routing deadline until the SDK replies. The blocking wait prevents
  // Tokio from auto-advancing the paused clock while the Mux exchanges network messages.
  tokio::time::pause();
  let reply = tokio::task::spawn_blocking(move || reply_rx.recv_timeout(Duration::from_secs(5)));
  let (dump, ()) = tokio::join!(manual_dump(server, stream, buffers), async {
    let result = reply.await;
    tokio::time::resume();
    result
      .unwrap()
      .expect("SDK did not reply to the routing inspection");
  });
  dump
}

#[tokio::test]
async fn logger_cli_dump_reports_continuous_routing_without_taking_streamed_records() {
  let directory = TempDir::new().unwrap();
  let mut server = start_server(false, None);
  let continuous = default_buffer_config(
    buffer_config::Type::CONTINUOUS,
    make_buffer_matcher_matching_resource_logs().into(),
  );
  let buffers = [
    dump_buffer_fixture("trigger", buffer_config::Type::TRIGGER),
    continuous,
  ];
  let hooks = Arc::new(StreamingDumpHooks::default());
  let driver =
    Driver::start_with_test_hooks(directory.path(), &args(server.port), Some(hooks.clone()))
      .await
      .unwrap();
  let stream = server.next_initialized_stream(false).await.unwrap();
  configure_dump_driver(&mut server, &stream, &buffers, None).await;
  driver.ready(Duration::from_secs(5)).await.unwrap();

  driver.log_at(OffsetDateTime::now_utc(), "history", HashMap::new());
  driver.flush().await.unwrap();
  stream
    .stream_action(StreamAction::FlushBuffersWithStreaming {
      buffers: vec!["trigger".into()],
      streaming: Streaming {
        destination_streaming_buffer_ids: vec!["default".into()],
        termination_criteria: vec![TerminationCriterion {
          type_: Some(termination_criterion::Type::LogsCount(
            termination_criterion::LogsCount {
              max_logs_count: 100,
              ..Default::default()
            },
          )),
          ..Default::default()
        }],
        ..Default::default()
      },
    })
    .await;
  assert_eq!(
    tokio::time::timeout(Duration::from_secs(5), server.next_log_upload())
      .await
      .expect("no upload from the remote trigger flush")
      .unwrap()
      .buffer_uuid,
    "trigger"
  );

  tokio::time::timeout(Duration::from_secs(5), hooks.streaming_processed.notified())
    .await
    .expect("remote streaming action was not processed");
  driver.log_at(OffsetDateTime::now_utc(), "streamed", HashMap::new());
  driver.flush().await.unwrap();
  let upload = tokio::time::timeout(Duration::from_secs(5), server.next_log_upload())
    .await
    .expect("no continuous upload after activating streaming")
    .unwrap();
  assert_eq!(upload.buffer_uuid, "default");
  let logs = hydrate_logs(&upload);
  assert_eq!(logs.len(), 1);
  assert_eq!(logs[0].message.string_data(), "streamed");

  let (_, first) = manual_dump_while_streaming(&mut server, &stream, &buffers, &hooks).await;
  assert_eq!(first.redirected_to_continuous_upload, Some(true));
  let (bytes, second) = manual_dump_while_streaming(&mut server, &stream, &buffers, &hooks).await;
  assert_eq!(bytes, 0);
  assert_eq!(second.redirected_to_continuous_upload, Some(true));
  assert!(second.last_drained_at.is_some());
  assert_eq!(second.records_overwritten_since_last_drain, Some(0));
  stop_dump_driver(driver).await;
}

fn args(port: u16) -> LoggerArgs {
  LoggerArgs {
    api_url: format!("http://127.0.0.1:{port}"),
    api_key: "test-key".into(),
    transport: MuxTransport::Grpc,
    app_id: "driver-test".into(),
    platform: Platform::Apple,
    app_version: "1.2.3".into(),
    app_version_code: "123".into(),
    model: "test-device".into(),
    os_version: None,
    entity_id: None,
    initial_labels: InitialLabels::UseExisting,
    session_strategy: SessionStrategyConfig::Fixed,
    attachment_fixture_directory: None,
  }
}

#[tokio::test(start_paused = true)]
async fn shutdown_deadline_aborts_and_joins_worker() {
  let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
  let (dropped_tx, dropped_rx) = tokio::sync::oneshot::channel::<()>();
  let worker = tokio::spawn(async move {
    let _dropped = dropped_tx;
    entered_tx.send(()).unwrap();
    std::future::pending::<()>().await;
    Ok(())
  });
  entered_rx.await.unwrap();
  let handle = worker.abort_handle();
  let error = stop_worker(worker, Duration::from_secs(1))
    .await
    .unwrap_err();
  assert_eq!(error.to_string(), "logger worker shutdown timed out");
  assert!(handle.is_finished());
  assert!(dropped_rx.await.is_err());
}
