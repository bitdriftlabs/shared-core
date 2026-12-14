// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::{
  BufferUploadManager,
  CompleteBufferUpload,
  ContinuousBufferUploader,
  Flags,
  TriggerBatchUploadCanceled,
  TriggerUploadIdentity,
  append_command_stream_id,
  command_stream_id_field_size,
  service,
};
use crate::consumer::{BatchBuilder, RemoteFlushStreamingRequest, StreamedBufferUpload};
use crate::flush_registry::{
  PendingTriggerUploadsStore,
  PersistedTriggerUpload,
  PersistedTriggerUploadBufferLifecycle,
  PersistedTriggerUploadBufferProgress,
  PersistedTriggerUploadLifecycle,
  PersistedTriggerUploadSource,
  PersistedTriggerUploadStreaming,
};
use crate::logger::TestHooks;
use crate::trigger_upload_artifact::{TriggerUploadArtifactStore, WorkflowAttachmentReference};
use crate::workflow_attachment_upload::WorkflowAttachmentUploadHandle;
use assert_matches::assert_matches;
use bd_api::upload::{Tracked, UploadResponse};
use bd_api::{
  DataUpload,
  DeviceCommandUploadMetadata,
  TriggerUpload,
  TriggerUploadSource,
  TriggerUploadStreaming,
};
use bd_artifact_upload::MockClient;
use bd_buffer::{
  AbslCode,
  Buffer,
  BufferEvent,
  BufferEventWithResponse,
  Error,
  RingBuffer,
  RingBufferStats,
};
use bd_client_stats_store::test::StatsHelper;
use bd_client_stats_store::{Collector, Counter};
use bd_field_interning::FieldSetTable;
use bd_log_primitives::command_attachment::{AttachmentSource, LogAttachment};
use bd_log_primitives::{COMMAND_OUTCOME_MESSAGE, EncodableLog, Log, log_level};
use bd_proto::protos::client::api::ApiRequest;
use bd_proto::protos::client::api::api_request::Request_type;
use bd_proto::protos::logging::payload::{Log as ProtoLog, LogType};
use bd_runtime::runtime::{ConfigLoader, FeatureFlag};
use bd_shutdown::ComponentShutdownTrigger;
use bd_stats_common::labels;
use bd_test_helpers::runtime::{ValueKind, make_simple_update};
use bd_time::{OffsetDateTimeExt as _, TimeDurationExt};
use bd_versioned_kv::{RetentionHandle, RetentionRegistry};
use bd_workflows::config::FlushBufferId;
use bd_workflows::engine::{PendingFlushStateTestHook, ProcessLocalPendingFlushState};
use core::panic;
use futures_util::poll;
use protobuf::{CodedOutputStream, Message};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use time::ext::NumericalDuration;
use tokio::sync::mpsc::{
  Receiver,
  Sender,
  UnboundedReceiver,
  UnboundedSender,
  channel,
  unbounded_channel,
};
use uuid::Uuid;

fn make_flags(runtime_loader: &ConfigLoader) -> Flags {
  Flags {
    field_sets: FieldSetTable::none(),
    max_batch_size_logs: runtime_loader.register_int_watch(),
    max_match_size_bytes: runtime_loader.register_int_watch(),
    batch_deadline: runtime_loader.register_duration_watch(),
    upload_lookback_window_feature_flag: runtime_loader.register_duration_watch(),
    streaming_batch_deadline: runtime_loader.register_duration_watch(),
  }
}

#[test]
fn command_stream_id_wire_encoding_matches_accounted_size() {
  let command_id = "a51bce65-a56f-46ac-a1a1-3bcc3a4b6a1e";
  let log = ProtoLog {
    stream_ids: vec!["ordinary-stream".to_string()],
    ..Default::default()
  };
  let mut encoded_log = log.write_to_bytes().unwrap();
  let original_size = u64::try_from(encoded_log.len()).unwrap();

  append_command_stream_id(&mut encoded_log, command_id).unwrap();

  assert_eq!(
    u64::try_from(encoded_log.len()).unwrap(),
    original_size + command_stream_id_field_size(command_id).unwrap()
  );
  let decoded_log = ProtoLog::parse_from_bytes(&encoded_log).unwrap();
  assert_eq!(decoded_log.stream_ids, vec!["ordinary-stream", command_id]);
}

struct SetupSingleConsumer {
  _global_shutdown_trigger: ComponentShutdownTrigger,
  shutdown_trigger: ComponentShutdownTrigger,
  data_upload_rx: Receiver<DataUpload>,
  buffer: Arc<Buffer>,
  producer: bd_buffer::Producer,
  batch_deadline: Duration,
  runtime_loader: Arc<ConfigLoader>,
  collector: Collector,

  _sdk_directory: tempfile::TempDir,
}

impl SetupSingleConsumer {
  async fn new() -> Self {
    let sdk_directory = tempfile::TempDir::with_prefix("sdk").unwrap();

    let (buffer, producer) =
      create_continuous_buffer(sdk_directory.path().join("buffer").as_path()).await;

    let (data_upload_tx, data_upload_rx) = tokio::sync::mpsc::channel(1);

    let shutdown_trigger = ComponentShutdownTrigger::default();
    let global_shutdown_trigger = ComponentShutdownTrigger::default();
    let runtime_loader = ConfigLoader::new(sdk_directory.path());
    let collector = Collector::default();

    let consumer = buffer.create_continous_consumer().unwrap();
    let retention_handle = consumer.retention_handle();
    let uploader = ContinuousBufferUploader::new(
      consumer,
      retention_handle,
      service::new(
        data_upload_tx,
        global_shutdown_trigger.make_shutdown(),
        &runtime_loader,
        &collector.scope(""),
      ),
      make_flags(&runtime_loader),
      shutdown_trigger.make_shutdown(),
      "buffer".to_string(),
      None,
      None,
    );

    tokio::spawn(async move { uploader.consume_continuous_logs().await });

    Self {
      _global_shutdown_trigger: global_shutdown_trigger,
      shutdown_trigger,
      buffer,
      producer,
      runtime_loader,
      data_upload_rx,
      batch_deadline: Duration::from_secs(3),
      collector,
      _sdk_directory: sdk_directory,
    }
  }

  async fn next_upload(&mut self) -> Tracked<ApiRequest, UploadResponse> {
    match self.data_upload_rx.recv().await.unwrap() {
      DataUpload::LogsUpload(upload) => upload.map_payload(|payload| ApiRequest {
        request_type: Request_type::LogUpload(payload).into(),
        ..Default::default()
      }),
      DataUpload::StatsUpload(upload) => upload.map_payload(|payload| ApiRequest {
        request_type: Request_type::StatsUpload(payload).into(),
        ..Default::default()
      }),
      DataUpload::LogsUploadIntent(_) => panic!("unexpected intent"),
      DataUpload::SankeyPathUploadIntent(_) => panic!("unexpected sankey upload intent"),
      DataUpload::SankeyPathUpload(_) => panic!("unexpected sankey upload"),
      DataUpload::ArtifactUpload(_) => panic!("unexpected artifact upload"),
      DataUpload::AcklessLogsUpload(_) => panic!("unexpected ackless upload"),
      DataUpload::DebugData(_) => panic!("unexpected debug data upload"),
      DataUpload::DeviceCommandUpdate(_) => panic!("unexpected device command update"),
    }
  }

  async fn advance_time_to_deadline(&self) {
    tokio::time::advance(self.batch_deadline).await;
  }

  async fn shutdown(self) {
    self.shutdown_trigger.shutdown().await;
  }
}

#[tokio::test(start_paused = true)]
async fn upload_retries() {
  let mut setup = SetupSingleConsumer::new().await;

  // Set the batch size to 10 before writing 10 logs that should be uploaded.
  setup
    .runtime_loader
    .update_snapshot(make_simple_update(vec![(
      bd_runtime::runtime::log_upload::BatchSizeFlag::path(),
      ValueKind::Int(10),
    )]))
    .await
    .unwrap();

  // Write logs for one batch upload.
  for _ in 0 .. 10 {
    setup.producer.write(b"a").unwrap();
  }
  setup.buffer.flush();

  // We retry uploads 11 times (unrelated to batch size, 1 + 10 retries), so verify that we get 10
  // upload attempts.
  for _ in 0 .. 11 {
    let log_upload = setup.next_upload().await;
    assert_eq!(log_upload.payload.log_upload().proto_logs.len(), 10);
    log_upload
      .response_tx
      .send(UploadResponse {
        success: false,
        uuid: log_upload.uuid,
      })
      .unwrap();
  }

  tokio::select! {
    () = 1.seconds().sleep() => {},
    _ = setup.data_upload_rx.recv() => panic!("received unexpected upload"),
  }

  // Write another batch of logs.
  for _ in 0 .. 10 {
    setup.producer.write(b"b").unwrap();
  }
  setup.buffer.flush();

  // We should now receive an upload with the logs from the second batch, as we already gave up on
  // the first one.
  let log_upload = setup.next_upload().await;
  assert_eq!(log_upload.payload.log_upload().proto_logs[0], b"b");
  log_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: log_upload.uuid,
    })
    .unwrap();

  // Now update the max retries to 1 via runtime. The next upload should only retry once.
  setup
    .runtime_loader
    .update_snapshot(make_simple_update(vec![(
      bd_runtime::runtime::log_upload::RetryCountFlag::path(),
      ValueKind::Int(1),
    )]))
    .await
    .unwrap();

  for _ in 0 .. 10 {
    setup.producer.write(b"c").unwrap();
  }
  setup.buffer.flush();

  for _ in 0 .. 2 {
    let log_upload = setup.next_upload().await;
    log_upload
      .response_tx
      .send(UploadResponse {
        success: false,
        uuid: log_upload.uuid,
      })
      .unwrap();
  }

  tokio::select! {
    () = 1.seconds().sleep() => {},
    _ = setup.data_upload_rx.recv() => panic!("received unexpected upload"),
  }

  setup
    .collector
    .assert_counter_eq(2, "uploader:retry_limit_exceeded", labels! {});
  setup.collector.assert_counter_eq(
    14,
    "uploader:log_upload_attempt",
    labels! {"buffer_id" => "buffer"},
  );
  setup.collector.assert_counter_eq(
    13,
    "uploader:log_upload_failure",
    labels! {"buffer_id" => "buffer"},
  );
  setup
    .collector
    .assert_counter_eq(20, "uploader:retry_limit_exceeded_dropped_logs", labels! {});
}

// Validates that we are limiting the total byte size of the batch upload for the continuous
// buffers.
#[tokio::test(start_paused = true)]
async fn continuous_buffer_upload_byte_limit() {
  let mut setup = SetupSingleConsumer::new().await;

  // Set the byte limit per batch to 10. The log limit remains at the default of 1,000.
  setup
    .runtime_loader
    .update_snapshot(make_simple_update(vec![(
      bd_runtime::runtime::log_upload::BatchSizeBytesFlag::path(),
      ValueKind::Int(10),
    )]))
    .await
    .unwrap();

  for _ in 0 .. 2 {
    setup.producer.write(&[0; 150]).unwrap();
  }

  // The first upload should just one log, as the 150 byte log exceeds the 100 limit.
  let log_upload = setup.next_upload().await;
  assert_eq!(log_upload.payload.log_upload().proto_logs.len(), 1);
  assert_eq!(log_upload.payload.log_upload().proto_logs[0].len(), 150);

  log_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: log_upload.uuid,
    })
    .unwrap();

  // We should then receive a second upload with the second log line.
  let log_upload = setup.next_upload().await;
  assert_eq!(log_upload.payload.log_upload().proto_logs.len(), 1);
  assert_eq!(log_upload.payload.log_upload().proto_logs[0].len(), 150);
}

// Verifies that we shut down the continuous buffer even if there is a pending log upload.
#[tokio::test(start_paused = true)]
async fn continuous_buffer_upload_shutdown() {
  let mut setup = SetupSingleConsumer::new().await;

  // Set the byte limit per batch to 10. The log limit remains at the default of 1,000.
  setup
    .runtime_loader
    .update_snapshot(make_simple_update(vec![(
      bd_runtime::runtime::log_upload::BatchSizeBytesFlag::path(),
      ValueKind::Int(10),
    )]))
    .await
    .unwrap();

  setup.producer.write(&[0; 150]).unwrap();

  let log_upload = setup.next_upload().await;
  assert_eq!(log_upload.payload.log_upload().proto_logs.len(), 1);

  // Without responding to the upload, we shut down the continuous buffer.
  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn continuous_buffer_sets_retention_none_when_batch_drains_buffer() {
  let sdk_directory = tempfile::TempDir::with_prefix("sdk").unwrap();
  let runtime_loader = Arc::new(ConfigLoader::new(sdk_directory.path()));
  runtime_loader
    .update_snapshot(make_simple_update(vec![(
      bd_runtime::runtime::log_upload::BatchSizeFlag::path(),
      ValueKind::Int(1),
    )]))
    .await
    .unwrap();

  let retention_registry = Arc::new(RetentionRegistry::new(
    bd_runtime::runtime::IntWatch::new_for_testing(0),
  ));
  let retention_handle = retention_registry.create_handle().await;
  retention_handle.update_retention_micros(RetentionHandle::RETENTION_NONE);

  let (buffer, mut producer) = create_continuous_buffer_with_retention(
    sdk_directory.path().join("buffer").as_path(),
    retention_handle.clone(),
  );

  let shutdown_trigger = ComponentShutdownTrigger::default();
  let global_shutdown_trigger = ComponentShutdownTrigger::default();
  let (data_upload_tx, mut data_upload_rx) = tokio::sync::mpsc::channel(1);
  let consumer = buffer.create_continous_consumer().unwrap();
  let uploader_retention_handle = consumer.retention_handle();
  let uploader = ContinuousBufferUploader::new(
    consumer,
    uploader_retention_handle,
    service::new(
      data_upload_tx,
      global_shutdown_trigger.make_shutdown(),
      &runtime_loader,
      &Collector::default().scope(""),
    ),
    make_flags(&runtime_loader),
    shutdown_trigger.make_shutdown(),
    "buffer".to_string(),
    None,
    None,
  );
  tokio::spawn(async move { uploader.consume_continuous_logs().await.unwrap() });

  producer
    .write(&make_test_log(time::OffsetDateTime::now_utc()))
    .unwrap();
  buffer.flush();

  let upload = match data_upload_rx.recv().await.unwrap() {
    DataUpload::LogsUpload(upload) => upload,
    other => panic!("unexpected upload kind: {other:?}"),
  };

  assert_ne!(
    retention_handle.get_retention(),
    RetentionHandle::RETENTION_NONE
  );
  upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: upload.uuid,
    })
    .unwrap();

  for _ in 0 .. 20 {
    if retention_handle.get_retention() == RetentionHandle::RETENTION_NONE {
      break;
    }
    tokio::task::yield_now().await;
  }
  assert_eq!(
    retention_handle.get_retention(),
    RetentionHandle::RETENTION_NONE
  );

  shutdown_trigger.shutdown().await;
}

// Validates the behavior when the first upload is a full batch, followed
// by a partial batch after the full batch retries once.
#[tokio::test(start_paused = true)]
async fn uploading_full_batch_failure() {
  let mut setup = SetupSingleConsumer::new().await;

  // Set the batch size to 10 before writing 11 logs that should be uploaded.
  setup
    .runtime_loader
    .update_snapshot(make_simple_update(vec![(
      bd_runtime::runtime::log_upload::BatchSizeFlag::path(),
      ValueKind::Int(10),
    )]))
    .await
    .unwrap();

  for i in 0 .. 11 {
    setup.producer.write(&[i]).unwrap();
  }

  setup.buffer.flush();

  // The first upload should contain 10 (batch size) logs, starting at the start of the buffer.
  let log_upload = setup.next_upload().await;
  assert_eq!(log_upload.payload.log_upload().proto_logs.len(), 10);
  assert_eq!(log_upload.payload.log_upload().proto_logs[0], &[0]);

  let first_uuid = log_upload.uuid.clone();

  // We signal that the upload failed, which should cause the uploader to re-upload the same logs.
  log_upload
    .response_tx
    .send(UploadResponse {
      success: false,
      uuid: log_upload.uuid,
    })
    .unwrap();

  // The second upload should be the same as the previous one, with the same uuid as before.
  let log_upload = setup.next_upload().await;
  assert_eq!(log_upload.payload.log_upload().proto_logs.len(), 10);
  assert_eq!(log_upload.payload.log_upload().proto_logs[0], &[0]);
  assert_eq!(log_upload.uuid, first_uuid);

  // This time we signal that the upload was ack'd.
  log_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: log_upload.uuid,
    })
    .unwrap();

  // At this point the uploader is preparing another batch, but this batch is not big enough to
  // flush on its own. Advance the time beyond the deadline period to trigger a partial batch
  // upload.
  setup.advance_time_to_deadline().await;

  // The third upload should only contain one log (11 - 10 = 1).
  let log_upload = setup.next_upload().await;
  assert_eq!(log_upload.payload.log_upload().proto_logs.len(), 1);
  assert_eq!(log_upload.payload.log_upload().proto_logs[0], &[10]);

  // Since this is not retrying the first one, ensure that the uuid is different.
  assert_ne!(log_upload.uuid, first_uuid);

  log_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: log_upload.uuid,
    })
    .unwrap();

  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn uploading_partial_batch_failure() {
  let mut setup = SetupSingleConsumer::new().await;

  for i in 0 .. 4 {
    setup.producer.write(&[i]).unwrap();
  }

  setup.buffer.flush();

  // We haven't reached the batch limit, but awaiting will have us hit the time deadline once there
  // are no more logs to read.
  let log_upload = setup.next_upload().await;
  assert_eq!(log_upload.payload.log_upload().proto_logs.len(), 4);

  let uuid = log_upload.uuid;

  // Write some more logs into the buffer. These should not be included in the retry attempt.
  for i in 4 .. 10 {
    setup.producer.write(&[i]).unwrap();
  }

  10.seconds().advance().await;

  log_upload
    .response_tx
    .send(UploadResponse {
      success: false,
      uuid: uuid.clone(),
    })
    .unwrap();

  let log_upload = setup.next_upload().await;
  assert_eq!(log_upload.uuid, uuid);
  assert_eq!(log_upload.payload.log_upload().proto_logs.len(), 4);

  log_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: log_upload.uuid,
    })
    .unwrap();

  setup.shutdown().await;
}

// Verifies that the batch deadline works as a total timeout, not an idle timeout.
#[tokio::test(start_paused = true)]
async fn total_batch_upload_timeout() {
  let mut setup = SetupSingleConsumer::new().await;

  setup.producer.write(&[1]).unwrap();

  (setup.batch_deadline - 10.milliseconds()).advance().await;

  setup.producer.write(&[1]).unwrap();

  setup.buffer.flush();

  let log_upload = setup.next_upload().await;
  assert_eq!(log_upload.payload.log_upload().proto_logs.len(), 2);

  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn uploading_never_succeeds() {
  let mut setup = SetupSingleConsumer::new().await;

  // Log a single log and advance time far enough to trigger a log upload of the single log.
  setup.producer.write(&[0]).unwrap();

  setup.advance_time_to_deadline().await;

  // Fail the first upload.
  let log_upload = setup.next_upload().await;
  log_upload
    .response_tx
    .send(UploadResponse {
      success: false,
      uuid: log_upload.uuid,
    })
    .unwrap();

  // Fail the second upload.
  let log_upload = setup.next_upload().await;
  log_upload
    .response_tx
    .send(UploadResponse {
      success: false,
      uuid: log_upload.uuid,
    })
    .unwrap();

  // Tear down the structure
  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn age_limit_log_uploads() {
  let mut setup = SetupMultiConsumer::new(1, 1000).await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;

  setup.add_trigger_buffer("buffer", buffer.clone()).await;

  setup
    .runtime_loader
    .update_snapshot(make_simple_update(vec![
      (
        bd_runtime::runtime::log_upload::FlushBufferLookbackWindow::path(),
        ValueKind::Int(2.minutes().whole_milliseconds().try_into().unwrap()),
      ),
      (
        bd_runtime::runtime::log_upload::BatchDeadlineFlag::path(),
        ValueKind::Int(10),
      ),
    ]))
    .await
    .unwrap();

  let now = time::OffsetDateTime::now_utc().floor(1.minutes());
  for i in (0 .. 5).rev() {
    producer
      .write(&make_test_log(now - time::Duration::minutes(i)))
      .unwrap();
  }

  setup.trigger_buffer_upload("buffer").await;

  // We should only get the 2 most recent logs.
  let log_upload = setup.next_upload().await;
  assert_eq!(log_upload.payload.log_upload().proto_logs.len(), 2);
  assert_eq!(
    time::OffsetDateTime::from_unix_timestamp_nanos(
      (ProtoLog::parse_from_bytes(&log_upload.payload.log_upload().proto_logs[0])
        .unwrap()
        .timestamp_unix_micro
        * 1_000)
        .into()
    )
    .unwrap(),
    now - time::Duration::minutes(1)
  );

  setup
    .stats
    .assert_counter_eq(3, "consumer:old_logs_dropped", labels! {});

  // Tear down the structure
  setup.shutdown().await;
}

fn make_test_log(t: time::OffsetDateTime) -> Vec<u8> {
  let mut log = EncodableLog::new(
    Log {
      log_level: log_level::INFO,
      log_type: LogType::NORMAL,
      message: "".into(),
      fields: [].into(),
      matching_fields: [].into(),
      session_id: String::new().into(),
      occurred_at: t,
      command_attachment: None,
      capture_session: None,
    },
    u64::MAX,
  );
  let mut output = Vec::with_capacity(log.compute_size(&[], &[]).unwrap().try_into().unwrap());
  let mut os = CodedOutputStream::vec(&mut output);
  log.serialize_to_stream(&[], &[], &mut os).unwrap();
  drop(os);
  output
}

#[test]
fn workflow_artifact_ids_are_found_in_raw_and_compressed_batches() {
  let artifact_id = uuid::Uuid::new_v4();
  let encode = |compression_threshold, padding: String| {
    let mut log = EncodableLog::new(
      Log {
        log_level: log_level::INFO,
        log_type: LogType::NORMAL,
        message: "workflow outcome".into(),
        fields: [("padding".into(), padding.into())].into(),
        matching_fields: [].into(),
        session_id: "session".into(),
        occurred_at: time::OffsetDateTime::now_utc(),
        command_attachment: Some(Box::new(LogAttachment {
          artifact_id: artifact_id.to_string(),
          content_type: "image/jpeg".to_string(),
          size_bytes: 0,
          source: AttachmentSource::WORKFLOW,
        })),
        capture_session: None,
      },
      compression_threshold,
    );
    let mut output = Vec::new();
    log.compute_size(&[], &[]).unwrap();
    log
      .serialize_to_stream(&[], &[], &mut CodedOutputStream::vec(&mut output))
      .unwrap();
    output
  };

  let ids = super::workflow_artifact_ids_for_logs(&[
    encode(u64::MAX, String::new()),
    encode(1, "x".repeat(3 * 1024 * 1024)),
  ])
  .unwrap();
  assert_eq!(ids.get(&artifact_id).map(String::as_str), Some("session"));
  assert_eq!(ids.len(), 1);
}

#[test]
fn direct_command_artifacts_are_not_workflow_attachments() {
  let artifact_id = uuid::Uuid::new_v4();
  let mut log = EncodableLog::new(
    Log {
      log_level: log_level::INFO,
      log_type: LogType::NORMAL,
      message: COMMAND_OUTCOME_MESSAGE.into(),
      fields: [].into(),
      matching_fields: [].into(),
      session_id: "session".into(),
      occurred_at: time::OffsetDateTime::now_utc(),
      command_attachment: Some(Box::new(LogAttachment {
        artifact_id: artifact_id.to_string(),
        content_type: "image/jpeg".to_string(),
        size_bytes: 0,
        source: AttachmentSource::DIRECT_COMMAND,
      })),
      capture_session: None,
    },
    u64::MAX,
  );
  let mut bytes = Vec::new();
  log.compute_size(&[], &[]).unwrap();
  log
    .serialize_to_stream(&[], &[], &mut CodedOutputStream::vec(&mut bytes))
    .unwrap();
  assert!(
    super::workflow_artifact_ids_for_logs(&[bytes])
      .unwrap()
      .is_empty()
  );
}

#[tokio::test]
async fn trigger_attachment_staging_shutdown_is_expected_cancellation() {
  for recovered in [false, true] {
    let directory = TempDir::with_prefix("consumertest").unwrap();
    let runtime = ConfigLoader::new(directory.path());
    let collector = Collector::default();
    let scope = collector.scope("consumer");
    let artifact_id = Uuid::new_v4();
    let mut log = EncodableLog::new(
      Log {
        log_level: log_level::INFO,
        log_type: LogType::NORMAL,
        message: "workflow outcome".into(),
        fields: [].into(),
        matching_fields: [].into(),
        session_id: "session".into(),
        occurred_at: time::OffsetDateTime::now_utc(),
        command_attachment: Some(Box::new(LogAttachment {
          artifact_id: artifact_id.to_string(),
          content_type: "image/jpeg".to_string(),
          size_bytes: 0,
          source: AttachmentSource::WORKFLOW,
        })),
        capture_session: None,
      },
      u64::MAX,
    );
    let mut encoded = Vec::new();
    log.compute_size(&[], &[]).unwrap();
    log
      .serialize_to_stream(&[], &[], &mut CodedOutputStream::vec(&mut encoded))
      .unwrap();
    let (buffer, mut producer) = create_trigger_buffer(&directory.path().join("buffer")).await;
    producer.write(&encoded).unwrap();
    let artifact_store = TriggerUploadArtifactStore::new(directory.path(), "flush", "buffer");
    if recovered {
      artifact_store
        .stage_batch_with_attachments(
          vec![encoded.clone()],
          vec![WorkflowAttachmentReference {
            artifact_id: artifact_id.to_string(),
            session_id: "session".to_string(),
          }],
        )
        .await
        .unwrap();
      artifact_store
        .promote_queued_batch_to_inflight()
        .await
        .unwrap();
    }
    let (attachments, _worker) = WorkflowAttachmentUploadHandle::new(Arc::new(MockClient::new()));
    let shutdown = ComponentShutdownTrigger::default();
    let (upload_tx, mut upload_rx) = channel(1);
    let consumer = CompleteBufferUpload::new(
      buffer.new_consumer().unwrap(),
      make_flags(&runtime),
      service::new(upload_tx, shutdown.make_shutdown(), &runtime, &scope),
      "buffer".to_string(),
      scope.counter("old_logs_dropped"),
      None,
      Some(Arc::new(attachments)),
      shutdown.make_shutdown(),
      PendingTriggerUploadsStore::new(directory.path()),
      TriggerUploadIdentity::new(
        &TriggerUploadSource::WorkflowAction("flush".to_string()),
        None,
      ),
      None,
      artifact_store,
      buffer.clone(),
    );
    let mut upload = Box::pin(consumer.run());
    assert!(poll!(&mut upload).is_pending());
    let ((), result) = tokio::join!(shutdown.shutdown(), upload);
    let error = result.unwrap_err();
    assert!(error.is::<TriggerBatchUploadCanceled>(), "{error:?}");
    assert_eq!(
      upload_rx.try_recv().unwrap_err(),
      tokio::sync::mpsc::error::TryRecvError::Disconnected
    );
    let artifact_store = TriggerUploadArtifactStore::new(directory.path(), "flush", "buffer");
    if recovered {
      assert_eq!(
        artifact_store.inflight_batch().await.unwrap().unwrap().logs,
        vec![encoded]
      );
    } else {
      assert_eq!(buffer.peek_oldest_record().unwrap(), Some(encoded));
      assert!(artifact_store.queued_batch().await.unwrap().is_none());
    }
  }
}

struct TriggerUploadTestEvents {
  state_changed_tx: UnboundedSender<(FlushBufferId, bool)>,
  buffer_upload_completed_tx: UnboundedSender<String>,
}

impl PendingFlushStateTestHook for TriggerUploadTestEvents {
  fn flush_state_changed(&self, flush_id: FlushBufferId, is_pending: bool) {
    let _ignored = self.state_changed_tx.send((flush_id, is_pending));
  }
}

impl TestHooks for TriggerUploadTestEvents {
  fn trigger_buffer_upload_completed(&self, buffer_id: &str) {
    let _ignored = self.buffer_upload_completed_tx.send(buffer_id.to_string());
  }
}

struct SetupMultiConsumer {
  log_upload_rx: Receiver<DataUpload>,
  shutdown_trigger: ComponentShutdownTrigger,
  buffer_event_tx: Sender<BufferEventWithResponse>,
  trigger_upload_tx: Sender<TriggerUpload>,
  process_local_pending_flush_state: Arc<ProcessLocalPendingFlushState>,
  pending_flush_state_rx: UnboundedReceiver<(FlushBufferId, bool)>,
  buffer_upload_completed_rx: UnboundedReceiver<String>,
  runtime_loader: Arc<ConfigLoader>,
  stats: Collector,
  sdk_directory: PathBuf,

  temp_directory: Option<tempfile::TempDir>,
}

impl SetupMultiConsumer {
  async fn new_with_sdk_directory(
    batch_size: u32,
    byte_limit: u32,
    sdk_directory: PathBuf,
    temp_directory: Option<tempfile::TempDir>,
    remote_flush_streaming_tx: Sender<super::RemoteFlushStreamingRequest>,
  ) -> Self {
    let stats = Collector::default();
    let (buffer_event_tx, buffer_event_rx) = channel(1);

    let (log_upload_tx, log_upload_rx) = tokio::sync::mpsc::channel(1);
    let (trigger_upload_tx, trigger_upload_rx) = tokio::sync::mpsc::channel(1);
    let (pending_flush_state_tx, pending_flush_state_rx) = unbounded_channel();
    let (buffer_upload_completed_tx, buffer_upload_completed_rx) = unbounded_channel();
    let test_events = Arc::new(TriggerUploadTestEvents {
      state_changed_tx: pending_flush_state_tx,
      buffer_upload_completed_tx,
    });
    let process_local_pending_flush_state = Arc::new(
      ProcessLocalPendingFlushState::new_with_test_hook(test_events.clone()),
    );

    let shutdown_trigger = ComponentShutdownTrigger::default();
    let config_loader = ConfigLoader::new(&sdk_directory);
    config_loader
      .update_snapshot(make_simple_update(vec![
        (
          bd_runtime::runtime::log_upload::BatchSizeFlag::path(),
          ValueKind::Int(batch_size),
        ),
        (
          bd_runtime::runtime::log_upload::BatchSizeBytesFlag::path(),
          ValueKind::Int(byte_limit),
        ),
      ]))
      .await
      .unwrap();
    let shutdown = shutdown_trigger.make_shutdown();
    let config_loader_clone = config_loader.clone();
    let collector_clone = stats.clone();
    let sdk_directory_clone = sdk_directory.clone();
    let process_local_pending_flush_state_clone = process_local_pending_flush_state.clone();
    tokio::spawn(async move {
      BufferUploadManager::new(
        log_upload_tx,
        &config_loader_clone,
        &sdk_directory_clone,
        shutdown,
        buffer_event_rx,
        trigger_upload_rx,
        remote_flush_streaming_tx,
        &collector_clone.scope("consumer"),
        bd_internal_logging::NoopLogger::new(),
        None,
        None,
        PendingTriggerUploadsStore::new(&sdk_directory_clone),
        process_local_pending_flush_state_clone,
        Some(test_events),
        FieldSetTable::none(),
      )
      .run()
      .await
      .unwrap();
    });

    Self {
      log_upload_rx,
      shutdown_trigger,
      buffer_event_tx,
      trigger_upload_tx,
      process_local_pending_flush_state,
      pending_flush_state_rx,
      buffer_upload_completed_rx,
      runtime_loader: config_loader,
      stats,
      sdk_directory,
      temp_directory,
    }
  }

  async fn new_with_remote_streaming_channel(
    batch_size: u32,
    byte_limit: u32,
    temp_directory: tempfile::TempDir,
    remote_flush_streaming_tx: Sender<super::RemoteFlushStreamingRequest>,
  ) -> Self {
    let sdk_directory = temp_directory.path().to_path_buf();
    Self::new_with_sdk_directory(
      batch_size,
      byte_limit,
      sdk_directory,
      Some(temp_directory),
      remote_flush_streaming_tx,
    )
    .await
  }

  async fn new_with_state(
    batch_size: u32,
    byte_limit: u32,
    temp_directory: tempfile::TempDir,
  ) -> Self {
    let (remote_flush_streaming_tx, _remote_flush_streaming_rx) = tokio::sync::mpsc::channel(1);

    Self::new_with_remote_streaming_channel(
      batch_size,
      byte_limit,
      temp_directory,
      remote_flush_streaming_tx,
    )
    .await
  }

  async fn new(batch_size: u32, byte_limit: u32) -> Self {
    Self::new_with_state(
      batch_size,
      byte_limit,
      TempDir::with_prefix("consumertest").unwrap(),
    )
    .await
  }

  async fn shutdown(self) {
    self.shutdown_trigger.shutdown().await;
  }

  async fn shutdown_persisting_directory(self) -> PathBuf {
    let sdk_directory = self.sdk_directory.clone();
    self.shutdown_trigger.shutdown().await;
    if let Some(temp_directory) = self.temp_directory {
      let _persisted = temp_directory.keep();
    }
    sdk_directory
  }

  async fn trigger_buffer_upload(&self, buffer: &str) {
    let upload = TriggerUpload::new(
      vec![buffer.to_string()],
      None,
      TriggerUploadSource::ExplicitSessionCapture("session-capture".to_string()),
      "session-1".to_string(),
    );
    self.trigger_upload_tx.send(upload).await.unwrap();
  }

  async fn add_trigger_buffer(&self, buffer_id: &str, buffer: Arc<Buffer>) {
    let (event, processed_rx) = BufferEventWithResponse::new(BufferEvent::TriggerBufferCreated(
      buffer_id.to_string(),
      buffer,
    ));
    self.buffer_event_tx.send(event).await.unwrap();
    processed_rx.await.unwrap();
  }

  async fn sync_trigger_buffer_config(&self, buffer_ids: &[&str]) {
    let (event, processed_rx) =
      BufferEventWithResponse::new(BufferEvent::TriggerBufferConfigUpdated(
        buffer_ids
          .iter()
          .map(|buffer_id| (*buffer_id).to_string())
          .collect(),
      ));
    self.buffer_event_tx.send(event).await.unwrap();
    processed_rx.await.unwrap();
  }

  async fn pending_trigger_uploads(&self) -> Vec<PersistedTriggerUpload> {
    PendingTriggerUploadsStore::new(&self.sdk_directory)
      .pending_uploads()
      .await
  }

  fn flush_is_pending(&self, flush_id: &FlushBufferId) -> bool {
    self.process_local_pending_flush_state.is_pending(flush_id)
  }

  async fn wait_for_flush_state(&mut self, flush_id: &FlushBufferId, expected_pending: bool) {
    loop {
      let (changed_flush_id, is_pending) = self.pending_flush_state_rx.recv().await.unwrap();
      if &changed_flush_id == flush_id && is_pending == expected_pending {
        return;
      }
    }
  }

  async fn wait_for_buffer_upload_completion(&mut self, buffer_id: &str) {
    loop {
      if self.buffer_upload_completed_rx.recv().await.unwrap() == buffer_id {
        return;
      }
    }
  }

  async fn next_upload(&mut self) -> Tracked<ApiRequest, UploadResponse> {
    match self.log_upload_rx.recv().await.unwrap() {
      DataUpload::LogsUpload(upload) => upload.map_payload(|p| ApiRequest {
        request_type: Some(Request_type::LogUpload(p)),
        ..Default::default()
      }),
      _ => panic!("unexpected upload"),
    }
  }
}

#[tokio::test(start_paused = true)]
async fn upload_multiple_continuous_buffers() {
  let directory = tempfile::TempDir::with_prefix("consumer-").unwrap();
  let mut setup = SetupMultiConsumer::new(1, 1000).await;

  let (buffer_a, mut producer_a) =
    create_continuous_buffer(&directory.path().join(PathBuf::from("buffer.a"))).await;

  let (buffer_b, mut producer_b) =
    create_continuous_buffer(&directory.path().join(PathBuf::from("buffer.b"))).await;

  setup
    .buffer_event_tx
    .send(
      BufferEventWithResponse::new(BufferEvent::ContinuousBufferCreated(
        "buffer_a".to_string(),
        buffer_a.clone(),
      ))
      .0,
    )
    .await
    .unwrap();
  setup
    .buffer_event_tx
    .send(
      BufferEventWithResponse::new(BufferEvent::ContinuousBufferCreated(
        "buffer_b".to_string(),
        buffer_b.clone(),
      ))
      .0,
    )
    .await
    .unwrap();

  producer_a.write(b"a").unwrap();
  producer_b.write(b"b").unwrap();

  1.seconds().advance().await;
  let upload_1 = setup.next_upload().await;

  1.seconds().advance().await;
  let upload_2 = setup.next_upload().await;

  let upload_1_payload = upload_1.payload;
  // The order is unspecified, so figure out which one is which.
  if *upload_1_payload.log_upload().proto_logs == vec![b"a".to_vec()] {
    assert_eq!(
      *upload_2.payload.log_upload().proto_logs,
      vec![b"b".to_vec()]
    );
    upload_1
      .response_tx
      .send(UploadResponse {
        success: true,
        uuid: upload_1.uuid,
      })
      .unwrap();
  } else {
    assert_eq!(
      *upload_1_payload.log_upload().proto_logs,
      vec![b"b".to_vec()]
    );
    assert_eq!(
      *upload_2.payload.log_upload().proto_logs,
      vec![b"a".to_vec()]
    );
    upload_2
      .response_tx
      .send(UploadResponse {
        success: true,
        uuid: upload_2.uuid,
      })
      .unwrap();
  }

  // Remove one of the buffers, making sure that uploads still work.
  setup
    .buffer_event_tx
    .send(BufferEventWithResponse::new(BufferEvent::BufferRemoved("buffer_b".to_string())).0)
    .await
    .unwrap();

  producer_a.write(b"a2").unwrap();

  10.seconds().advance().await;

  let upload_3 = setup.next_upload().await;
  assert_eq!(
    *upload_3.payload.log_upload().proto_logs,
    vec![b"a2".to_vec()]
  );

  // We intentionally leave both the response for buffer b and a open to validate that we don't
  // require an ack for proper shutdown.

  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn remove_trigger_buffer() {
  let setup = SetupMultiConsumer::new(1, 1000).await;

  // Verify that nothing bad happens if we remove a buffer that hasn't been added as a continous
  // one.
  setup
    .buffer_event_tx
    .send(BufferEventWithResponse::new(BufferEvent::BufferRemoved("buffer".to_string())).0)
    .await
    .unwrap();

  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn trigger_upload_byte_size_limit() {
  // Allow 10 logs or 100 bytes per upload.
  let mut setup = SetupMultiConsumer::new(10, 100).await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;

  setup.add_trigger_buffer("buffer", buffer.clone()).await;

  producer.write(&[0; 150]).unwrap();
  producer.write(&[0; 150]).unwrap();

  setup.trigger_buffer_upload("buffer").await;

  log::debug!("waiting for upload");
  let upload = setup.next_upload().await;
  assert_eq!(upload.payload.log_upload().proto_logs.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn dropped_trigger() {
  let mut setup = SetupMultiConsumer::new(1, 1000).await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;

  setup.add_trigger_buffer("buffer", buffer.clone()).await;

  producer.write(b"one").unwrap();
  producer.write(b"two").unwrap();

  setup.trigger_buffer_upload("buffer").await;

  let pinned = Box::pin(setup.log_upload_rx.recv());
  assert!(poll!(pinned).is_pending());
}

#[tokio::test(start_paused = true)]
async fn uploaded_trigger() {
  let mut setup = SetupMultiConsumer::new(2, 1000).await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;

  setup.add_trigger_buffer("buffer", buffer.clone()).await;

  producer.write(b"one").unwrap();
  producer.write(b"two").unwrap();

  setup.trigger_buffer_upload("buffer").await;

  let upload = setup.next_upload().await;

  assert_eq!(upload.payload.log_upload().proto_logs.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn uploaded_trigger_continues_after_full_first_batch() {
  let mut setup = SetupMultiConsumer::new(10, 1000).await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;

  setup.add_trigger_buffer("buffer", buffer).await;

  for _ in 0 .. 11 {
    producer.write(b"log").unwrap();
  }

  setup.trigger_buffer_upload("buffer").await;

  let first_upload = setup.next_upload().await;
  assert_eq!(first_upload.payload.log_upload().proto_logs.len(), 10);
  first_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: first_upload.uuid,
    })
    .unwrap();

  let second_upload = setup.next_upload().await;
  assert_eq!(second_upload.payload.log_upload().proto_logs.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn trigger_upload_with_empty_buffer_list_flushes_all_trigger_buffers() {
  let mut setup = SetupMultiConsumer::new(1, 1000).await;
  let (buffer_a, mut producer_a) =
    create_trigger_buffer(setup.sdk_directory.join("buffer_a").as_path()).await;
  let (buffer_b, mut producer_b) =
    create_trigger_buffer(setup.sdk_directory.join("buffer_b").as_path()).await;

  setup.add_trigger_buffer("buffer_a", buffer_a).await;
  setup.add_trigger_buffer("buffer_b", buffer_b).await;

  producer_a.write(b"a").unwrap();
  producer_b.write(b"b").unwrap();

  setup
    .trigger_upload_tx
    .send(TriggerUpload::new(
      Vec::new(),
      None,
      TriggerUploadSource::ExplicitSessionCapture("session-capture".to_string()),
      "session-1".to_string(),
    ))
    .await
    .unwrap();

  let upload_a = setup.next_upload().await;
  let upload_b = setup.next_upload().await;

  let uploaded_payloads = [upload_a, upload_b]
    .into_iter()
    .map(|upload| upload.payload.log_upload().proto_logs[0].clone())
    .collect::<std::collections::BTreeSet<_>>();

  assert_eq!(
    uploaded_payloads,
    std::collections::BTreeSet::from([b"a".to_vec(), b"b".to_vec(),])
  );
}

#[tokio::test(start_paused = true)]
async fn trigger_upload_is_persisted_until_completion() {
  let mut setup = SetupMultiConsumer::new(1, 1000).await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;

  setup.add_trigger_buffer("buffer", buffer).await;
  producer.write(b"one").unwrap();

  setup
    .trigger_upload_tx
    .send(TriggerUpload::new(
      vec!["buffer".to_string()],
      None,
      TriggerUploadSource::ExplicitSessionCapture("flush-1".to_string()),
      "session-1".to_string(),
    ))
    .await
    .unwrap();

  let upload = setup.next_upload().await;
  assert_eq!(
    setup.pending_trigger_uploads().await,
    vec![PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "session-1".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress {
        buffer_id: "buffer".to_string(),
        lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromArtifact,
        uploaded_batches_count: 0,
        uploaded_logs_count: 0,
        attached_groups: Vec::new(),
      }],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
    }]
  );

  upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: upload.uuid,
    })
    .unwrap();

  for _ in 0 .. 100 {
    if setup.pending_trigger_uploads().await.is_empty() {
      return;
    }

    tokio::task::yield_now().await;
  }

  panic!("expected trigger upload persistence to clear after upload completion");
}

#[tokio::test(start_paused = true)]
async fn persisted_trigger_upload_replays_after_restart() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "session-1".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress::new(
        "buffer".to_string(),
      )],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;

  let buffer_path = temp_directory.path().join("buffer");
  let (buffer, mut producer) = create_trigger_buffer(buffer_path.as_path()).await;
  producer.write(b"one").unwrap();

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, temp_directory).await;
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;

  let recovered_upload = setup.next_upload().await;
  assert_eq!(recovered_upload.payload.log_upload().proto_logs.len(), 1);

  recovered_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: recovered_upload.uuid,
    })
    .unwrap();

  setup
    .wait_for_flush_state(
      &FlushBufferId::ExplicitSessionCapture("flush-1".to_string()),
      false,
    )
    .await;
  assert_eq!(setup.pending_trigger_uploads().await, vec![]);
}

#[tokio::test(start_paused = true)]
async fn in_flight_trigger_upload_replays_after_restart() {
  assert_in_flight_trigger_upload_replays(false).await;
}

#[tokio::test(start_paused = true)]
async fn in_flight_trigger_upload_advances_baseline_when_it_retires_the_entire_ring() {
  assert_in_flight_trigger_upload_replays(true).await;
}

async fn assert_in_flight_trigger_upload_replays(prefix_still_in_ring: bool) {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "session-1".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress {
        buffer_id: "buffer".to_string(),
        lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromArtifact,
        uploaded_batches_count: 0,
        uploaded_logs_count: 0,
        attached_groups: Vec::new(),
      }],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
    })
    .await;

  TriggerUploadArtifactStore::new(
    temp_directory.path().join("state").join("logger"),
    "flush-1",
    "buffer",
  )
  .stage_batch(vec![b"one".to_vec()])
  .await
  .unwrap();
  let persisted_batch = TriggerUploadArtifactStore::new(
    temp_directory.path().join("state").join("logger"),
    "flush-1",
    "buffer",
  )
  .promote_queued_batch_to_inflight()
  .await
  .unwrap()
  .unwrap();

  let buffer_path = temp_directory.path().join("buffer");
  let (buffer, mut producer) = create_trigger_buffer(buffer_path.as_path()).await;
  if prefix_still_in_ring {
    producer.write(b"one").unwrap();
  }

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, temp_directory).await;
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;

  let recovered_upload = setup.next_upload().await;
  assert_eq!(recovered_upload.uuid, persisted_batch.upload_uuid);
  assert_eq!(recovered_upload.payload.log_upload().proto_logs.len(), 1);
  assert_eq!(recovered_upload.payload.log_upload().proto_logs[0], b"one");

  recovered_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: recovered_upload.uuid,
    })
    .unwrap();

  setup
    .wait_for_flush_state(
      &FlushBufferId::ExplicitSessionCapture("flush-1".to_string()),
      false,
    )
    .await;
  let registry = PendingTriggerUploadsStore::new(&setup.sdk_directory);
  assert_eq!(registry.pending_uploads().await, vec![]);
  assert_eq!(
    registry.accounting.baselines().len(),
    usize::from(prefix_still_in_ring),
    "only replay that retires live records moves the drain baseline"
  );
}

#[tokio::test(start_paused = true)]
async fn queued_trigger_upload_artifact_prefix_is_deduped_against_buffer_on_restart() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "session-1".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress {
        buffer_id: "buffer".to_string(),
        lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromBuffer,
        uploaded_batches_count: 0,
        uploaded_logs_count: 0,
        attached_groups: Vec::new(),
      }],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromBuffer,
    })
    .await;

  TriggerUploadArtifactStore::new(
    temp_directory.path().join("state").join("logger"),
    "flush-1",
    "buffer",
  )
  .stage_batch(vec![b"one".to_vec()])
  .await
  .unwrap();

  let buffer_path = temp_directory.path().join("buffer");
  let (buffer, mut producer) = create_trigger_buffer(buffer_path.as_path()).await;
  producer.write(b"one").unwrap();

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, temp_directory).await;
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;

  let recovered_upload = setup.next_upload().await;
  assert_eq!(recovered_upload.payload.log_upload().proto_logs.len(), 1);
  assert_eq!(recovered_upload.payload.log_upload().proto_logs[0], b"one");

  recovered_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: recovered_upload.uuid,
    })
    .unwrap();

  let pinned = Box::pin(setup.log_upload_rx.recv());
  assert!(poll!(pinned).is_pending());
}

#[tokio::test(start_paused = true)]
async fn recovered_trigger_upload_without_request_trigger_uuid_mints_new_upload_uuid() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "session-1".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress::new(
        "buffer".to_string(),
      )],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;

  let buffer_path = temp_directory.path().join("buffer");
  let (buffer, mut producer) = create_trigger_buffer(buffer_path.as_path()).await;
  producer.write(b"one").unwrap();

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, temp_directory).await;
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;

  let recovered_upload = setup.next_upload().await;
  assert_eq!(recovered_upload.payload.log_upload().proto_logs.len(), 1);
  assert_eq!(recovered_upload.payload.log_upload().proto_logs[0], b"one");
  assert_eq!(1, recovered_upload.payload.log_upload().trigger_uuids.len());
  assert_ne!(recovered_upload.payload.log_upload().trigger_uuids[0], "");
  assert_ne!(
    recovered_upload.payload.log_upload().trigger_uuids[0],
    "flush-1"
  );
}

#[tokio::test(start_paused = true)]
async fn recovered_trigger_upload_only_discards_matching_buffer_prefix_on_restart() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "session-1".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress {
        buffer_id: "buffer".to_string(),
        lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromArtifact,
        uploaded_batches_count: 0,
        uploaded_logs_count: 0,
        attached_groups: Vec::new(),
      }],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
    })
    .await;

  let artifact_store = TriggerUploadArtifactStore::new(
    temp_directory.path().join("state").join("logger"),
    "flush-1",
    "buffer",
  );
  artifact_store
    .stage_batch(vec![b"one".to_vec(), b"two".to_vec()])
    .await
    .unwrap();
  let persisted_batch = artifact_store
    .promote_queued_batch_to_inflight()
    .await
    .unwrap()
    .unwrap();

  let buffer_path = temp_directory.path().join("buffer");
  let (buffer, mut producer) = create_trigger_buffer(buffer_path.as_path()).await;
  producer.write(b"one").unwrap();
  producer.write(b"three").unwrap();

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, temp_directory).await;
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;

  let recovered_upload = setup.next_upload().await;
  assert_eq!(recovered_upload.uuid, persisted_batch.upload_uuid);
  assert_eq!(
    *recovered_upload.payload.log_upload().proto_logs,
    vec![b"one".to_vec(), b"two".to_vec()]
  );

  recovered_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: recovered_upload.uuid,
    })
    .unwrap();

  setup
    .wait_for_flush_state(
      &FlushBufferId::ExplicitSessionCapture("flush-1".to_string()),
      false,
    )
    .await;
  assert_eq!(setup.pending_trigger_uploads().await, vec![]);

  // Durable cleanup and release of the buffer's active-upload gate complete independently.
  setup.wait_for_buffer_upload_completion("buffer").await;
  setup.trigger_buffer_upload("buffer").await;

  let later_upload = setup.next_upload().await;
  assert_eq!(later_upload.payload.log_upload().proto_logs.len(), 1);
  assert_eq!(later_upload.payload.log_upload().proto_logs[0], b"three");
}

#[tokio::test(start_paused = true)]
async fn persisted_trigger_upload_prunes_missing_buffers_on_recovery() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "stale-session".to_string(),
      buffers: vec![
        PersistedTriggerUploadBufferProgress::new("buffer-a".to_string()),
        PersistedTriggerUploadBufferProgress::new("buffer-b".to_string()),
      ],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;

  let buffer_path = temp_directory.path().join("buffer-a");
  let (buffer, mut producer) = create_trigger_buffer(buffer_path.as_path()).await;
  producer.write(b"one").unwrap();

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, temp_directory).await;
  setup.add_trigger_buffer("buffer-a", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer-a"]).await;

  let pending_uploads = setup.pending_trigger_uploads().await;
  assert_eq!(pending_uploads.len(), 1);
  assert_eq!(pending_uploads[0].session_id, "stale-session");
  assert_eq!(
    pending_uploads[0].buffer_ids(),
    vec!["buffer-a".to_string()]
  );

  let recovered_upload = setup.next_upload().await;
  assert_eq!(recovered_upload.payload.log_upload().proto_logs.len(), 1);
  assert_eq!(recovered_upload.payload.log_upload().proto_logs[0], b"one");

  recovered_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: recovered_upload.uuid,
    })
    .unwrap();

  // Completion is published only after durable cleanup; scheduler yields do not bound disk I/O.
  setup
    .wait_for_flush_state(
      &FlushBufferId::ExplicitSessionCapture("flush-1".to_string()),
      false,
    )
    .await;
  assert_eq!(setup.pending_trigger_uploads().await, vec![]);
}

#[tokio::test(start_paused = true)]
async fn persisted_trigger_upload_with_no_configured_buffers_is_abandoned() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "session-1".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress::new(
        "missing-buffer".to_string(),
      )],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;

  let artifact_store = TriggerUploadArtifactStore::new(
    temp_directory.path().join("state").join("logger"),
    "flush-1",
    "missing-buffer",
  );
  artifact_store
    .stage_batch(vec![b"one".to_vec()])
    .await
    .unwrap();

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, temp_directory).await;
  setup.sync_trigger_buffer_config(&[]).await;

  let artifact_store = TriggerUploadArtifactStore::new(
    setup.sdk_directory.join("state").join("logger"),
    "flush-1",
    "missing-buffer",
  );

  assert_eq!(
    setup.pending_trigger_uploads().await,
    [] as [PersistedTriggerUpload; 0]
  );
  assert!(artifact_store.queued_batch().await.unwrap().is_none());
  assert!(artifact_store.inflight_batch().await.unwrap().is_none());

  let pinned = Box::pin(setup.log_upload_rx.recv());
  assert!(poll!(pinned).is_pending());
}

#[tokio::test(start_paused = true)]
async fn new_trigger_upload_prunes_stale_state_for_same_buffer() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: "old-upload".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("old-upload".to_string()),
      request_trigger_uuid: None,
      session_id: "old-session".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress {
        buffer_id: "buffer".to_string(),
        lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromArtifact,
        uploaded_batches_count: 1,
        uploaded_logs_count: 1,
        attached_groups: Vec::new(),
      }],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
    })
    .await;

  let old_artifact_store = TriggerUploadArtifactStore::new(
    temp_directory.path().join("state").join("logger"),
    "old-upload",
    "buffer",
  );
  old_artifact_store
    .stage_batch(vec![b"old".to_vec()])
    .await
    .unwrap();
  old_artifact_store
    .promote_queued_batch_to_inflight()
    .await
    .unwrap()
    .unwrap();

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, temp_directory).await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;
  setup.add_trigger_buffer("buffer", buffer).await;
  producer.write(b"new").unwrap();

  setup
    .trigger_upload_tx
    .send(TriggerUpload::new(
      vec!["buffer".to_string()],
      None,
      TriggerUploadSource::ExplicitSessionCapture("new-upload".to_string()),
      "new-session".to_string(),
    ))
    .await
    .unwrap();

  let upload = setup.next_upload().await;
  assert_eq!(upload.payload.log_upload().proto_logs.len(), 1);
  assert_eq!(upload.payload.log_upload().proto_logs[0], b"new");

  assert_eq!(
    setup.pending_trigger_uploads().await,
    vec![PersistedTriggerUpload {
      id: "new-upload".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("new-upload".to_string()),
      request_trigger_uuid: None,
      session_id: "new-session".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress {
        buffer_id: "buffer".to_string(),
        lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromArtifact,
        uploaded_batches_count: 0,
        uploaded_logs_count: 0,
        attached_groups: Vec::new(),
      }],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
    }]
  );

  let old_artifact_store = TriggerUploadArtifactStore::new(
    setup.sdk_directory.join("state").join("logger"),
    "old-upload",
    "buffer",
  );
  assert!(old_artifact_store.queued_batch().await.unwrap().is_none());
  assert!(old_artifact_store.inflight_batch().await.unwrap().is_none());

  upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: upload.uuid,
    })
    .unwrap();

  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn new_trigger_upload_prunes_only_overlapping_buffer_from_older_upload() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: "old-upload".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("old-upload".to_string()),
      request_trigger_uuid: None,
      session_id: "old-session".to_string(),
      buffers: vec![
        PersistedTriggerUploadBufferProgress {
          buffer_id: "buffer".to_string(),
          lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromArtifact,
          uploaded_batches_count: 1,
          uploaded_logs_count: 1,
          attached_groups: Vec::new(),
        },
        PersistedTriggerUploadBufferProgress::new("other".to_string()),
      ],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
    })
    .await;

  let old_artifact_store = TriggerUploadArtifactStore::new(
    temp_directory.path().join("state").join("logger"),
    "old-upload",
    "buffer",
  );
  old_artifact_store
    .stage_batch(vec![b"old".to_vec()])
    .await
    .unwrap();
  old_artifact_store
    .promote_queued_batch_to_inflight()
    .await
    .unwrap()
    .unwrap();

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, temp_directory).await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;
  setup.add_trigger_buffer("buffer", buffer).await;
  producer.write(b"new").unwrap();

  setup
    .trigger_upload_tx
    .send(TriggerUpload::new(
      vec!["buffer".to_string()],
      None,
      TriggerUploadSource::ExplicitSessionCapture("new-upload".to_string()),
      "new-session".to_string(),
    ))
    .await
    .unwrap();

  let upload = setup.next_upload().await;
  assert_eq!(upload.payload.log_upload().proto_logs[0], b"new");

  assert_eq!(
    setup.pending_trigger_uploads().await,
    vec![
      PersistedTriggerUpload {
        id: "old-upload".to_string(),
        source: PersistedTriggerUploadSource::ExplicitSessionCapture("old-upload".to_string()),
        request_trigger_uuid: None,
        session_id: "old-session".to_string(),
        buffers: vec![PersistedTriggerUploadBufferProgress::new(
          "other".to_string()
        )],
        streaming: None,
        lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
      },
      PersistedTriggerUpload {
        id: "new-upload".to_string(),
        source: PersistedTriggerUploadSource::ExplicitSessionCapture("new-upload".to_string()),
        request_trigger_uuid: None,
        session_id: "new-session".to_string(),
        buffers: vec![PersistedTriggerUploadBufferProgress {
          buffer_id: "buffer".to_string(),
          lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromArtifact,
          uploaded_batches_count: 0,
          uploaded_logs_count: 0,
          attached_groups: Vec::new(),
        }],
        streaming: None,
        lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
      }
    ]
  );

  let old_artifact_store = TriggerUploadArtifactStore::new(
    setup.sdk_directory.join("state").join("logger"),
    "old-upload",
    "buffer",
  );
  assert!(old_artifact_store.queued_batch().await.unwrap().is_none());
  assert!(old_artifact_store.inflight_batch().await.unwrap().is_none());

  upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: upload.uuid,
    })
    .unwrap();

  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn active_trigger_upload_is_not_pruned_by_later_request_for_same_buffer() {
  let mut setup = SetupMultiConsumer::new(1, 1000).await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;
  setup.add_trigger_buffer("buffer", buffer).await;
  producer.write(b"one").unwrap();

  setup
    .trigger_upload_tx
    .send(TriggerUpload::new(
      vec!["buffer".to_string()],
      None,
      TriggerUploadSource::ExplicitSessionCapture("old-upload".to_string()),
      "session-1".to_string(),
    ))
    .await
    .unwrap();

  let upload = setup.next_upload().await;

  setup
    .trigger_upload_tx
    .send(TriggerUpload::new(
      vec!["buffer".to_string()],
      None,
      TriggerUploadSource::ExplicitSessionCapture("new-upload".to_string()),
      "session-2".to_string(),
    ))
    .await
    .unwrap();

  for _ in 0 .. 50 {
    tokio::task::yield_now().await;
  }

  assert_eq!(setup.pending_trigger_uploads().await.len(), 1);
  assert_eq!(setup.pending_trigger_uploads().await[0].id, "old-upload");

  let old_artifact_store = TriggerUploadArtifactStore::new(
    setup.sdk_directory.join("state").join("logger"),
    "old-upload",
    "buffer",
  );
  assert!(old_artifact_store.inflight_batch().await.unwrap().is_some());

  let pinned = Box::pin(setup.log_upload_rx.recv());
  assert!(poll!(pinned).is_pending());

  upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: upload.uuid,
    })
    .unwrap();

  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn pruning_last_buffer_marks_old_flush_completed() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  let buffer_id = format!(
    "replacement-buffer-{}",
    temp_directory
      .path()
      .file_name()
      .and_then(|name| name.to_str())
      .unwrap()
  );
  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: "old-upload".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("old-upload".to_string()),
      request_trigger_uuid: None,
      session_id: "old-session".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress {
        buffer_id: buffer_id.clone(),
        lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromArtifact,
        uploaded_batches_count: 1,
        uploaded_logs_count: 1,
        attached_groups: Vec::new(),
      }],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
    })
    .await;

  let (remote_flush_streaming_tx, _remote_flush_streaming_rx) = tokio::sync::mpsc::channel(1);
  let mut setup = SetupMultiConsumer::new_with_remote_streaming_channel(
    1,
    1000,
    temp_directory,
    remote_flush_streaming_tx,
  )
  .await;
  let buffer_directory = TempDir::with_prefix("replacement-buffer-sdk").unwrap();
  let on_disk_buffer_path = buffer_directory.path().join(
    buffer_directory
      .path()
      .file_name()
      .and_then(|name| name.to_str())
      .unwrap(),
  );
  setup
    .process_local_pending_flush_state
    .mark_pending(FlushBufferId::ExplicitSessionCapture(
      "old-upload".to_string(),
    ));
  let (buffer, mut producer) = create_trigger_buffer(on_disk_buffer_path.as_path()).await;

  setup.add_trigger_buffer(&buffer_id, buffer).await;
  setup.sync_trigger_buffer_config(&[&buffer_id]).await;
  for _ in 0 .. 100 {
    match producer.write(b"fresh") {
      Ok(()) => break,
      Err(Error::AbslStatus(AbslCode::FailedPrecondition, message))
        if message == "buffer is locked" =>
      {
        tokio::task::yield_now().await;
      },
      Err(error) => panic!("failed to seed replacement buffer: {error:?}"),
    }
  }

  setup
    .trigger_upload_tx
    .send(TriggerUpload::new(
      vec![buffer_id.clone()],
      None,
      TriggerUploadSource::RemoteCommand("new-upload".to_string()),
      "new-session".to_string(),
    ))
    .await
    .unwrap();

  let upload = setup.next_upload().await;
  assert_eq!(upload.payload.log_upload().proto_logs[0], b"fresh");
  let old_flush_id = FlushBufferId::ExplicitSessionCapture("old-upload".to_string());
  for _ in 0 .. 100 {
    if !setup.flush_is_pending(&old_flush_id) {
      break;
    }

    tokio::task::yield_now().await;
  }
  assert!(!setup.flush_is_pending(&old_flush_id));

  let new_flush_id = FlushBufferId::RemoteCommand("new-upload".to_string());
  for _ in 0 .. 100 {
    if setup.flush_is_pending(&new_flush_id) {
      break;
    }

    tokio::task::yield_now().await;
  }
  assert!(setup.flush_is_pending(&new_flush_id));

  upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: upload.uuid,
    })
    .unwrap();

  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn recovery_prefers_newest_persisted_upload_for_same_buffer() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  let store = PendingTriggerUploadsStore::new(temp_directory.path());
  store
    .upsert(PersistedTriggerUpload {
      id: "old-upload".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("old-upload".to_string()),
      request_trigger_uuid: None,
      session_id: "session-old".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress {
        buffer_id: "buffer".to_string(),
        lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromArtifact,
        uploaded_batches_count: 1,
        uploaded_logs_count: 1,
        attached_groups: Vec::new(),
      }],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
    })
    .await;
  TriggerUploadArtifactStore::new(
    temp_directory.path().join("state").join("logger"),
    "old-upload",
    "buffer",
  )
  .stage_batch(vec![b"old".to_vec()])
  .await
  .unwrap();
  TriggerUploadArtifactStore::new(
    temp_directory.path().join("state").join("logger"),
    "old-upload",
    "buffer",
  )
  .promote_queued_batch_to_inflight()
  .await
  .unwrap()
  .unwrap();

  store
    .upsert(PersistedTriggerUpload {
      id: "new-upload".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("new-upload".to_string()),
      request_trigger_uuid: None,
      session_id: "session-new".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress {
        buffer_id: "buffer".to_string(),
        lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromArtifact,
        uploaded_batches_count: 1,
        uploaded_logs_count: 1,
        attached_groups: Vec::new(),
      }],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
    })
    .await;
  let new_artifact_store = TriggerUploadArtifactStore::new(
    temp_directory.path().join("state").join("logger"),
    "new-upload",
    "buffer",
  );
  new_artifact_store
    .stage_batch(vec![b"new".to_vec()])
    .await
    .unwrap();
  let new_batch = new_artifact_store
    .promote_queued_batch_to_inflight()
    .await
    .unwrap()
    .unwrap();

  let buffer_path = temp_directory.path().join("buffer");
  let (buffer, _producer) = create_trigger_buffer(buffer_path.as_path()).await;

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, temp_directory).await;
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;

  let recovered_upload = setup.next_upload().await;
  assert_eq!(recovered_upload.uuid, new_batch.upload_uuid);
  assert_eq!(recovered_upload.payload.log_upload().proto_logs.len(), 1);
  assert_eq!(recovered_upload.payload.log_upload().proto_logs[0], b"new");

  assert_eq!(setup.pending_trigger_uploads().await.len(), 1);
  assert_eq!(setup.pending_trigger_uploads().await[0].id, "new-upload");

  let old_artifact_store = TriggerUploadArtifactStore::new(
    setup.sdk_directory.join("state").join("logger"),
    "old-upload",
    "buffer",
  );
  assert!(old_artifact_store.queued_batch().await.unwrap().is_none());
  assert!(old_artifact_store.inflight_batch().await.unwrap().is_none());

  recovered_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: recovered_upload.uuid,
    })
    .unwrap();

  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn shared_request_trigger_uuid_does_not_replace_durable_local_upload_id() {
  let mut setup = SetupMultiConsumer::new(1, 1000).await;
  let (buffer_a, mut producer_a) =
    create_trigger_buffer(setup.sdk_directory.join("buffer-a").as_path()).await;
  let (buffer_b, mut producer_b) =
    create_trigger_buffer(setup.sdk_directory.join("buffer-b").as_path()).await;
  setup.add_trigger_buffer("buffer-a", buffer_a).await;
  setup.add_trigger_buffer("buffer-b", buffer_b).await;
  setup
    .sync_trigger_buffer_config(&["buffer-a", "buffer-b"])
    .await;
  producer_a.write(b"one").unwrap();
  producer_b.write(b"two").unwrap();

  let shared_request_trigger_uuid = "shared-trigger".to_string();
  setup
    .trigger_upload_tx
    .send(TriggerUpload::new_with_request_trigger_uuid(
      vec!["buffer-a".to_string()],
      None,
      TriggerUploadSource::WorkflowAction("workflow-action-a".to_string()),
      shared_request_trigger_uuid.clone(),
      "session-a".to_string(),
    ))
    .await
    .unwrap();
  setup.next_upload().await;

  setup
    .trigger_upload_tx
    .send(TriggerUpload::new_with_request_trigger_uuid(
      vec!["buffer-b".to_string()],
      None,
      TriggerUploadSource::WorkflowAction("workflow-action-b".to_string()),
      shared_request_trigger_uuid.clone(),
      "session-b".to_string(),
    ))
    .await
    .unwrap();
  setup.next_upload().await;

  let pending_uploads = setup.pending_trigger_uploads().await;
  assert_eq!(2, pending_uploads.len());
  assert_eq!(
    vec![
      "workflow-action-a".to_string(),
      "workflow-action-b".to_string()
    ],
    pending_uploads
      .iter()
      .map(|upload| upload.id.clone())
      .collect::<Vec<_>>()
  );
  assert!(pending_uploads.iter().all(|upload| {
    upload.request_trigger_uuid.as_deref() == Some(shared_request_trigger_uuid.as_str())
  }));
}

#[tokio::test(start_paused = true)]
async fn live_remote_trigger_upload_persists_across_shutdown() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  let (remote_flush_streaming_tx, mut remote_flush_streaming_rx) = tokio::sync::mpsc::channel(1);

  let mut setup = SetupMultiConsumer::new_with_remote_streaming_channel(
    1,
    1000,
    temp_directory,
    remote_flush_streaming_tx,
  )
  .await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;

  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;
  producer.write(b"one").unwrap();

  setup
    .trigger_upload_tx
    .send(TriggerUpload::new(
      vec!["buffer".to_string()],
      Some(TriggerUploadStreaming {
        destination_buffer_ids: vec!["default".to_string()],
        max_logs_count: None,
      }),
      TriggerUploadSource::RemoteCommand("flush-1".to_string()),
      "session-1".to_string(),
    ))
    .await
    .unwrap();

  let upload = setup.next_upload().await;
  assert_eq!(upload.payload.log_upload().proto_logs.len(), 1);
  assert_eq!(setup.pending_trigger_uploads().await.len(), 1);
  assert!(matches!(
    remote_flush_streaming_rx.try_recv(),
    Err(tokio::sync::mpsc::error::TryRecvError::Empty)
  ));

  let sdk_directory = setup.shutdown_persisting_directory().await;

  let pending_uploads = PendingTriggerUploadsStore::new(&sdk_directory)
    .pending_uploads()
    .await;
  assert_eq!(pending_uploads.len(), 1);
  assert_eq!(pending_uploads[0].id, "flush-1");
  assert_eq!(
    pending_uploads[0].source,
    PersistedTriggerUploadSource::RemoteCommand("flush-1".to_string())
  );
  assert_eq!(pending_uploads[0].buffer_ids(), vec!["buffer".to_string()]);
  assert_eq!(
    pending_uploads[0].streaming,
    Some(PersistedTriggerUploadStreaming {
      destination_buffer_ids: vec!["default".to_string()],
      max_logs_count: None,
    })
  );

  let artifact_store = TriggerUploadArtifactStore::new(
    sdk_directory.join("state").join("logger"),
    "flush-1",
    "buffer",
  );
  assert!(artifact_store.inflight_batch().await.unwrap().is_some());

  std::fs::remove_dir_all(&sdk_directory).unwrap();
}

#[tokio::test(start_paused = true)]
async fn remote_streaming_activation_channel_closure_preserves_flush_completion() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  let (remote_flush_streaming_tx, remote_flush_streaming_rx) = tokio::sync::mpsc::channel(1);
  drop(remote_flush_streaming_rx);

  let mut setup = SetupMultiConsumer::new_with_remote_streaming_channel(
    1,
    1000,
    temp_directory,
    remote_flush_streaming_tx,
  )
  .await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;

  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;
  producer.write(b"one").unwrap();

  let flush_id = FlushBufferId::RemoteCommand("flush-1".to_string());
  setup
    .trigger_upload_tx
    .send(TriggerUpload::new(
      vec!["buffer".to_string()],
      Some(TriggerUploadStreaming {
        destination_buffer_ids: vec!["default".to_string()],
        max_logs_count: None,
      }),
      TriggerUploadSource::RemoteCommand("flush-1".to_string()),
      "session-1".to_string(),
    ))
    .await
    .unwrap();

  setup.wait_for_flush_state(&flush_id, true).await;
  assert!(setup.flush_is_pending(&flush_id));
  let upload = setup.next_upload().await;
  assert!(setup.flush_is_pending(&flush_id));

  upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: upload.uuid,
    })
    .unwrap();

  for _ in 0 .. 100 {
    tokio::task::yield_now().await;
  }

  assert!(setup.flush_is_pending(&flush_id));
  assert_eq!(setup.pending_trigger_uploads().await.len(), 1);

  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn remote_command_upload_does_not_emit_request_trigger_uuid_on_recovery() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  let (remote_flush_streaming_tx, _remote_flush_streaming_rx) = tokio::sync::mpsc::channel(1);

  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::RemoteCommand("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "session-1".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress::new(
        "buffer".to_string(),
      )],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;

  let buffer_path = temp_directory.path().join("buffer");
  let (buffer, mut producer) = create_trigger_buffer(buffer_path.as_path()).await;
  producer.write(b"one").unwrap();

  let mut setup = SetupMultiConsumer::new_with_remote_streaming_channel(
    1,
    1000,
    temp_directory,
    remote_flush_streaming_tx,
  )
  .await;
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;

  let recovered_upload = setup.next_upload().await;
  assert_eq!(recovered_upload.payload.log_upload().proto_logs.len(), 1);
  assert_eq!(
    recovered_upload.payload.log_upload().trigger_uuids,
    [] as [String; 0]
  );
}

#[tokio::test(start_paused = true)]
async fn recovered_device_command_upload_reuses_persisted_progress_metadata() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  let metadata = DeviceCommandUploadMetadata {
    command_id: "a51bce65-a56f-46ac-a1a1-3bcc3a4b6a1e".to_string(),
    total_result_bytes: 123,
  };
  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: metadata.command_id.clone(),
      source: PersistedTriggerUploadSource::RemoteDeviceCommand(metadata.clone()),
      request_trigger_uuid: None,
      session_id: "session-1".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress::new(
        "buffer".to_string(),
      )],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;

  let buffer_path = temp_directory.path().join("buffer");
  let (buffer, mut producer) = create_trigger_buffer(buffer_path.as_path()).await;
  producer
    .write(&make_test_log(time::OffsetDateTime::now_utc()))
    .unwrap();

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, temp_directory).await;
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;

  let recovered_upload = setup.next_upload().await;
  let progress = recovered_upload
    .payload
    .log_upload()
    .command_id
    .as_deref()
    .expect("recovered command upload ID");
  assert_eq!(progress, metadata.command_id);
}

#[tokio::test(start_paused = true)]
async fn queued_device_command_artifact_is_deduped_against_buffer_on_restart() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  let metadata = DeviceCommandUploadMetadata {
    command_id: "a51bce65-a56f-46ac-a1a1-3bcc3a4b6a1e".to_string(),
    total_result_bytes: 123,
  };
  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: metadata.command_id.clone(),
      source: PersistedTriggerUploadSource::RemoteDeviceCommand(metadata.clone()),
      request_trigger_uuid: None,
      session_id: "session-1".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress {
        buffer_id: "buffer".to_string(),
        lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromBuffer,
        uploaded_batches_count: 0,
        uploaded_logs_count: 0,
        attached_groups: Vec::new(),
      }],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromBuffer,
    })
    .await;

  let raw_log = make_test_log(time::OffsetDateTime::now_utc());
  let mut tagged_log = raw_log.clone();
  append_command_stream_id(&mut tagged_log, &metadata.command_id).unwrap();
  TriggerUploadArtifactStore::new(
    temp_directory.path().join("state").join("logger"),
    &metadata.command_id,
    "buffer",
  )
  .stage_batch(vec![tagged_log.clone()])
  .await
  .unwrap();

  let buffer_path = temp_directory.path().join("buffer");
  let (buffer, mut producer) = create_trigger_buffer(buffer_path.as_path()).await;
  producer.write(&raw_log).unwrap();

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, temp_directory).await;
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;

  let recovered_upload = setup.next_upload().await;
  assert_eq!(
    *recovered_upload.payload.log_upload().proto_logs,
    vec![tagged_log]
  );
  recovered_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: recovered_upload.uuid,
    })
    .unwrap();

  let pinned = Box::pin(setup.log_upload_rx.recv());
  assert!(poll!(pinned).is_pending());
  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn dropped_device_command_admission_releases_buffer() {
  let mut setup = SetupMultiConsumer::new(1, 1000).await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;
  producer.write(b"one").unwrap();
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;

  let (trigger_upload, admission_rx, completion_rx) =
    TriggerUpload::new_device_command_with_completion(
      vec!["buffer".to_string()],
      "a51bce65-a56f-46ac-a1a1-3bcc3a4b6a1e".to_string(),
      "session-1".to_string(),
    );
  drop(admission_rx);
  setup.trigger_upload_tx.send(trigger_upload).await.unwrap();

  assert_matches!(
    completion_rx.await,
    Ok(bd_api::TriggerUploadCompletion::Failed)
  );
  assert_eq!(
    setup.pending_trigger_uploads().await,
    [] as [PersistedTriggerUpload; 0]
  );

  setup.trigger_buffer_upload("buffer").await;
  let upload = setup.next_upload().await;
  assert_eq!(upload.payload.log_upload().proto_logs.len(), 1);
  upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: upload.uuid,
    })
    .unwrap();
  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn device_command_admission_rejects_active_buffer() {
  let mut setup = SetupMultiConsumer::new(1, 1000).await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;
  producer.write(b"one").unwrap();
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;

  let (first_upload, first_admission_rx, first_completion_rx) =
    TriggerUpload::new_device_command_with_completion(
      vec!["buffer".to_string()],
      "a51bce65-a56f-46ac-a1a1-3bcc3a4b6a1e".to_string(),
      "session-1".to_string(),
    );
  setup.trigger_upload_tx.send(first_upload).await.unwrap();
  let first_admission = first_admission_rx.await.unwrap();
  first_admission.start_upload_tx.send(()).unwrap();
  let first_upload = setup.next_upload().await;

  let (second_upload, second_admission_rx, second_completion_rx) =
    TriggerUpload::new_device_command_with_completion(
      vec!["buffer".to_string()],
      "a51bce65-a56f-46ac-a1a1-3bcc3a4b6a1e".to_string(),
      "session-1".to_string(),
    );
  setup.trigger_upload_tx.send(second_upload).await.unwrap();

  assert!(second_admission_rx.await.is_err());
  assert_matches!(
    second_completion_rx.await,
    Ok(bd_api::TriggerUploadCompletion::Failed)
  );

  first_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: first_upload.uuid,
    })
    .unwrap();
  assert_matches!(
    first_completion_rx.await,
    Ok(bd_api::TriggerUploadCompletion::Completed { .. })
  );
  assert_eq!(
    setup.pending_trigger_uploads().await,
    [] as [PersistedTriggerUpload; 0]
  );
  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn dropped_device_command_start_signal_releases_buffer() {
  let mut setup = SetupMultiConsumer::new(1, 1000).await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;
  producer.write(b"one").unwrap();
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;

  let (trigger_upload, admission_rx, completion_rx) =
    TriggerUpload::new_device_command_with_completion(
      vec!["buffer".to_string()],
      "a51bce65-a56f-46ac-a1a1-3bcc3a4b6a1e".to_string(),
      "session-1".to_string(),
    );
  setup.trigger_upload_tx.send(trigger_upload).await.unwrap();

  let admission = admission_rx.await.unwrap();
  assert_eq!(
    setup.pending_trigger_uploads().await,
    [] as [PersistedTriggerUpload; 0]
  );
  drop(admission.start_upload_tx);
  assert_matches!(
    completion_rx.await,
    Ok(bd_api::TriggerUploadCompletion::Failed)
  );
  assert_eq!(
    setup.pending_trigger_uploads().await,
    [] as [PersistedTriggerUpload; 0]
  );

  setup.trigger_buffer_upload("buffer").await;
  let upload = setup.next_upload().await;
  assert_eq!(upload.payload.log_upload().proto_logs.len(), 1);
  upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: upload.uuid,
    })
    .unwrap();
  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn pending_device_command_admission_does_not_block_other_uploads() {
  let mut setup = SetupMultiConsumer::new(1, 1000).await;
  let (first_buffer, mut first_producer) =
    create_trigger_buffer(setup.sdk_directory.join("first").as_path()).await;
  let (second_buffer, mut second_producer) =
    create_trigger_buffer(setup.sdk_directory.join("second").as_path()).await;
  first_producer.write(b"first").unwrap();
  second_producer.write(b"second").unwrap();
  setup.add_trigger_buffer("first", first_buffer).await;
  setup.add_trigger_buffer("second", second_buffer).await;
  setup.sync_trigger_buffer_config(&["first", "second"]).await;

  let (device_command_upload, admission_rx, completion_rx) =
    TriggerUpload::new_device_command_with_completion(
      vec!["first".to_string()],
      "a51bce65-a56f-46ac-a1a1-3bcc3a4b6a1e".to_string(),
      "session-1".to_string(),
    );
  setup
    .trigger_upload_tx
    .send(device_command_upload)
    .await
    .unwrap();
  let _admission = admission_rx.await.unwrap();

  setup.trigger_buffer_upload("second").await;
  let upload = tokio::time::timeout(std::time::Duration::from_secs(1), setup.next_upload())
    .await
    .expect("pending device-command admission should not block the manager");
  assert_eq!(upload.payload.log_upload().proto_logs, vec![b"second"]);
  upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: upload.uuid,
    })
    .unwrap();

  tokio::task::yield_now().await;
  tokio::time::advance(std::time::Duration::from_secs(30)).await;
  assert_matches!(
    completion_rx.await,
    Ok(bd_api::TriggerUploadCompletion::Failed)
  );

  setup.trigger_buffer_upload("first").await;
  let upload = setup.next_upload().await;
  assert_eq!(upload.payload.log_upload().proto_logs, vec![b"first"]);
  upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: upload.uuid,
    })
    .unwrap();
  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn device_command_admission_total_aggregates_transformed_batches() {
  let mut setup = SetupMultiConsumer::new(1, 1000).await;
  let (first_buffer, mut first_producer) =
    create_trigger_buffer(setup.sdk_directory.join("first").as_path()).await;
  let (second_buffer, mut second_producer) =
    create_trigger_buffer(setup.sdk_directory.join("second").as_path()).await;
  setup.add_trigger_buffer("first", first_buffer).await;
  setup.add_trigger_buffer("second", second_buffer).await;
  first_producer
    .write(&make_test_log(time::OffsetDateTime::now_utc()))
    .unwrap();
  second_producer
    .write(&make_test_log(time::OffsetDateTime::now_utc()))
    .unwrap();

  let command_id = "a51bce65-a56f-46ac-a1a1-3bcc3a4b6a1e".to_string();
  let (trigger_upload, admission_rx, completion_rx) =
    TriggerUpload::new_device_command_with_completion(
      vec!["first".to_string(), "second".to_string()],
      command_id.clone(),
      "session-1".to_string(),
    );
  setup.trigger_upload_tx.send(trigger_upload).await.unwrap();

  let admission = admission_rx.await.unwrap();
  admission.start_upload_tx.send(()).unwrap();

  let mut uploaded_bytes = 0u64;
  for _ in 0 .. 2 {
    let log_upload = setup.next_upload().await;
    let progress = log_upload
      .payload
      .log_upload()
      .command_id
      .as_deref()
      .expect("device command upload ID");
    assert_eq!(progress, command_id);
    for encoded_log in &log_upload.payload.log_upload().proto_logs {
      uploaded_bytes = uploaded_bytes
        .checked_add(u64::try_from(encoded_log.len()).unwrap())
        .unwrap();
    }
    log_upload
      .response_tx
      .send(UploadResponse {
        success: true,
        uuid: log_upload.uuid,
      })
      .unwrap();
  }

  assert_eq!(uploaded_bytes, admission.total_result_bytes);
  assert_matches!(
    completion_rx.await.unwrap(),
    bd_api::TriggerUploadCompletion::Completed {
      uploaded_log_count: 2,
      output_truncated: false,
    }
  );
  setup.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn remote_streaming_activation_waits_for_channel_capacity_before_completing_flush() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  let (remote_flush_streaming_tx, mut remote_flush_streaming_rx) = tokio::sync::mpsc::channel(1);
  remote_flush_streaming_tx
    .send(RemoteFlushStreamingRequest::new(
      "existing-request".to_string(),
      vec!["prefill".to_string()],
      "session-0".to_string(),
      TriggerUploadStreaming {
        destination_buffer_ids: vec![],
        max_logs_count: None,
      },
    ))
    .await
    .unwrap();

  let mut setup = SetupMultiConsumer::new_with_remote_streaming_channel(
    1,
    1000,
    temp_directory,
    remote_flush_streaming_tx,
  )
  .await;
  let (buffer, mut producer) =
    create_trigger_buffer(setup.sdk_directory.join("buffer").as_path()).await;

  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;
  producer.write(b"one").unwrap();

  let flush_id = FlushBufferId::RemoteCommand("flush-1".to_string());
  setup
    .trigger_upload_tx
    .send(TriggerUpload::new(
      vec!["buffer".to_string()],
      Some(TriggerUploadStreaming {
        destination_buffer_ids: vec!["default".to_string()],
        max_logs_count: None,
      }),
      TriggerUploadSource::RemoteCommand("flush-1".to_string()),
      "session-1".to_string(),
    ))
    .await
    .unwrap();

  setup.wait_for_flush_state(&flush_id, true).await;
  assert!(setup.flush_is_pending(&flush_id));
  let upload = setup.next_upload().await;
  assert!(setup.flush_is_pending(&flush_id));
  upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: upload.uuid,
    })
    .unwrap();

  assert!(setup.flush_is_pending(&flush_id));

  let queued_request = remote_flush_streaming_rx.recv().await.unwrap();
  assert_eq!(queued_request.id, "existing-request");

  let activated_request = remote_flush_streaming_rx.recv().await.unwrap();
  assert_eq!(activated_request.id, "flush-1");
  assert_eq!(activated_request.buffer_ids, vec!["buffer".to_string()]);

  setup.wait_for_flush_state(&flush_id, false).await;
  assert!(!setup.flush_is_pending(&flush_id));

  setup.shutdown().await;
}

#[tokio::test]
async fn log_streaming() {
  let buffer = bd_buffer::buffer::VolatileRingBuffer::new(
    "test".to_string(),
    1024 * 1024,
    Arc::new(RingBufferStats::default()),
    |_| {},
    |_| {},
    None::<fn(Option<&[u8]>)>,
  );

  let mut producer = buffer.clone().register_producer().unwrap();

  let consumer = buffer.clone().register_consumer().unwrap();

  let shutdown_trigger = ComponentShutdownTrigger::default();
  let runtime_loader = ConfigLoader::new(&PathBuf::from("."));

  let (log_upload_tx, mut log_upload_rx) = tokio::sync::mpsc::channel(1);
  let upload_service = service::new(
    log_upload_tx,
    shutdown_trigger.make_shutdown(),
    &runtime_loader,
    &Collector::default().scope(""),
  );

  tokio::task::spawn(async move {
    StreamedBufferUpload {
      consumer,
      log_upload_service: upload_service,
      shutdown: shutdown_trigger.make_shutdown(),
      batch_builder: BatchBuilder::new(make_flags(&runtime_loader)),
    }
    .start()
    .await
    .unwrap();
  });

  producer.write(b"data").unwrap();
  producer.write(b"more data").unwrap();

  assert_matches!(log_upload_rx.recv().await.unwrap(), DataUpload::AcklessLogsUpload(upload) => {
      assert_eq!(upload.proto_logs.len(), 2);
    assert_eq!(upload.proto_logs[0], b"data");
    assert_eq!(upload.proto_logs[1], b"more data");
  });
}

#[tokio::test]
async fn streaming_batch_size_flag() {
  use bd_buffer::buffer::VolatileRingBuffer;
  use bd_client_stats_store::Collector;
  use std::sync::Arc;

  let buffer = VolatileRingBuffer::new(
    "test_stream_batch".to_string(),
    1024 * 1024,
    Arc::new(bd_buffer::RingBufferStats::default()),
    |_| {},
    |_| {},
    None::<fn(Option<&[u8]>)>,
  );

  let mut producer = buffer.clone().register_producer().unwrap();
  let consumer = buffer.clone().register_consumer().unwrap();
  let shutdown_trigger = ComponentShutdownTrigger::default();
  let runtime_loader = ConfigLoader::new(&PathBuf::from("."));
  let (log_upload_tx, mut log_upload_rx) = tokio::sync::mpsc::channel(1);
  // Set streaming batch size to 2
  runtime_loader
    .update_snapshot(make_simple_update(vec![(
      bd_runtime::runtime::log_upload::BatchSizeFlag::path(),
      ValueKind::Int(2),
    )]))
    .await
    .unwrap();

  let upload_service = service::new(
    log_upload_tx,
    shutdown_trigger.make_shutdown(),
    &runtime_loader,
    &Collector::default().scope(""),
  );

  tokio::task::spawn(async move {
    StreamedBufferUpload {
      consumer,
      log_upload_service: upload_service,
      batch_builder: BatchBuilder::new(make_flags(&runtime_loader)),
      shutdown: shutdown_trigger.make_shutdown(),
    }
    .start()
    .await
    .unwrap();
  });

  // Write three logs; expect the first upload to contain two logs due to batch size
  producer.write(b"foo").unwrap();
  producer.write(b"bar").unwrap();
  producer.write(b"baz").unwrap();

  // Should batch foo+bar (due to batch size = 2)
  assert_matches!(log_upload_rx.recv().await.unwrap(), DataUpload::AcklessLogsUpload(upload) => {
    assert_eq!(upload.proto_logs, vec![b"foo".to_vec(), b"bar".to_vec()]);
  });

  // Next upload should contain "baz"
  assert_matches!(log_upload_rx.recv().await.unwrap(), DataUpload::AcklessLogsUpload(upload) => {
    assert_eq!(upload.proto_logs, vec![b"baz".to_vec()]);
  });
}

#[tokio::test]
async fn log_streaming_shutdown() {
  let buffer = bd_buffer::buffer::VolatileRingBuffer::new(
    "test".to_string(),
    1024 * 1024,
    Arc::new(RingBufferStats::default()),
    |_| {},
    |_| {},
    None::<fn(Option<&[u8]>)>,
  );

  let mut producer = buffer.clone().register_producer().unwrap();

  let consumer = buffer.clone().register_consumer().unwrap();

  // During real usage the service and the consumer task have different shutdown handles. We want
  // to make sure that the per-consumer task shutdown works right.
  let global_shutdown_trigger = ComponentShutdownTrigger::default();
  let shutdown_trigger = ComponentShutdownTrigger::default();
  let runtime_loader = ConfigLoader::new(&PathBuf::from("."));

  let (log_upload_tx, mut log_upload_rx) = tokio::sync::mpsc::channel(1);
  let upload_service = service::new(
    log_upload_tx,
    global_shutdown_trigger.make_shutdown(),
    &runtime_loader,
    &Collector::default().scope(""),
  );

  let shutdown = shutdown_trigger.make_shutdown();

  let task_handle = tokio::task::spawn(async move {
    StreamedBufferUpload {
      consumer,
      log_upload_service: upload_service,
      shutdown,
      batch_builder: BatchBuilder::new(make_flags(&runtime_loader)),
    }
    .start()
    .await
    .unwrap();
  });

  producer.write(b"data").unwrap();

  // Receive the upload request but do not complete it.
  assert_matches!(log_upload_rx.recv().await.unwrap(), DataUpload::AcklessLogsUpload(upload) => {
    assert_eq!(upload.proto_logs[0], b"data");
  });

  // Perform a shutdown, making sure that we complete the shutdown even if there is a pending
  // upload.
  shutdown_trigger.shutdown().await;
  task_handle.await.unwrap();
}

async fn create_continuous_buffer(buffer: &Path) -> (Arc<Buffer>, bd_buffer::Producer) {
  let retention_registry = Arc::new(RetentionRegistry::new(
    bd_runtime::runtime::IntWatch::new_for_testing(0),
  ));
  let retention_handle = retention_registry.create_handle().await;
  retention_handle.update_retention_micros(RetentionHandle::RETENTION_NONE);
  create_buffer(false, buffer, retention_handle)
}

fn create_continuous_buffer_with_retention(
  buffer: &Path,
  retention_handle: RetentionHandle,
) -> (Arc<Buffer>, bd_buffer::Producer) {
  create_buffer(false, buffer, retention_handle)
}

async fn create_trigger_buffer(buffer: &Path) -> (Arc<Buffer>, bd_buffer::Producer) {
  let retention_registry = Arc::new(RetentionRegistry::new(
    bd_runtime::runtime::IntWatch::new_for_testing(0),
  ));
  create_buffer(true, buffer, retention_registry.create_handle().await)
}

fn create_buffer(
  trigger_buffer: bool,
  buffer: &Path,
  retention_handle: RetentionHandle,
) -> (Arc<Buffer>, bd_buffer::Producer) {
  let buffer_name = buffer
    .file_name()
    .and_then(|name| name.to_str())
    .unwrap_or("test");
  let (generic_ring_buffer, _) = Buffer::new(
    buffer_name,
    1000,
    buffer.to_path_buf(),
    100_000,
    trigger_buffer,
    Counter::default(),
    Counter::default(),
    Counter::default(),
    Counter::default(),
    Counter::default(),
    retention_handle,
  )
  .unwrap();

  (
    generic_ring_buffer.clone(),
    generic_ring_buffer.new_thread_local_producer().unwrap(),
  )
}

fn interned_log(version: u8) -> Vec<u8> {
  // `field_set_version` (field 11) only: enough for the uploader, which reads no other field.
  vec![0x58, version]
}

fn string_fields(entries: &[(&str, &str)]) -> bd_field_interning::table::FieldMap {
  entries
    .iter()
    .map(|(key, value)| {
      (
        (*key).to_string(),
        bd_proto::protos::logging::payload::Data {
          data_type: Some(
            bd_proto::protos::logging::payload::data::Data_type::StringData((*value).to_string()),
          ),
          ..Default::default()
        },
      )
    })
    .collect()
}

async fn field_set_table(directory: &TempDir, collector: &Collector) -> FieldSetTable {
  let (table, _) = bd_field_interning::table::VersionTable::open(
    directory.path().to_path_buf(),
    bd_field_interning::table::MIN_TABLE_BYTES,
    Arc::new(bd_time::SystemTimeProvider),
  )
  .await
  .unwrap();
  FieldSetTable::for_test(table, &collector.scope("field_interning"))
}

#[tokio::test]
async fn batch_keeps_field_sets_resolved_before_a_rotation() {
  let directory = TempDir::with_prefix("consumertest").unwrap();
  let collector = Collector::default();
  let table = field_set_table(&directory, &collector).await;
  table
    .write(1, true, &string_fields(&[("a", "1")]), &[])
    .await
    .unwrap();

  let runtime_loader = ConfigLoader::new(directory.path());
  let mut flags = make_flags(&runtime_loader);
  flags.field_sets = table.clone();
  let mut batch = BatchBuilder::new(flags);
  batch.add_log(interned_log(1));

  // Later versions push version 1 out of the table's window while the batch is being built.
  let value = "x".repeat(100);
  for version in 2 ..= 100u64 {
    table
      .write(
        version,
        false,
        &string_fields(&[("a", &format!("{value}{version}"))]),
        &[],
      )
      .await
      .unwrap();
  }
  assert_eq!(table.resolve(1), None);

  // A second log referring to the same version reuses the set already in the batch.
  batch.add_log(interned_log(1));
  let (logs, field_sets) = batch.take();
  assert_eq!(logs.len(), 2);
  assert_eq!(
    field_sets,
    vec![bd_field_interning::table::field_set(
      1,
      &string_fields(&[("a", "1")])
    )]
  );

  // A new batch can no longer resolve it: the log uploads without its set, the device counts it as
  // beyond the window, and the server marks it.
  batch.add_log(interned_log(1));
  let (logs, field_sets) = batch.take();
  assert_eq!(field_sets, vec![]);
  assert_eq!(
    collector
      .scope("field_interning")
      .counter("logs_beyond_window")
      .get(),
    1
  );
  let hydrated = bd_test_helpers::test_api_server::log_upload::hydrate_logs(
    &bd_proto::protos::client::api::LogUploadRequest {
      proto_logs: logs,
      ..Default::default()
    },
  );
  assert_eq!(hydrated[0].fields.len(), 1);
  assert_eq!(
    hydrated[0].fields[0].key,
    bd_test_helpers::test_api_server::log_upload::PERSISTENT_FIELDS_UNAVAILABLE
  );
}

#[tokio::test]
async fn field_sets_count_toward_the_batch_byte_limit() {
  let directory = TempDir::with_prefix("consumertest").unwrap();
  let collector = Collector::default();
  let table = field_set_table(&directory, &collector).await;
  table
    .write(1, true, &string_fields(&[("large", &"x".repeat(200))]), &[])
    .await
    .unwrap();

  let runtime_loader = ConfigLoader::new(directory.path());
  runtime_loader
    .update_snapshot(make_simple_update(vec![(
      bd_runtime::runtime::log_upload::BatchSizeBytesFlag::path(),
      ValueKind::Int(100),
    )]))
    .await
    .unwrap();
  let mut flags = make_flags(&runtime_loader);
  flags.field_sets = table;

  // A two-byte log is far below the limit on its own, but its set is not.
  let mut batch = BatchBuilder::new(flags);
  batch.add_log(vec![0x08, 0x01]);
  assert!(!batch.limit_reached());
  batch.add_log(interned_log(1));
  assert!(batch.limit_reached());
}

#[tokio::test(start_paused = true)]
async fn recovered_trigger_batch_without_its_table_uploads_without_field_sets() {
  let temp_directory = TempDir::with_prefix("consumertest").unwrap();
  PendingTriggerUploadsStore::new(temp_directory.path())
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "session-1".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress {
        buffer_id: "buffer".to_string(),
        lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromArtifact,
        uploaded_batches_count: 0,
        uploaded_logs_count: 0,
        attached_groups: Vec::new(),
      }],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
    })
    .await;

  // The previous process staged an interned log. Staged batches do not keep their field sets, and
  // this process has no version table, so the batch uploads without its set and the server marks
  // its logs: the accepted loss when a trigger upload is interrupted and the table is lost or
  // rotates past the batch before the restart.
  let store = TriggerUploadArtifactStore::new(
    temp_directory.path().join("state").join("logger"),
    "flush-1",
    "buffer",
  );
  store.stage_batch(vec![interned_log(1)]).await.unwrap();
  store
    .promote_queued_batch_to_inflight()
    .await
    .unwrap()
    .unwrap();

  let buffer_path = temp_directory.path().join("buffer");
  let (buffer, _producer) = create_trigger_buffer(buffer_path.as_path()).await;

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, temp_directory).await;
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;

  let recovered_upload = setup.next_upload().await;
  assert_eq!(
    recovered_upload.payload.log_upload().proto_logs,
    vec![interned_log(1)]
  );
  assert_eq!(recovered_upload.payload.log_upload().field_sets, vec![]);
  recovered_upload
    .response_tx
    .send(UploadResponse {
      success: true,
      uuid: recovered_upload.uuid,
    })
    .unwrap();
}

#[tokio::test]
async fn recovered_batch_field_sets_resolve_once_per_version() {
  let directory = TempDir::with_prefix("consumertest").unwrap();
  let collector = Collector::default();
  let table = field_set_table(&directory, &collector).await;
  table
    .write(1, true, &string_fields(&[("a", "1")]), &[])
    .await
    .unwrap();

  let logs = [
    interned_log(1),
    interned_log(1),
    interned_log(2),
    // A log without a version.
    Vec::new(),
  ];
  assert_eq!(
    super::resolve_field_sets(&table, &logs),
    vec![bd_field_interning::table::field_set(
      1,
      &string_fields(&[("a", "1")])
    )]
  );
  // Version 2 is not in the table. The server counts its log as missing its set, so the device
  // does not count it as beyond the window.
  assert_eq!(
    collector
      .scope("field_interning")
      .counter("logs_beyond_window")
      .get(),
    0
  );
}

#[tokio::test(start_paused = true)]
async fn group_recovery_preserves_staged_membership_and_attaches_to_unread_logs() {
  use bd_api::upload::GroupUploadGrant;

  let directory = TempDir::with_prefix("group-upload").unwrap();
  let now = super::group_now();
  let first = GroupUploadGrant {
    dump_id: uuid::Uuid::new_v4().to_string(),
    expires_at_ms: now + 60_000,
  };
  let second = GroupUploadGrant {
    dump_id: uuid::Uuid::new_v4().to_string(),
    ..first.clone()
  };
  let mut progress = PersistedTriggerUploadBufferProgress::new("buffer".into());
  progress.attached_groups.push(second.clone());
  let registry = PendingTriggerUploadsStore::new(directory.path());
  registry
    .upsert_durably(PersistedTriggerUpload {
      id: first.dump_id.clone(),
      source: PersistedTriggerUploadSource::RecordGroup(first.clone()),
      request_trigger_uuid: None,
      session_id: "session".into(),
      buffers: vec![progress],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
    })
    .await
    .unwrap();
  let store = TriggerUploadArtifactStore::new(
    directory.path().join("state/logger"),
    &first.dump_id,
    "buffer",
  );
  let original = store
    .stage_group_batch(
      vec![make_test_log(time::OffsetDateTime::UNIX_EPOCH)],
      vec![],
      vec![first.dump_id.clone()],
    )
    .await
    .unwrap();
  let (buffer, mut producer) = create_trigger_buffer(&directory.path().join("buffer")).await;
  // The previous process staged the batch but didn't yet advance the buffer. A normal
  // flush could rebuild it; a group flush must keep the saved UUID and membership.
  producer
    .write(&make_test_log(time::OffsetDateTime::UNIX_EPOCH))
    .unwrap();
  let second_log = make_test_log(time::OffsetDateTime::now_utc());
  producer.write(&second_log).unwrap();

  let mut setup = SetupMultiConsumer::new_with_state(1, 1000, directory).await;
  setup.add_trigger_buffer("buffer", buffer).await;
  setup.sync_trigger_buffer_config(&["buffer"]).await;
  let mut seen_ids = Vec::new();
  for _ in 0 .. 2 {
    let batch = tokio::time::timeout(std::time::Duration::from_secs(5), setup.next_upload())
      .await
      .unwrap_or_else(|_| panic!("missing recovered group batch {}", seen_ids.len() + 1));
    let request = batch.payload.log_upload();
    assert_eq!(request.trigger_uuids, [] as [String; 0]);
    seen_ids.push(request.dump_ids.clone());
    if seen_ids.len() == 1 {
      assert_eq!(batch.uuid, original.upload_uuid);
    }
    batch
      .response_tx
      .send(UploadResponse {
        success: true,
        uuid: batch.uuid,
      })
      .unwrap();
  }
  assert_eq!(
    seen_ids,
    vec![
      vec![first.dump_id.clone()],
      vec![first.dump_id, second.dump_id]
    ]
  );
  setup.shutdown().await;
}
