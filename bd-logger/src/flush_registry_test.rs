// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::{
  PENDING_TRIGGER_UPLOADS_FILE_NAME,
  PendingTriggerUploadsSnapshot,
  PendingTriggerUploadsStore,
  PersistedTriggerUpload,
  PersistedTriggerUploadBufferLifecycle,
  PersistedTriggerUploadBufferProgress,
  PersistedTriggerUploadLifecycle,
  PersistedTriggerUploadRecord,
  PersistedTriggerUploadSource,
  PersistedTriggerUploadStreaming,
  PrunedTriggerUploadBuffer,
  TRIGGER_UPLOAD_ARTIFACTS_DIRECTORY,
};
use bd_api::DeviceCommandUploadMetadata;
use bd_client_common::file::write_compressed_protobuf_file;
use tempfile::TempDir;

fn make_store(temp_directory: &TempDir) -> PendingTriggerUploadsStore {
  PendingTriggerUploadsStore::new(temp_directory.path())
}

fn buffer_progress(buffer_id: &str) -> PersistedTriggerUploadBufferProgress {
  PersistedTriggerUploadBufferProgress::new(buffer_id.to_string())
}

#[tokio::test]
async fn upsert_replaces_existing_upload_with_same_id() {
  let temp_directory = TempDir::with_prefix("flush-registry").unwrap();
  let store = make_store(&temp_directory);
  store
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::RemoteCommand("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "session-a".to_string(),
      buffers: vec![buffer_progress("a")],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;
  store
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::RemoteCommand("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "session-b".to_string(),
      buffers: vec![buffer_progress("b")],
      streaming: Some(PersistedTriggerUploadStreaming {
        destination_buffer_ids: vec!["stream".to_string()],
        max_logs_count: Some(10),
      }),
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromBuffer,
    })
    .await;

  assert_eq!(
    make_store(&temp_directory).pending_uploads().await,
    vec![PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::RemoteCommand("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "session-b".to_string(),
      buffers: vec![buffer_progress("b")],
      streaming: Some(PersistedTriggerUploadStreaming {
        destination_buffer_ids: vec!["stream".to_string()],
        max_logs_count: Some(10),
      }),
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromBuffer,
    }]
  );
}

#[tokio::test]
async fn durable_upsert_fails_without_retaining_undurable_upload() {
  let temp_directory = TempDir::with_prefix("flush-registry").unwrap();
  tokio::fs::write(temp_directory.path().join("state"), b"not a directory")
    .await
    .unwrap();
  let store = make_store(&temp_directory);

  assert!(
    store
      .upsert_durably(PersistedTriggerUpload {
        id: "flush-1".to_string(),
        source: PersistedTriggerUploadSource::RemoteCommand("flush-1".to_string()),
        request_trigger_uuid: None,
        session_id: "session-1".to_string(),
        buffers: vec![buffer_progress("trigger")],
        streaming: None,
        lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
      })
      .await
      .is_err()
  );
  assert_eq!(
    store.pending_uploads().await,
    [] as [PersistedTriggerUpload; 0]
  );
}

#[tokio::test]
async fn remove_clears_matching_upload() {
  let temp_directory = TempDir::with_prefix("flush-registry").unwrap();
  let store = make_store(&temp_directory);
  store
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::WorkflowAction("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "workflow-session".to_string(),
      buffers: vec![buffer_progress("trigger")],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;

  store.remove("flush-1").await;

  assert_eq!(
    make_store(&temp_directory).pending_uploads().await,
    [] as [PersistedTriggerUpload; 0]
  );
}

#[tokio::test]
async fn mark_uploading_updates_lifecycle_without_replacing_other_fields() {
  let temp_directory = TempDir::with_prefix("flush-registry").unwrap();
  let store = make_store(&temp_directory);
  store
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::RemoteCommand("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "remote-session".to_string(),
      buffers: vec![buffer_progress("trigger")],
      streaming: Some(PersistedTriggerUploadStreaming {
        destination_buffer_ids: vec!["stream".to_string()],
        max_logs_count: Some(10),
      }),
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;

  store.mark_uploading("flush-1", "trigger").await;

  assert_eq!(
    make_store(&temp_directory).pending_uploads().await,
    vec![PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::RemoteCommand("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "remote-session".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress {
        buffer_id: "trigger".to_string(),
        lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromBuffer,
        uploaded_batches_count: 0,
        uploaded_logs_count: 0,
        attached_groups: Vec::new(),
      }],
      streaming: Some(PersistedTriggerUploadStreaming {
        destination_buffer_ids: vec!["stream".to_string()],
        max_logs_count: Some(10),
      }),
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromBuffer,
    }]
  );
}

#[tokio::test]
async fn record_uploaded_chunk_updates_per_buffer_progress() {
  let temp_directory = TempDir::with_prefix("flush-registry").unwrap();
  let store = make_store(&temp_directory);
  store
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::RemoteCommand("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "remote-session".to_string(),
      buffers: vec![buffer_progress("trigger")],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;

  store.record_uploaded_chunk("flush-1", "trigger", 3).await;

  assert_eq!(
    make_store(&temp_directory).pending_uploads().await,
    vec![PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::RemoteCommand("flush-1".to_string()),
      request_trigger_uuid: None,
      session_id: "remote-session".to_string(),
      buffers: vec![PersistedTriggerUploadBufferProgress {
        buffer_id: "trigger".to_string(),
        lifecycle: PersistedTriggerUploadBufferLifecycle::UploadingFromArtifact,
        uploaded_batches_count: 1,
        uploaded_logs_count: 3,
        attached_groups: Vec::new(),
      }],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
    }]
  );
}

#[tokio::test]
async fn request_trigger_uuid_round_trips_when_present() {
  let temp_directory = TempDir::with_prefix("flush-registry").unwrap();
  let store = make_store(&temp_directory);
  store
    .upsert(PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::WorkflowAction("workflow-action".to_string()),
      request_trigger_uuid: Some("shared-trigger".to_string()),
      session_id: "workflow-session".to_string(),
      buffers: vec![buffer_progress("trigger")],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;

  assert_eq!(
    make_store(&temp_directory).pending_uploads().await,
    vec![PersistedTriggerUpload {
      id: "flush-1".to_string(),
      source: PersistedTriggerUploadSource::WorkflowAction("workflow-action".to_string()),
      request_trigger_uuid: Some("shared-trigger".to_string()),
      session_id: "workflow-session".to_string(),
      buffers: vec![buffer_progress("trigger")],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    }]
  );
}

#[tokio::test]
async fn device_command_upload_metadata_round_trips() {
  let temp_directory = TempDir::with_prefix("flush-registry").unwrap();
  let store = make_store(&temp_directory);
  let metadata = DeviceCommandUploadMetadata {
    command_id: "command-1".to_string(),
    total_result_bytes: 42,
  };
  store
    .upsert(PersistedTriggerUpload {
      id: "command-1".to_string(),
      source: PersistedTriggerUploadSource::RemoteDeviceCommand(metadata.clone()),
      request_trigger_uuid: None,
      session_id: "command-session".to_string(),
      buffers: vec![buffer_progress("trigger")],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;

  assert_eq!(
    make_store(&temp_directory).pending_uploads().await,
    vec![PersistedTriggerUpload {
      id: "command-1".to_string(),
      source: PersistedTriggerUploadSource::RemoteDeviceCommand(metadata),
      request_trigger_uuid: None,
      session_id: "command-session".to_string(),
      buffers: vec![buffer_progress("trigger")],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    }]
  );
}

#[tokio::test]
async fn missing_device_command_total_drops_snapshot() {
  let temp_directory = TempDir::with_prefix("flush-registry").unwrap();
  let metadata = DeviceCommandUploadMetadata {
    command_id: "command-1".to_string(),
    total_result_bytes: 42,
  };
  let upload = PersistedTriggerUpload {
    id: metadata.command_id.clone(),
    source: PersistedTriggerUploadSource::RemoteDeviceCommand(metadata),
    request_trigger_uuid: None,
    session_id: "command-session".to_string(),
    buffers: vec![buffer_progress("trigger")],
    streaming: None,
    lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
  };
  let mut record: PersistedTriggerUploadRecord = (&upload).into();
  record.source.total_result_bytes = None;
  let snapshot_path = temp_directory
    .path()
    .join("state")
    .join("logger")
    .join(PENDING_TRIGGER_UPLOADS_FILE_NAME);
  write_compressed_protobuf_file(
    &snapshot_path,
    &PendingTriggerUploadsSnapshot {
      uploads: vec![record],
      ..Default::default()
    },
  )
  .await
  .unwrap();

  assert_eq!(
    make_store(&temp_directory).pending_uploads().await,
    [] as [PersistedTriggerUpload; 0]
  );
  assert!(!tokio::fs::try_exists(snapshot_path).await.unwrap());
}

#[tokio::test]
async fn corrupted_snapshot_is_dropped_and_treated_as_empty() {
  let temp_directory = TempDir::with_prefix("flush-registry").unwrap();
  let logger_state_directory = temp_directory.path().join("state").join("logger");
  let artifact_path = logger_state_directory
    .join(TRIGGER_UPLOAD_ARTIFACTS_DIRECTORY)
    .join("orphaned.1.pb");
  let snapshot_path = temp_directory
    .path()
    .join("state")
    .join("logger")
    .join("pending_trigger_uploads_snapshot.1.pb");

  tokio::fs::create_dir_all(snapshot_path.parent().unwrap())
    .await
    .unwrap();
  tokio::fs::create_dir_all(artifact_path.parent().unwrap())
    .await
    .unwrap();
  tokio::fs::write(&snapshot_path, b"not-a-valid-protobuf")
    .await
    .unwrap();
  tokio::fs::write(&artifact_path, b"orphaned-artifact")
    .await
    .unwrap();

  let store = make_store(&temp_directory);
  assert_eq!(
    store.pending_uploads().await,
    [] as [PersistedTriggerUpload; 0]
  );
  assert!(!tokio::fs::try_exists(&snapshot_path).await.unwrap());
  assert!(!tokio::fs::try_exists(&artifact_path).await.unwrap());
  assert!(
    !tokio::fs::try_exists(logger_state_directory.join(TRIGGER_UPLOAD_ARTIFACTS_DIRECTORY))
      .await
      .unwrap()
  );
}

#[tokio::test]
async fn prune_buffer_from_other_uploads_only_removes_matching_buffer() {
  let temp_directory = TempDir::with_prefix("flush-registry").unwrap();
  let store = make_store(&temp_directory);
  store
    .upsert(PersistedTriggerUpload {
      id: "current".to_string(),
      source: PersistedTriggerUploadSource::RemoteCommand("current".to_string()),
      request_trigger_uuid: None,
      session_id: "current-session".to_string(),
      buffers: vec![buffer_progress("shared")],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;
  store
    .upsert(PersistedTriggerUpload {
      id: "old".to_string(),
      source: PersistedTriggerUploadSource::WorkflowAction("old-action".to_string()),
      request_trigger_uuid: None,
      session_id: "old-session".to_string(),
      buffers: vec![buffer_progress("shared"), buffer_progress("other")],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
    })
    .await;

  assert_eq!(
    store
      .prune_buffer_from_other_uploads("current", "shared")
      .await,
    vec![PrunedTriggerUploadBuffer {
      upload_id: "old".to_string(),
      source: PersistedTriggerUploadSource::WorkflowAction("old-action".to_string()),
      buffer_id: "shared".to_string(),
      removed_upload: false,
    }]
  );

  assert_eq!(
    make_store(&temp_directory).pending_uploads().await,
    vec![
      PersistedTriggerUpload {
        id: "current".to_string(),
        source: PersistedTriggerUploadSource::RemoteCommand("current".to_string()),
        request_trigger_uuid: None,
        session_id: "current-session".to_string(),
        buffers: vec![buffer_progress("shared")],
        streaming: None,
        lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
      },
      PersistedTriggerUpload {
        id: "old".to_string(),
        source: PersistedTriggerUploadSource::WorkflowAction("old-action".to_string()),
        request_trigger_uuid: None,
        session_id: "old-session".to_string(),
        buffers: vec![buffer_progress("other")],
        streaming: None,
        lifecycle: PersistedTriggerUploadLifecycle::UploadingFromArtifact,
      }
    ]
  );
}

#[tokio::test]
async fn prune_buffer_from_other_uploads_removes_upload_when_last_buffer_disappears() {
  let temp_directory = TempDir::with_prefix("flush-registry").unwrap();
  let store = make_store(&temp_directory);
  store
    .upsert(PersistedTriggerUpload {
      id: "current".to_string(),
      source: PersistedTriggerUploadSource::RemoteCommand("current".to_string()),
      request_trigger_uuid: None,
      session_id: "current-session".to_string(),
      buffers: vec![buffer_progress("shared")],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    })
    .await;
  store
    .upsert(PersistedTriggerUpload {
      id: "old".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("capture".to_string()),
      request_trigger_uuid: None,
      session_id: "old-session".to_string(),
      buffers: vec![buffer_progress("shared")],
      streaming: Some(PersistedTriggerUploadStreaming {
        destination_buffer_ids: vec!["stream".to_string()],
        max_logs_count: Some(10),
      }),
      lifecycle: PersistedTriggerUploadLifecycle::UploadingFromBuffer,
    })
    .await;

  assert_eq!(
    store
      .prune_buffer_from_other_uploads("current", "shared")
      .await,
    vec![PrunedTriggerUploadBuffer {
      upload_id: "old".to_string(),
      source: PersistedTriggerUploadSource::ExplicitSessionCapture("capture".to_string()),
      buffer_id: "shared".to_string(),
      removed_upload: true,
    }]
  );

  assert_eq!(
    make_store(&temp_directory).pending_uploads().await,
    vec![PersistedTriggerUpload {
      id: "current".to_string(),
      source: PersistedTriggerUploadSource::RemoteCommand("current".to_string()),
      request_trigger_uuid: None,
      session_id: "current-session".to_string(),
      buffers: vec![buffer_progress("shared")],
      streaming: None,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    }]
  );
}
