// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#[cfg(test)]
#[path = "./consumer_test.rs"]
mod consumer_test;

use crate::buffer_accounting::MAX_SUMMARIES;
use crate::flush_registry::{
  PendingTriggerUploadsStore,
  PersistedTriggerUpload,
  PersistedTriggerUploadBufferProgress,
  PersistedTriggerUploadLifecycle,
  PersistedTriggerUploadSource,
  flush_buffer_id_from_trigger_upload_source,
};
use crate::logger::TestHooks;
use crate::service::{self, UploadRequest, UploadResult};
use crate::state_upload::StateUploadHandle;
use crate::trigger_upload_artifact::{
  PersistedTriggerUploadArtifactBatch,
  TriggerUploadArtifactStore,
  WorkflowAttachmentReference,
};
use crate::workflow_attachment_upload::WorkflowAttachmentUploadHandle;
use bd_api::upload::{GroupUploadGrant, LogBatch, TrackedLogUploadIntent};
use bd_api::{
  DeviceCommandUploadAdmission,
  DeviceCommandUploadMetadata,
  TriggerUpload,
  TriggerUploadCompletion,
  TriggerUploadSource,
  TriggerUploadStreaming,
};
use bd_buffer::{AbslCode, Buffer, BufferEvent, BufferEventWithResponse, Consumer, Error};
use bd_client_common::error::InvariantError;
use bd_client_common::maybe_await;
use bd_client_stats_store::{Counter, Scope};
use bd_error_reporter::reporter::handle_unexpected_error_with_details;
use bd_field_interning::{FieldSetTable, Resolution};
use bd_log_primitives::command_attachment::{AttachmentSource, extract_command_attachment};
use bd_log_primitives::{EncodableLog, encoded_field_set_version};
use bd_proto::protos::client::api::FieldSet;
use bd_runtime::runtime::{ConfigLoader, DurationWatch, IntWatch, Watch};
use bd_shutdown::{ComponentShutdown, ComponentShutdownTrigger};
use bd_stats_common::Counter as _;
use bd_time::OffsetDateTimeExt;
use bd_versioned_kv::RetentionHandle;
use bd_workflows::engine::ProcessLocalPendingFlushState;
use futures_util::future::try_join_all;
use protobuf::Message as _;
use std::collections::{HashMap, HashSet};
use std::fmt::{Display, Formatter};
use std::mem::take;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use time::OffsetDateTime;
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::time::{Instant, Sleep, sleep};
use tower::{Service, ServiceExt};
use tracing::Instrument as _;

const DEVICE_COMMAND_ADMISSION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

fn workflow_artifact_ids_for_logs(logs: &[Vec<u8>]) -> anyhow::Result<HashMap<uuid::Uuid, String>> {
  let mut ids = HashMap::new();
  for bytes in logs {
    if let Some((session_id, attachment)) = extract_command_attachment(bytes)?
      && attachment
        .source
        .enum_value()
        .map_err(|source| anyhow::anyhow!("unknown attachment source: {source}"))?
        == AttachmentSource::WORKFLOW
      && let Ok(id) = uuid::Uuid::parse_str(&attachment.artifact_id)
    {
      ids.insert(id, session_id);
    }
  }
  Ok(ids)
}

fn workflow_artifact_ids_for_enabled_uploader(
  handle: Option<&Arc<WorkflowAttachmentUploadHandle>>,
  logs: &[Vec<u8>],
) -> anyhow::Result<HashMap<uuid::Uuid, String>> {
  handle.map_or_else(
    || Ok(HashMap::new()),
    |_| workflow_artifact_ids_for_logs(logs),
  )
}

async fn stage_workflow_attachments(
  handle: Option<&Arc<WorkflowAttachmentUploadHandle>>,
  ids: HashMap<uuid::Uuid, String>,
  shutdown: &mut ComponentShutdown,
) -> anyhow::Result<bool> {
  let Some(handle) = handle else {
    return Ok(true);
  };
  tokio::select! {
    result = handle.stage(ids) => match result {
      Ok(failures) => {
        for failure in failures {
          log::warn!(
            "dropping workflow attachment {} after permanent staging failure: {}",
            failure.artifact_id,
            failure.error
          );
        }
        Ok(true)
      },
      Err(error) => {
        log::warn!("dropping workflow attachments after staging worker stopped: {error}");
        Ok(true)
      },
    },
    () = shutdown.cancelled() => Ok(false),
  }
}

// Feature flags used to control the upload parameters.
#[derive(Clone)]
struct Flags {
  // Resolves the field sets that interned logs refer to.
  field_sets: FieldSetTable,

  // The maximum number of logs allowed per batch size.
  max_batch_size_logs: IntWatch<bd_runtime::runtime::log_upload::BatchSizeFlag>,

  // The maximum number of bytes allowed per batch size.
  max_match_size_bytes: IntWatch<bd_runtime::runtime::log_upload::BatchSizeBytesFlag>,

  // The duration to wait before uploading an incomplete batch. The batch will be uploaded
  // at this point regardless of log activity.
  batch_deadline: DurationWatch<bd_runtime::runtime::log_upload::BatchDeadlineFlag>,

  // The duration to wait before uploading an incomplete batch for streaming logs.
  streaming_batch_deadline:
    DurationWatch<bd_runtime::runtime::log_upload::StreamingBatchDeadlineFlag>,

  // The lookback window for the flush buffer uploads.
  upload_lookback_window_feature_flag:
    Watch<time::Duration, bd_runtime::runtime::log_upload::FlushBufferLookbackWindow>,
}

pub struct RemoteFlushStreamingRequest {
  pub(crate) id: String,
  pub(crate) buffer_ids: Vec<String>,
  pub(crate) session_id: String,
  pub(crate) kind: FlushStreamingKind,
}

pub enum FlushStreamingKind {
  Remote(TriggerUploadStreaming),
  Group(GroupUploadGrant),
}

impl RemoteFlushStreamingRequest {
  fn new(
    id: String,
    buffer_ids: Vec<String>,
    session_id: String,
    streaming: TriggerUploadStreaming,
  ) -> Self {
    Self {
      id,
      buffer_ids,
      session_id,
      kind: FlushStreamingKind::Remote(streaming),
    }
  }

  fn group(grant: GroupUploadGrant, buffer_ids: Vec<String>, session_id: String) -> Self {
    Self {
      id: grant.dump_id.clone(),
      buffer_ids,
      session_id,
      kind: FlushStreamingKind::Group(grant),
    }
  }
}

#[derive(Debug)]
struct TriggerBatchUploadCanceled;

impl Display for TriggerBatchUploadCanceled {
  fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
    f.write_str("trigger batch upload canceled")
  }
}

impl std::error::Error for TriggerBatchUploadCanceled {}

//
// TriggerUploadIdentity
//

#[derive(Clone, Debug)]
struct TriggerUploadIdentity {
  // Durable local identifier used for persistence, artifact naming, and restart replay.
  durable_upload_id: String,

  // Optional outward-facing identifier copied onto LogUploadRequest for intent-negotiated trigger
  // uploads.
  request_trigger_uuid: Option<String>,
}

impl TriggerUploadIdentity {
  fn new(source: &TriggerUploadSource, request_trigger_uuid: Option<String>) -> Self {
    let durable_upload_id = source.logical_id().to_string();

    Self {
      durable_upload_id,
      request_trigger_uuid,
    }
  }

  fn durable_upload_id(&self) -> &str {
    &self.durable_upload_id
  }
}

// Responsible for managing the lifetime of upload tasks as buffers are added/removed via dynamic
// reconfiguration. When continuous buffers are added, a new task is spawned which is responsible
// for performing continuous uploads of said buffer. On removal or on shutdown, these tasks are
// gracefully shut down.
pub struct BufferUploadManager {
  log_upload_service: service::Upload,

  // Feature flags used
  feature_flags: Flags,

  // Used to notify the consumer to shut down processing.
  shutdown: ComponentShutdown,

  // The receiver for updates to the set of ring buffers.
  buffer_event_rx: Receiver<BufferEventWithResponse>,

  // Receiver for a request to upload the contents of a specific ring buffer.
  trigger_upload_rx: Receiver<TriggerUpload>,

  // Sender for remote flush streaming requests that should be activated in the processing
  // pipeline once a concrete set of trigger buffers has been scheduled.
  remote_flush_streaming_tx: Sender<RemoteFlushStreamingRequest>,

  // The map of active trigger buffers. The uploader receives a request to upload a buffer by name,
  // which is looked up in this map and initiated if the buffer is found.
  trigger_buffers: HashMap<String, Arc<Buffer>>,

  // Mapping from buffer id to the shutdown and join handle for the consumer task corresponding
  // to said buffer. This is used to track shutdowns for both continuous and trigger uploads.
  shutdowns: HashMap<String, ComponentShutdownTrigger>,

  // Keeps track of triggers with active uploads. This is used to de-dupe requests to upload a
  // buffer which is already being uploaded.
  active_trigger_uploads: HashSet<String>,
  group_readers: HashMap<String, String>,
  seen_groups: HashMap<String, GroupUploadGrant>,

  // Used to log internal logs to the ring buffer.
  logging: Arc<dyn bd_internal_logging::Logger>,

  // Shutdown trigger for the stream buffer upload task, allowing us to cancel the task once the
  // buffer is no longer needed.
  stream_buffer_shutdown_trigger: Option<ComponentShutdownTrigger>,

  old_logs_dropped: Counter,

  // State upload handle for uploading state snapshots before logs.
  state_upload_handle: Option<Arc<StateUploadHandle>>,
  workflow_upload_handle: Option<Arc<WorkflowAttachmentUploadHandle>>,

  // Durable registry of trigger uploads that have been scheduled but not yet completed.
  pending_trigger_uploads: PendingTriggerUploadsStore,
  // One config update can replace or remove several buffers. Persist their changes together.
  accounting_baselines_dirty: bool,

  // Process-local workflow mirror of pending flush IDs. `PendingTriggerUploadsStore` remains the
  // durable source of truth across restart.
  process_local_pending_flush_state: Arc<ProcessLocalPendingFlushState>,

  test_hooks: Option<Arc<dyn TestHooks>>,

  logger_state_directory: Arc<PathBuf>,
}

impl BufferUploadManager {
  pub(crate) fn new(
    data_upload_tx: tokio::sync::mpsc::Sender<bd_api::DataUpload>,
    runtime_loader: &Arc<ConfigLoader>,
    sdk_directory: &Path,
    shutdown: ComponentShutdown,
    buffer_event_rx: Receiver<BufferEventWithResponse>,
    trigger_upload_rx: Receiver<TriggerUpload>,
    remote_flush_streaming_tx: Sender<RemoteFlushStreamingRequest>,
    stats: &Scope,
    logging: Arc<dyn bd_internal_logging::Logger>,
    state_upload_handle: Option<Arc<StateUploadHandle>>,
    workflow_upload_handle: Option<Arc<WorkflowAttachmentUploadHandle>>,
    pending_trigger_uploads: PendingTriggerUploadsStore,
    process_local_pending_flush_state: Arc<ProcessLocalPendingFlushState>,
    test_hooks: Option<Arc<dyn TestHooks>>,
    field_sets: FieldSetTable,
  ) -> Self {
    let logger_state_directory = Arc::new(sdk_directory.join("state").join("logger"));

    Self {
      log_upload_service: service::new(data_upload_tx, shutdown.clone(), runtime_loader, stats),
      feature_flags: Flags {
        field_sets,
        max_batch_size_logs: runtime_loader.register_int_watch(),
        max_match_size_bytes: runtime_loader.register_int_watch(),
        batch_deadline: runtime_loader.register_duration_watch(),
        upload_lookback_window_feature_flag: runtime_loader.register_duration_watch(),
        streaming_batch_deadline: runtime_loader.register_duration_watch(),
      },
      shutdown,
      buffer_event_rx,
      trigger_upload_rx,
      remote_flush_streaming_tx,
      trigger_buffers: HashMap::new(),
      shutdowns: HashMap::new(),
      active_trigger_uploads: HashSet::new(),
      group_readers: HashMap::new(),
      seen_groups: HashMap::new(),
      logging,
      stream_buffer_shutdown_trigger: None,
      old_logs_dropped: stats.counter("old_logs_dropped"),
      state_upload_handle,
      workflow_upload_handle,
      pending_trigger_uploads,
      accounting_baselines_dirty: false,
      process_local_pending_flush_state,
      test_hooks,
      logger_state_directory,
    }
  }

  #[tracing::instrument(level = "debug", skip(self), name = "BufferUploadManager")]
  pub async fn run(mut self) -> anyhow::Result<()> {
    let recovered_pending_trigger_uploads =
      self.pending_trigger_uploads.pending_uploads().await.len();
    if recovered_pending_trigger_uploads != 0 {
      log::debug!(
        "found {recovered_pending_trigger_uploads} persisted trigger uploads pending recovery"
      );
    }

    // For each spawned task, track the cancellation token and join handle,
    // allowing us to cancel the task when a buffer has been removed.

    // Used to notify the upload manager about trigger uploads completing, allowing it to clear up
    // state allowing for new uploads to be scheduled for a buffer.
    let (trigger_upload_complete_tx, mut trigger_upload_complete_rx) = channel(1);

    loop {
      tokio::select! {
        Some(event) = self.buffer_event_rx.recv() => {
          self.handle_buffer_event(event, &trigger_upload_complete_tx).await?;
        },
        Some(trigger) = self.trigger_upload_rx.recv() =>
          self.handle_trigger_uploads(trigger, &trigger_upload_complete_tx).await?,
        Some(completed_trigger_buffer) = trigger_upload_complete_rx.recv() => {
          self.active_trigger_uploads.remove(&completed_trigger_buffer);
          self.group_readers.remove(&completed_trigger_buffer);
          log::debug!("released active trigger upload for buffer {completed_trigger_buffer}");
          if let Some(test_hooks) = &self.test_hooks {
            test_hooks.trigger_buffer_upload_completed(&completed_trigger_buffer);
          }
        },
        () = self.shutdown.cancelled() => {
          self.shutdown().await;
          return Ok(());
        },
        else => {
          self.shutdown().await;
          return Ok(());
        }
      }
    }
  }

  // Checks to see if the buffers we're trying to upload are already being uploaded, and if not
  // spawn a task to consume the entire buffer.
  async fn handle_trigger_uploads(
    &mut self,
    trigger_upload: TriggerUpload,
    trigger_upload_complete_tx: &Sender<String>,
  ) -> anyhow::Result<()> {
    log::debug!("received trigger upload request");

    let mut trigger_upload = trigger_upload;
    let mut completion_tx = trigger_upload.take_completion_tx();
    let device_command_admission_tx = trigger_upload.take_device_command_admission_tx();
    let TriggerUpload {
      buffer_ids,
      streaming,
      source,
      request_trigger_uuid,
      session_id,
      command_stream_id,
      device_command_upload,
      ..
    } = trigger_upload;

    // Intent-negotiated trigger uploads have a per-trigger UUID that the server can use for
    // completion deduplication. Trigger uploads without intent negotiation still need a durable
    // internal key for retries and replay, so they fall back to the logical trigger ID.
    let trigger_upload_identity = TriggerUploadIdentity::new(&source, request_trigger_uuid);
    let mut trigger_upload_source = PersistedTriggerUploadSource::from(&source);
    let group_grant = match &source {
      TriggerUploadSource::RecordGroup(grant) => Some(grant),
      _ => None,
    };
    let existing_group_upload = if let Some(grant) = group_grant {
      let now = group_now();
      self
        .seen_groups
        .retain(|_, grant| grant.expires_at_ms > now);
      self
        .pending_trigger_uploads
        .prune_expired_completed_groups(now)
        .await;
      let existing = self
        .pending_trigger_uploads
        .pending_upload(&grant.dump_id)
        .await;
      if self.seen_groups.contains_key(&grant.dump_id)
        || existing
          .as_ref()
          .is_some_and(|upload| upload.lifecycle == PersistedTriggerUploadLifecycle::Completed)
        || (grant.expires_at_ms <= now && existing.is_none())
        || (grant.expires_at_ms > now
          && !self.process_local_pending_flush_state.track_group(
            grant.dump_id.clone(),
            grant.expires_at_ms,
            now,
          ))
      {
        log::debug!("skipping expired, duplicate or over-capacity group grant");
        return Ok(());
      }
      self
        .seen_groups
        .insert(grant.dump_id.clone(), grant.clone());
      existing
    } else {
      None
    };
    let trigger_upload_streaming = streaming.as_ref().map(Into::into);
    let is_remote_streaming_activation = matches!(source, TriggerUploadSource::RemoteCommand(_));
    let mut eligible_buffer_ids = vec![];
    let mut attached_buffers = vec![];
    let mut scheduled_consumers = vec![];
    let mut buffer_summaries = Vec::new();
    let buffer_ids = if buffer_ids.is_empty() {
      self.trigger_buffers.keys().cloned().collect::<Vec<_>>()
    } else {
      buffer_ids
    };

    let include_summaries =
      device_command_admission_tx.is_some() && buffer_ids.len() <= MAX_SUMMARIES;

    // Device-command results advertise a single complete byte count, so they cannot omit a
    // requested buffer. Ordinary trigger uploads may still proceed with their eligible subset.
    if device_command_admission_tx.is_some()
      && let Some(buffer_id) = buffer_ids.iter().find(|buffer_id| {
        self.active_trigger_uploads.contains(*buffer_id)
          || !self.trigger_buffers.contains_key(*buffer_id)
      })
    {
      log::debug!("cannot start device command upload for unavailable buffer {buffer_id}");
      if let Some(completion_tx) = completion_tx.take() {
        let _ignored = completion_tx.send(TriggerUploadCompletion::Failed);
      }
      return Ok(());
    }

    // Trigger uploads are coordinated in two phases. First we decide which buffers can actually
    // participate in this upload and register a consumer for each of them. Only after that do we
    // persist a single upload record describing the concrete buffer set. Persisting the filtered
    // set rather than the original request means restart recovery can replay exactly the work that
    // was scheduled in this process.
    //
    // There is one additional invariant layered on top of the source-scoped upload model: before a
    // fresh non-active attempt for buffer B is admitted, we evict any older durable trigger-upload
    // state that still refers to B. The overall registry remains keyed by logical source ID
    // because aggregate completion, optional streaming activation, and restart replay are still
    // tracked per logical flush. The cleanup is buffer-scoped because the correctness problem we
    // are solving is narrower: once we are about to upload buffer B again, we should not preserve
    // stale durable history that could cause B to be replayed twice from two different uploads.

    for buffer_id in buffer_ids {
      // Admission is also deduped by buffer while a trigger upload is already active. If buffer B
      // is currently flushing, a later group can join an existing group reader. All other requests
      // skip B rather than stacking up a second pending upload. A partially overlapping request
      // can still proceed for any other buffers that are not already active.
      if self.active_trigger_uploads.contains(&buffer_id) {
        if let (Some(grant), Some(owner)) = (group_grant, self.group_readers.get(&buffer_id)) {
          match self
            .pending_trigger_uploads
            .attach_group(owner, &buffer_id, grant.clone())
            .await
          {
            Ok(true) => attached_buffers.push(buffer_id),
            Ok(false) => log::debug!("group reader for {buffer_id} is no longer in the registry"),
            Err(error) => log::warn!("failed to attach group to buffer {buffer_id}: {error:#}"),
          }
        } else {
          log::debug!("ignoring upload for {buffer_id}, already in progress");
        }
        continue;
      }

      // Initiate a new consumer if we are aware of a buffer by this name. There might not be a
      // buffer here if a buffer has just been added/removed, i.e. the thread local loggers
      // are not in sync with the state within the upload manager. This can also happen if the
      // match configuration targets a buffer that doesn't have a corresponding buffer config,
      // which is not validated.
      if let Some(buffer) = self.trigger_buffers.get(&buffer_id).cloned() {
        // At this point buffer_id is not currently active in memory, so it is safe to prune older
        // durable references to that same buffer before we admit a fresh attempt. This does not
        // collapse the entire upload model down to buffer IDs: older uploads can keep any other
        // buffers they still own, and aggregate source-scoped completion remains intact unless the
        // pruned buffer was their last member.
        Self::prune_stale_trigger_upload_buffers(
          self.pending_trigger_uploads.clone(),
          self.logger_state_directory.clone(),
          self.process_local_pending_flush_state.clone(),
          trigger_upload_identity.durable_upload_id(),
          &buffer_id,
        )
        .await;

        let mut trigger_consumer = self.new_trigger_consumer(
          &buffer_id,
          trigger_upload_identity.clone(),
          command_stream_id.clone(),
          &buffer,
        )?;

        let snapshot = buffer.overwrite_snapshot();
        let drained_at = OffsetDateTime::now_utc();
        if include_summaries {
          buffer_summaries.push((
            buffer.instance_id(),
            self
              .pending_trigger_uploads
              .accounting
              .summary(&buffer_id, &buffer, snapshot),
          ));
        }
        if let Some(grant) = group_grant {
          trigger_consumer.group_grant = Some(grant.clone());
          self
            .group_readers
            .insert(buffer_id.clone(), grant.dump_id.clone());
        }
        self.active_trigger_uploads.insert(buffer_id.clone());
        eligible_buffer_ids.push(buffer_id.clone());

        self
          .logging
          .log_internal(&format!("starting trigger upload for buffer {buffer_id:?}"));

        scheduled_consumers.push((buffer_id, trigger_consumer, snapshot, drained_at));
      } else {
        log::debug!("ignoring upload for {buffer_id}, unknown buffer");
      }
    }

    let device_command_upload = if let Some(metadata) = device_command_upload {
      Some(metadata)
    } else if let Some(command_id) = command_stream_id.as_deref() {
      let mut total_result_bytes = 0u64;
      for (_, trigger_consumer, ..) in &scheduled_consumers {
        total_result_bytes = total_result_bytes
          .checked_add(trigger_consumer.device_command_payload_bytes()?)
          .ok_or_else(|| anyhow::anyhow!("device command result bytes overflow"))?;
      }
      Some(DeviceCommandUploadMetadata {
        command_id: command_id.to_string(),
        total_result_bytes,
      })
    } else {
      None
    };
    if let Some(metadata) = &device_command_upload {
      trigger_upload_source = PersistedTriggerUploadSource::RemoteDeviceCommand(metadata.clone());
      for (_, trigger_consumer, ..) in &mut scheduled_consumers {
        trigger_consumer.set_device_command_upload(metadata.clone());
      }
    }

    let pending_upload = (!eligible_buffer_ids.is_empty()).then(|| PersistedTriggerUpload {
      id: trigger_upload_identity.durable_upload_id.clone(),
      source: trigger_upload_source,
      request_trigger_uuid: trigger_upload_identity.request_trigger_uuid.clone(),
      session_id: session_id.clone(),
      buffers: eligible_buffer_ids
        .iter()
        .map(|id| {
          existing_group_upload
            .as_ref()
            .and_then(|upload| upload.buffers.iter().find(|buffer| &buffer.buffer_id == id))
            .cloned()
            .unwrap_or_else(|| PersistedTriggerUploadBufferProgress::new(id.clone()))
        })
        .collect(),
      streaming: trigger_upload_streaming,
      lifecycle: PersistedTriggerUploadLifecycle::ReadyToUpload,
    });
    let tracked_flush_id = flush_buffer_id_from_trigger_upload_source(&source);
    // A prepared dump isn't replayable until the server has acknowledged its total.
    let pending_after_ack = if device_command_admission_tx.is_some() {
      pending_upload
    } else {
      if let Some(upload) = pending_upload {
        if let Err(error) = self.pending_trigger_uploads.upsert_durably(upload).await {
          log::warn!(
            "failed to persist trigger upload {} before starting workers: {error}",
            trigger_upload_identity.durable_upload_id,
          );
          for buffer_id in &eligible_buffer_ids {
            self.active_trigger_uploads.remove(buffer_id);
            self.group_readers.remove(buffer_id);
          }
          if let Some(completion_tx) = completion_tx.take() {
            let _ignored = completion_tx.send(TriggerUploadCompletion::Failed);
          }
          return Ok(());
        }
        self
          .process_local_pending_flush_state
          .mark_pending(tracked_flush_id.clone());
      }
      None
    };

    let start_device_command_upload_rx = if let Some(device_command_admission_tx) =
      device_command_admission_tx
    {
      let Some(metadata) = device_command_upload else {
        self
          .abandon_unstarted_trigger_upload(&trigger_upload_identity, &source, &eligible_buffer_ids)
          .await;
        if let Some(completion_tx) = completion_tx.take() {
          let _ignored = completion_tx.send(TriggerUploadCompletion::Failed);
        }
        return Ok(());
      };
      let (start_upload_tx, start_upload_rx) = tokio::sync::oneshot::channel();
      if device_command_admission_tx
        .send(DeviceCommandUploadAdmission {
          total_result_bytes: metadata.total_result_bytes,
          buffer_summaries,
          start_upload_tx,
        })
        .is_err()
      {
        log::debug!("device command upload admission receiver dropped");
        self
          .abandon_unstarted_trigger_upload(&trigger_upload_identity, &source, &eligible_buffer_ids)
          .await;
        if let Some(completion_tx) = completion_tx.take() {
          let _ignored = completion_tx.send(TriggerUploadCompletion::Failed);
        }
        return Ok(());
      }
      Some(start_upload_rx)
    } else {
      None
    };

    let group_streaming_request = group_grant.and_then(|grant| {
      attached_buffers.extend(eligible_buffer_ids.iter().cloned());
      if attached_buffers.is_empty() {
        self
          .process_local_pending_flush_state
          .forget_group(&grant.dump_id);
        return None;
      }
      Some(RemoteFlushStreamingRequest::group(
        grant.clone(),
        attached_buffers,
        session_id.clone(),
      ))
    });

    // Remote-command streaming should only become visible once the associated trigger upload has
    // actually completed. We therefore carry the activation request alongside the upload and only
    // deliver it from the aggregate completion task below.
    let remote_streaming_request = if is_remote_streaming_activation {
      streaming.map(|streaming| {
        RemoteFlushStreamingRequest::new(
          trigger_upload_identity.durable_upload_id.clone(),
          eligible_buffer_ids.clone(),
          session_id.clone(),
          streaming,
        )
      })
    } else {
      None
    };

    let scheduled_consumers = scheduled_consumers
      .into_iter()
      .map(|(buffer_id, trigger_consumer, snapshot, drained_at)| {
        let shutdown_trigger = ComponentShutdownTrigger::default();
        let shutdown = shutdown_trigger.make_shutdown();
        self.shutdowns.insert(buffer_id.clone(), shutdown_trigger);
        (buffer_id, trigger_consumer, shutdown, snapshot, drained_at)
      })
      .collect::<Vec<_>>();
    let scheduled_buffer_ids = scheduled_consumers
      .iter()
      .map(|(buffer_id, ..)| buffer_id.clone())
      .collect::<Vec<_>>();

    let pending_trigger_uploads = self.pending_trigger_uploads.clone();
    let process_local_pending_flush_state = self.process_local_pending_flush_state.clone();
    let remote_flush_streaming_tx = self.remote_flush_streaming_tx.clone();
    let test_hooks = self.test_hooks.clone();
    let mut shutdown = self.shutdown.clone();
    let logging = self.logging.clone();
    let trigger_upload_complete_tx = trigger_upload_complete_tx.clone();
    tokio::spawn(async move {
      // Avoid holding up the upload manager while the logging task applies buffer config.
      if let Some(request) = group_streaming_request {
        tokio::select! {
          () = shutdown.cancelled() => return,
          result = remote_flush_streaming_tx.send(request) => {
            if let Err(error) = result {
              log::debug!("could not activate group streaming: {error}");
            }
          },
        }
      }
      let mut completion_tx = completion_tx;
      if let Some(start_upload_rx) = start_device_command_upload_rx {
        tokio::select! {
          start_upload = start_upload_rx => {
            if start_upload.is_ok() {
              // The Accepted update reached the dispatcher, so workers may now upload results.
            } else {
              Self::abandon_detached_trigger_upload(
                &trigger_upload_identity,
                &source,
                &scheduled_buffer_ids,
                &pending_trigger_uploads,
                &process_local_pending_flush_state,
                &trigger_upload_complete_tx,
                completion_tx.take(),
              ).await;
              return;
            }
          },
          () = tokio::time::sleep(DEVICE_COMMAND_ADMISSION_TIMEOUT) => {
            log::debug!("device command upload admission timed out");
            Self::abandon_detached_trigger_upload(
              &trigger_upload_identity,
              &source,
              &scheduled_buffer_ids,
              &pending_trigger_uploads,
              &process_local_pending_flush_state,
              &trigger_upload_complete_tx,
              completion_tx.take(),
            ).await;
            return;
          },
          () = shutdown.cancelled() => {
            Self::abandon_detached_trigger_upload(
              &trigger_upload_identity,
              &source,
              &scheduled_buffer_ids,
              &pending_trigger_uploads,
              &process_local_pending_flush_state,
              &trigger_upload_complete_tx,
              completion_tx.take(),
            ).await;
            return;
          },
        }
      }

      if let Some(upload) = pending_after_ack {
        if let Err(error) = pending_trigger_uploads.upsert_durably(upload).await {
          log::warn!(
            "failed to persist admitted dump {}: {error}",
            trigger_upload_identity.durable_upload_id,
          );
          Self::abandon_detached_trigger_upload(
            &trigger_upload_identity,
            &source,
            &scheduled_buffer_ids,
            &pending_trigger_uploads,
            &process_local_pending_flush_state,
            &trigger_upload_complete_tx,
            completion_tx.take(),
          )
          .await;
          return;
        }
        process_local_pending_flush_state.mark_pending(tracked_flush_id.clone());
      }

      let mut buffer_upload_completions = vec![];
      for (buffer_id, trigger_consumer, shutdown, snapshot, drained_at) in scheduled_consumers {
        let accounting = pending_trigger_uploads.accounting.clone();
        let ring = trigger_consumer.buffer.clone();
        let upload_complete_tx = trigger_upload_complete_tx.clone();
        let buffer_id_clone = buffer_id.clone();
        let internal_logger = logging.clone();
        let (single_upload_complete_tx, single_upload_complete_rx) =
          tokio::sync::oneshot::channel();
        buffer_upload_completions.push(single_upload_complete_rx);
        tokio::task::spawn(
          async move {
            // Handle the error here so that we can fire the complete message even on failure.
            let upload_completed = match trigger_consumer.run().await {
              Ok((logs_count, output_truncated, consumed)) => {
                if consumed {
                  // This publishes the per-buffer baseline in memory. Aggregate completion or
                  // the next registry write persists it. If a sibling stalls or fails and the
                  // SDK restarts before another write, this drain can be lost even if the SDK
                  // checkpointed overwrites against it. Recovery ignores mismatched drain IDs.
                  // We accept that gap rather than add a registry write to each buffer completion.
                  accounting.drained(&buffer_id_clone, &ring, snapshot, drained_at);
                }
                internal_logger.log_internal(&format!(
                  "completed trigger upload for buffer {buffer_id_clone:?}, uploaded logs count: \
                   {logs_count:?}",
                ));
                TriggerUploadCompletion::Completed {
                  uploaded_log_count: logs_count,
                  output_truncated,
                }
              },
              Err(e) => {
                internal_logger.log_internal(&format!(
                  "failed trigger upload for buffer {buffer_id_clone:?}: {e:?}"
                ));
                if !e.is::<TriggerBatchUploadCanceled>() {
                  handle_unexpected_error_with_details(e, "", || None);
                }
                TriggerUploadCompletion::Failed
              },
            };

            single_upload_complete_tx
              .send(upload_completed)
              .map_err(|_| InvariantError::Invariant)?;

            // TODO(mattklein123): Should we pass this into the trigger consumer and actually
            // try to bail quickly if it's taking a long time and we are trying to shutdown?
            drop(shutdown);
            upload_complete_tx
              .send(buffer_id_clone)
              .await
              .map_err(|_| InvariantError::Invariant)
          }
          .instrument(tracing::debug_span!(
            "trigger_consumer",
            buffer_id = &*buffer_id
          )),
        );
      }

      // Since we have one completion handler for the entire set of trigger uploads, wait for all
      // individual uploads before signaling the command completion. The durable upload entry
      // remains source-scoped even though stale replacement happens buffer-by-buffer.
      let completed_uploads = match try_join_all(buffer_upload_completions).await {
        Ok(completed_uploads) => completed_uploads,
        Err(e) => {
          log::debug!("failed to wait for trigger uploads to complete: {e:?}");
          if let Some(completion_tx) = completion_tx.take() {
            let _ignored = completion_tx.send(TriggerUploadCompletion::Failed);
          }
          return;
        },
      };

      if completed_uploads
        .iter()
        .any(|completion| matches!(completion, TriggerUploadCompletion::Failed))
      {
        log::debug!(
          "preserving pending trigger upload state for {durable_trigger_upload_id} because at \
           least one buffer upload did not complete successfully",
          durable_trigger_upload_id = trigger_upload_identity.durable_upload_id,
        );
        if let Some(completion_tx) = completion_tx.take() {
          let _ignored = completion_tx.send(TriggerUploadCompletion::Failed);
        }
        return;
      }

      if let Some(remote_streaming_request) = remote_streaming_request
        && remote_flush_streaming_tx
          .send(remote_streaming_request)
          .await
          .is_err()
      {
        log::debug!(
          "preserving pending trigger upload state for {durable_trigger_upload_id} because remote \
           streaming activation could not be delivered",
          durable_trigger_upload_id = trigger_upload_identity.durable_upload_id,
        );
        if let Some(completion_tx) = completion_tx.take() {
          let _ignored = completion_tx.send(TriggerUploadCompletion::Failed);
        }
        return;
      }

      // Make completion visible to workflows only after the durable registry entry is gone. That
      // keeps the process-local pending set aligned with the persisted source of truth.
      if matches!(source, TriggerUploadSource::RecordGroup(_)) {
        pending_trigger_uploads
          .mark_group_flush_completed(&trigger_upload_identity.durable_upload_id)
          .await;
      } else {
        pending_trigger_uploads
          .remove(&trigger_upload_identity.durable_upload_id)
          .await;
      }
      process_local_pending_flush_state.mark_completed(&tracked_flush_id);
      if let Some(test_hooks) = &test_hooks {
        test_hooks.remote_streaming_trigger_upload_completed();
      }

      log::debug!("signaling all trigger uploads complete");
      if let Some(completion_tx) = completion_tx.take() {
        let (uploaded_log_count, output_truncated) = completed_uploads.into_iter().fold(
          (0u64, false),
          |(uploaded_log_count, output_truncated), completion| match completion {
            TriggerUploadCompletion::Completed {
              uploaded_log_count: next_uploaded_log_count,
              output_truncated: next_output_truncated,
            } => (
              uploaded_log_count.saturating_add(next_uploaded_log_count),
              output_truncated || next_output_truncated,
            ),
            TriggerUploadCompletion::Failed => (uploaded_log_count, output_truncated),
          },
        );
        let _ignored = completion_tx.send(TriggerUploadCompletion::Completed {
          uploaded_log_count,
          output_truncated,
        });
      }
    });

    Ok(())
  }

  async fn abandon_unstarted_trigger_upload(
    &mut self,
    trigger_upload_identity: &TriggerUploadIdentity,
    source: &TriggerUploadSource,
    buffer_ids: &[String],
  ) {
    for buffer_id in buffer_ids {
      self.active_trigger_uploads.remove(buffer_id);
    }
    if buffer_ids.is_empty() {
      return;
    }
    self
      .pending_trigger_uploads
      .remove(trigger_upload_identity.durable_upload_id())
      .await;
    self
      .process_local_pending_flush_state
      .mark_completed(&flush_buffer_id_from_trigger_upload_source(source));
  }

  async fn abandon_detached_trigger_upload(
    trigger_upload_identity: &TriggerUploadIdentity,
    source: &TriggerUploadSource,
    scheduled_buffer_ids: &[String],
    pending_trigger_uploads: &PendingTriggerUploadsStore,
    process_local_pending_flush_state: &ProcessLocalPendingFlushState,
    trigger_upload_complete_tx: &Sender<String>,
    completion_tx: Option<tokio::sync::oneshot::Sender<TriggerUploadCompletion>>,
  ) {
    pending_trigger_uploads
      .remove(trigger_upload_identity.durable_upload_id())
      .await;
    process_local_pending_flush_state
      .mark_completed(&flush_buffer_id_from_trigger_upload_source(source));
    for buffer_id in scheduled_buffer_ids {
      if trigger_upload_complete_tx
        .send(buffer_id.clone())
        .await
        .is_err()
      {
        break;
      }
    }
    if let Some(completion_tx) = completion_tx {
      let _ignored = completion_tx.send(TriggerUploadCompletion::Failed);
    }
  }

  // Handles a single buffer event, where a buffer is either added or removed.
  async fn handle_buffer_event(
    &mut self,
    event: BufferEventWithResponse,
    trigger_upload_complete_tx: &Sender<String>,
  ) -> anyhow::Result<()> {
    match &event.event {
      // When a new buffer is created, spawn a new task which is responsible for
      // consuming logs from this buffer continuously.
      BufferEvent::ContinuousBufferCreated(id, buffer) => {
        log::debug!("creating new continuous upload task for buffer {id:?}");
        let (uploader, shutdown_trigger) = self.new_continous_consumer(id, buffer)?;
        tokio::spawn(
          uploader
            .consume_continuous_logs()
            .instrument(tracing::info_span!(
              "consume_continuous_logs",
              buffer_id = id
            )),
        );
        self.shutdowns.insert(id.clone(), shutdown_trigger);
      },
      BufferEvent::TriggerBufferCreated(id, buffer) => {
        log::debug!("registering new trigger buffer {id}");
        self.accounting_baselines_dirty |= self
          .pending_trigger_uploads
          .accounting
          .register_ring(id, buffer);
        self.trigger_buffers.insert(id.clone(), buffer.clone());
      },
      // When a buffer is removed, cancel the consumption task for this buffer.
      BufferEvent::BufferRemoved(id) => {
        // The removed buffer will either be a trigger buffer or a continuous buffer, so try to
        // cancel/remove either.
        if let Some(shutdown_trigger) = self.shutdowns.remove(id) {
          log::debug!("terminating consume task for buffer {id}");
          shutdown_trigger.shutdown().await;
        }

        // TODO(snowp): Consider terminating the upload task for a buffer if it gets removed.
        self.trigger_buffers.remove(id);
        self.accounting_baselines_dirty |= self.pending_trigger_uploads.accounting.remove(id);
      },
      BufferEvent::StreamBufferAdded(buffer) => {
        log::debug!("initializing stream buffer consumer");

        debug_assert!(self.stream_buffer_shutdown_trigger.is_none());

        let shutdown_trigger = ComponentShutdownTrigger::default();
        let shutdown = shutdown_trigger.make_shutdown();
        self.stream_buffer_shutdown_trigger = Some(shutdown_trigger);

        let log_upload_service = self.log_upload_service.clone();
        let consumer = buffer.clone().register_consumer()?;

        let batch_builder = BatchBuilder::new(self.feature_flags.clone());
        tokio::task::spawn(async move {
          StreamedBufferUpload {
            consumer,
            log_upload_service,
            batch_builder,
            shutdown,
          }
          .start()
          .await
        });
      },
      BufferEvent::StreamBufferRemoved(_) => {
        log::debug!("shutting down stream buffer consumer");
        debug_assert!(self.stream_buffer_shutdown_trigger.is_some());

        if let Some(shutdown_trigger) = self.stream_buffer_shutdown_trigger.take() {
          shutdown_trigger.shutdown().await;
        }
      },
      BufferEvent::TriggerBufferConfigUpdated(configured_trigger_buffer_ids) => {
        let configured = configured_trigger_buffer_ids.iter().cloned().collect();
        self.accounting_baselines_dirty |=
          self.pending_trigger_uploads.accounting.retain(&configured);
        if std::mem::take(&mut self.accounting_baselines_dirty) {
          self
            .pending_trigger_uploads
            .persist_accounting_baselines()
            .await;
        }
        self
          .recover_pending_trigger_uploads(configured, trigger_upload_complete_tx)
          .await?;
      },
    }

    Ok(())
  }

  async fn prune_stale_trigger_upload_buffers(
    pending_trigger_uploads: PendingTriggerUploadsStore,
    logger_state_directory: Arc<PathBuf>,
    process_local_pending_flush_state: Arc<ProcessLocalPendingFlushState>,
    current_upload_id: &str,
    buffer_id: &str,
  ) {
    // This helper is deliberately static over owned clones rather than borrowing `self`. The
    // upload manager runs inside a spawned task, so keeping this path free of long-lived borrows
    // avoids making the manager future non-Send while still letting us share the same cleanup
    // invariant between live scheduling and restart recovery.
    let pruned_uploads = pending_trigger_uploads
      .prune_buffer_from_other_uploads(current_upload_id, buffer_id)
      .await;

    if pruned_uploads.is_empty() {
      return;
    }

    log::debug!(
      "pruning stale trigger upload state for buffer {buffer_id} before admitting upload \
       {current_upload_id}: {:?}",
      pruned_uploads
        .iter()
        .map(|pruned| (&pruned.upload_id, pruned.removed_upload))
        .collect::<Vec<_>>()
    );

    for pruned_upload in pruned_uploads {
      Self::clear_trigger_upload_artifact(
        logger_state_directory.as_ref(),
        &pruned_upload.upload_id,
        &pruned_upload.buffer_id,
      )
      .await;

      if pruned_upload.removed_upload {
        // Pruning the last remaining buffer out of an older upload means that logical flush no
        // longer has any durable work left anywhere in the logger. At that point the old
        // process-local pending ID must be completed as well so workflows and remote streaming do
        // not wait forever on an upload whose final buffer has been intentionally replaced.
        process_local_pending_flush_state
          .mark_completed(&pruned_upload.source.to_flush_buffer_id());
      }
    }
  }

  async fn recover_pending_trigger_uploads(
    &mut self,
    configured_trigger_buffer_ids: HashSet<String>,
    trigger_upload_complete_tx: &Sender<String>,
  ) -> anyhow::Result<()> {
    // Recovery treats the durable registry as authoritative. We first reconcile any persisted
    // upload against the current trigger-buffer config, then feed the surviving work back through
    // the normal scheduling path so live and recovered uploads share one execution path.
    //
    // Recovery iterates newest-first because admitting a newer upload for buffer B may prune older
    // durable references to B before those older uploads are considered. By reloading the current
    // upload record by ID on each iteration, recovery observes the post-prune truth instead of the
    // stale snapshot captured at startup. This is what keeps restart replay aligned with the live
    // invariant that a fresh non-active attempt for B replaces older durable state for B instead of
    // letting multiple upload histories for B coexist.
    let pending_upload_ids = self
      .pending_trigger_uploads
      .pending_uploads()
      .await
      .into_iter()
      .map(|upload| upload.id)
      .collect::<Vec<_>>();

    for pending_upload_id in pending_upload_ids.into_iter().rev() {
      let Some(pending_upload) = self
        .pending_trigger_uploads
        .pending_upload(&pending_upload_id)
        .await
      else {
        continue;
      };

      let missing_buffer_ids: Vec<_> = pending_upload
        .buffers
        .iter()
        .filter(|buffer| !configured_trigger_buffer_ids.contains(&buffer.buffer_id))
        .map(|buffer| buffer.buffer_id.clone())
        .collect();

      let pending_upload = if missing_buffer_ids.is_empty() {
        pending_upload
      } else {
        let retained_buffers: Vec<_> = pending_upload
          .buffers
          .iter()
          .filter(|buffer| configured_trigger_buffer_ids.contains(&buffer.buffer_id))
          .cloned()
          .collect();

        Self::clear_trigger_upload_artifacts(
          self.logger_state_directory.as_ref(),
          &pending_upload.id,
          &missing_buffer_ids,
        )
        .await;

        if retained_buffers.is_empty() {
          log::debug!(
            "abandoning persisted trigger upload {} because configured trigger buffers are \
             missing {:?}",
            pending_upload.id,
            missing_buffer_ids,
          );
          self
            .pending_trigger_uploads
            .remove(&pending_upload.id)
            .await;
          self
            .process_local_pending_flush_state
            .mark_completed(&pending_upload.source.to_flush_buffer_id());
          continue;
        }

        // Rewrite the durable record with only the buffers that still exist in config. This keeps
        // restart recovery from retrying buffers that can no longer be resolved in the current
        // process.
        log::debug!(
          "pruning persisted trigger upload {} due to missing configured trigger buffers {:?}; \
           retaining {:?}",
          pending_upload.id,
          missing_buffer_ids,
          retained_buffers
            .iter()
            .map(|buffer| buffer.buffer_id.clone())
            .collect::<Vec<_>>(),
        );

        let mut updated_upload = pending_upload;
        updated_upload.buffers = retained_buffers;
        self
          .pending_trigger_uploads
          .upsert(updated_upload.clone())
          .await;
        updated_upload
      };

      if pending_upload
        .buffers
        .iter()
        .any(|buffer| self.active_trigger_uploads.contains(&buffer.buffer_id))
      {
        continue;
      }

      if let PersistedTriggerUploadSource::RecordGroup(grant) = &pending_upload.source {
        let now = group_now();
        if grant.expires_at_ms <= now
          && pending_upload.buffers.iter().all(|buffer| {
            buffer
              .attached_groups
              .iter()
              .all(|group| group.expires_at_ms <= now)
          })
        {
          Self::clear_trigger_upload_artifacts(
            self.logger_state_directory.as_ref(),
            &pending_upload.id,
            &pending_upload.buffer_ids(),
          )
          .await;
          self
            .pending_trigger_uploads
            .remove(&pending_upload.id)
            .await;
          continue;
        }

        for buffer in &pending_upload.buffers {
          for attached in &buffer.attached_groups {
            if attached.expires_at_ms > now
              && self.process_local_pending_flush_state.track_group(
                attached.dump_id.clone(),
                attached.expires_at_ms,
                now,
              )
            {
              self
                .seen_groups
                .insert(attached.dump_id.clone(), attached.clone());
            }
          }
        }
      }

      if matches!(
        pending_upload.lifecycle,
        PersistedTriggerUploadLifecycle::Completed | PersistedTriggerUploadLifecycle::Failed
      ) {
        log::debug!(
          "skipping persisted trigger upload {} with lifecycle {:?}",
          pending_upload.id,
          pending_upload.lifecycle
        );
        continue;
      }

      log::debug!(
        "recovering persisted trigger upload {} for buffers {:?}",
        pending_upload.id,
        pending_upload.buffer_ids()
      );

      self
        .handle_trigger_uploads(
          match &pending_upload.source {
            PersistedTriggerUploadSource::RemoteCommand(_)
            | PersistedTriggerUploadSource::RecordGroup(_) => TriggerUpload::new(
              pending_upload.buffer_ids(),
              pending_upload.streaming(),
              pending_upload.source.to_trigger_upload_source(),
              pending_upload.session_id.clone(),
            ),
            PersistedTriggerUploadSource::RemoteDeviceCommand(metadata) => {
              // TODO(mattklein123): Device commands do not yet persist terminal updates. Do not
              // rely on restart recovery to complete their server-side lifecycle until the
              // follow-up durability work can replay those updates.
              TriggerUpload::new_recovered_device_command(
                pending_upload.buffer_ids(),
                metadata.clone(),
                pending_upload.session_id.clone(),
              )
            },
            PersistedTriggerUploadSource::WorkflowAction(_)
            | PersistedTriggerUploadSource::ExplicitSessionCapture(_) => {
              let request_trigger_uuid = pending_upload
                .request_trigger_uuid
                .clone()
                .unwrap_or_else(TrackedLogUploadIntent::upload_uuid);

              TriggerUpload::new_with_request_trigger_uuid(
                pending_upload.buffer_ids(),
                pending_upload.streaming(),
                pending_upload.source.to_trigger_upload_source(),
                request_trigger_uuid,
                pending_upload.session_id.clone(),
              )
            },
          },
          trigger_upload_complete_tx,
        )
        .await?;
    }

    Ok(())
  }

  async fn clear_trigger_upload_artifacts(
    logger_state_directory: &Path,
    trigger_upload_id: &str,
    buffer_ids: &[String],
  ) {
    for buffer_id in buffer_ids {
      Self::clear_trigger_upload_artifact(logger_state_directory, trigger_upload_id, buffer_id)
        .await;
    }
  }

  async fn clear_trigger_upload_artifact(
    logger_state_directory: &Path,
    trigger_upload_id: &str,
    buffer_id: &str,
  ) {
    let artifact_store =
      TriggerUploadArtifactStore::new(logger_state_directory, trigger_upload_id, buffer_id);

    if let Err(e) = artifact_store.remove_queued_batch().await {
      log::debug!(
        "failed to clear queued artifact for abandoned trigger upload {trigger_upload_id} buffer \
         {buffer_id}: {e}",
      );
    }

    if let Err(e) = artifact_store.clear_inflight_batch().await {
      log::debug!(
        "failed to clear inflight artifact for abandoned trigger upload {trigger_upload_id} \
         buffer {buffer_id}: {e}",
      );
    }
  }

  async fn shutdown(self) {
    // We're shutting down, so cancel all tasks.
    for (_, shutdown_trigger) in self.shutdowns {
      shutdown_trigger.shutdown().await;
    }

    log::debug!("all consumers terminated");
  }

  // Creates a new ContinousBufferUploader with an associated cancel token which can be used to
  // cancel the consumption task.
  fn new_continous_consumer(
    &self,
    buffer_name: &str,
    buffer: &Arc<Buffer>,
  ) -> anyhow::Result<(ContinuousBufferUploader, ComponentShutdownTrigger)> {
    let shutdown_trigger = ComponentShutdownTrigger::default();
    let consumer = buffer.create_continous_consumer()?;
    let retention_handle = consumer.retention_handle();

    Ok((
      ContinuousBufferUploader::new(
        consumer,
        retention_handle,
        self.log_upload_service.clone(),
        self.feature_flags.clone(),
        shutdown_trigger.make_shutdown(),
        buffer_name.to_string(),
        self.state_upload_handle.clone(),
        self.workflow_upload_handle.clone(),
      )
      .with_group_state(self.process_local_pending_flush_state.clone()),
      shutdown_trigger,
    ))
  }

  // Creates a new CompleteBufferUpload which will attempt to consume the specified buffer until the
  // end, shutting down once there are no more records to read.
  fn new_trigger_consumer(
    &self,
    buffer_name: &str,
    trigger_upload_identity: TriggerUploadIdentity,
    command_stream_id: Option<String>,
    buffer: &Arc<Buffer>,
  ) -> anyhow::Result<CompleteBufferUpload> {
    let artifact_store = TriggerUploadArtifactStore::new(
      self.logger_state_directory.as_ref(),
      trigger_upload_identity.durable_upload_id(),
      buffer_name,
    );

    Ok(CompleteBufferUpload::new(
      buffer.new_consumer()?,
      self.feature_flags.clone(),
      self.log_upload_service.clone(),
      buffer_name.to_string(),
      self.old_logs_dropped.clone(),
      self.state_upload_handle.clone(),
      self.workflow_upload_handle.clone(),
      self.shutdown.clone(),
      self.pending_trigger_uploads.clone(),
      trigger_upload_identity,
      command_stream_id,
      artifact_store,
      buffer.clone(),
    ))
  }
}

//
// BatchSizeLimiter
//

// Helper to keep track of a batch of logs being prepared, and evaluating the current size against
// the limits specified via runtime flags.
struct BatchBuilder {
  flags: Flags,
  total_bytes: usize,
  logs: Vec<Vec<u8>>,
  // The full field set of each version the batch's logs refer to, resolved as the logs are read so
  // that a later rotation of the version table cannot affect the batch.
  field_sets: Vec<FieldSet>,
  // How each version referred to by the batch resolved.
  field_set_versions: HashMap<u64, Resolution>,
  oldest_micros: Option<u64>,
  newest_micros: Option<u64>,
}

/// Resolves the field sets that `logs` refer to, one per version, counting the logs whose set is
/// not found.
fn resolve_field_sets(table: &FieldSetTable, logs: &[Vec<u8>]) -> Vec<FieldSet> {
  let mut resolutions: HashMap<u64, Resolution> = HashMap::new();
  let mut field_sets = Vec::new();
  for log in logs {
    let version = encoded_field_set_version(log);
    if version == 0 {
      continue;
    }
    let resolution = resolutions.entry(version).or_insert_with(|| {
      let resolution = table.resolution(version);
      if let Resolution::Found(set) = &resolution {
        field_sets.push((**set).clone());
      }
      resolution
    });
    table.record_unresolved(resolution, 1);
  }
  field_sets
}

impl BatchBuilder {
  fn new(flags: Flags) -> Self {
    Self {
      flags,
      total_bytes: 0,
      logs: Vec::new(),
      field_sets: Vec::new(),
      field_set_versions: HashMap::new(),
      oldest_micros: None,
      newest_micros: None,
    }
  }

  fn add_log(&mut self, data: Vec<u8>) {
    if let Some(ts) = EncodableLog::extract_timestamp(&data) {
      let ts_micros = ts.unix_timestamp_micros().cast_unsigned();
      self.oldest_micros = Some(self.oldest_micros.map_or(ts_micros, |o| o.min(ts_micros)));
      self.newest_micros = Some(self.newest_micros.map_or(ts_micros, |n| n.max(ts_micros)));
    }
    self.add_field_set(encoded_field_set_version(&data));
    self.total_bytes += data.len();
    self.logs.push(data);
  }

  fn add_field_set(&mut self, version: u64) {
    if version == 0 {
      return;
    }
    let resolution = self.field_set_versions.entry(version).or_insert_with(|| {
      let resolution = self.flags.field_sets.resolution(version);
      if let Resolution::Found(set) = &resolution {
        // Field sets count toward the batch size limit like the logs that refer to them.
        self.total_bytes += usize::try_from(set.compute_size()).unwrap_or(usize::MAX);
        self.field_sets.push((**set).clone());
      }
      resolution
    });
    // A log whose set is missing uploads without it; the server marks it as missing its persistent
    // fields.
    self.flags.field_sets.record_unresolved(resolution, 1);
  }

  fn limit_reached(&self) -> bool {
    if self.logs.is_empty() {
      return false;
    }

    let max_batch_size_logs = *self.flags.max_batch_size_logs.read() as usize;
    let max_batch_size_bytes = *self.flags.max_match_size_bytes.read() as usize;

    max_batch_size_bytes <= self.total_bytes || max_batch_size_logs <= self.logs.len()
  }

  /// Returns the timestamp range (oldest, newest) of logs added to the current batch,
  /// or `None` if no logs with extractable timestamps have been added.
  fn timestamp_range(&self) -> Option<(u64, u64)> {
    self.oldest_micros.zip(self.newest_micros)
  }

  /// Consumes the current batch and the field sets its logs refer to, resetting all accounting.
  fn take(&mut self) -> (Vec<Vec<u8>>, Vec<FieldSet>) {
    self.total_bytes = 0;
    self.oldest_micros = None;
    self.newest_micros = None;
    self.field_set_versions.clear();
    (take(&mut self.logs), take(&mut self.field_sets))
  }
}

//
// ContinuousBufferUploader
//

// The buffer uploader manages continuous uploads of a single ring buffer.
struct ContinuousBufferUploader {
  // A consumer for the ring buffer which should be uploaded.
  consumer: bd_buffer::CursorConsumer,

  log_upload_service: service::Upload,

  // Used to notify the consumer to shut down processing.
  shutdown: ComponentShutdown,

  // Used to track when we should force flush a partial batch.
  flush_batch_sleep: Option<Pin<Box<Sleep>>>,

  // Used to construct the log payload and enforce batch limits.
  batch_builder: BatchBuilder,

  feature_flags: Flags,

  buffer_id: String,

  // State upload handle for uploading state snapshots before logs.
  state_upload_handle: Option<Arc<StateUploadHandle>>,
  workflow_upload_handle: Option<Arc<WorkflowAttachmentUploadHandle>>,
  retention_handle: RetentionHandle,
  group_state: Option<Arc<ProcessLocalPendingFlushState>>,
  dump_ids: Vec<String>,
}

impl ContinuousBufferUploader {
  pub fn new(
    consumer: bd_buffer::CursorConsumer,
    retention_handle: RetentionHandle,
    log_upload_service: service::Upload,
    feature_flags: Flags,
    shutdown: ComponentShutdown,
    buffer_id: String,
    state_upload_handle: Option<Arc<StateUploadHandle>>,
    workflow_upload_handle: Option<Arc<WorkflowAttachmentUploadHandle>>,
  ) -> Self {
    Self {
      consumer,
      log_upload_service,
      shutdown,
      flush_batch_sleep: None,
      batch_builder: BatchBuilder::new(feature_flags.clone()),
      feature_flags,
      buffer_id,
      state_upload_handle,
      workflow_upload_handle,
      retention_handle,
      group_state: None,
      dump_ids: Vec::new(),
    }
  }

  fn with_group_state(mut self, state: Arc<ProcessLocalPendingFlushState>) -> Self {
    self.group_state = Some(state);
    self
  }
  // Attempts to upload all logs in the provided buffer. For every polling interval we
  // attempt to drain as many logs as possible, up to to the batch size. When a batch is
  // ready to upload, we'll repeatedly try to upload this batch until completion.
  async fn consume_continuous_logs(mut self) -> anyhow::Result<()> {
    log::debug!("starting continous log upload");

    loop {
      tokio::select! {
        () = self.shutdown.cancelled() => return Ok(()),
        entry = self.consumer.read() => {
            debug_assert!(entry.is_ok(), "consumer should not fail");
            if self.dump_ids.is_empty() && let Some(state) = &self.group_state {
              self.dump_ids = state.streaming_dump_ids(&self.buffer_id);
            }
            self.batch_builder.add_log(entry?.to_vec());
            if let Some(oldest) = self.consumer.oldest_timestamp_micros() {
              self.retention_handle.update_retention_micros(oldest);
            }
        },
        () = maybe_await(&mut self.flush_batch_sleep) => {
            log::debug!("flushing logs due to deadline hit");
            self.flush_current_batch().await?;
            continue;
          },
        // If either of the size flags change we want to re-evaluate the current batch.
        _ = self.feature_flags.max_batch_size_logs.changed() => {},
        _ = self.feature_flags.max_match_size_bytes.changed() => {},
      }

      if self.batch_builder.limit_reached() {
        self.flush_current_batch().await?;
      }

      // Arm the flush timer if we have pending logs and there isn't already one present. This
      // ensures that logs won't sit in the current batch for more than the specified
      // deadline.
      if !self.batch_builder.logs.is_empty() && self.flush_batch_sleep.is_none() {
        self.flush_batch_sleep = Some(Box::pin(sleep(
          self.feature_flags.batch_deadline.read().unsigned_abs(),
        )));
      }
    }
  }

  // Consumes the current_batch and performs a log flush.
  async fn flush_current_batch(&mut self) -> anyhow::Result<()> {
    // Disarm the deadline which forces a partial flush to fire.
    self.flush_batch_sleep = None;

    if !stage_workflow_attachments(
      self.workflow_upload_handle.as_ref(),
      workflow_artifact_ids_for_enabled_uploader(
        self.workflow_upload_handle.as_ref(),
        &self.batch_builder.logs,
      )?,
      &mut self.shutdown,
    )
    .await?
    {
      return Ok(());
    }
    let timestamp_range = self.batch_builder.timestamp_range();
    let (logs, field_sets) = self.batch_builder.take();
    let dump_ids = take(&mut self.dump_ids);
    let logs_len = logs.len();
    log::debug!("flushing {logs_len} logs");

    if let (Some(handle), Some((oldest, newest))) = (&self.state_upload_handle, timestamp_range) {
      handle.notify_upload_needed(oldest, newest);
    }

    // Attempt to perform an upload of these buffers, with retries ++. See logger/service.rs for
    // details about retry policies etc.
    let upload_future = async {
      let Ok(service) = self.log_upload_service.ready().await;
      let Ok(result) = service
        .call(
          UploadRequest::new(
            LogBatch {
              logs,
              buffer_id: self.buffer_id.clone(),
              field_sets,
            },
            false,
          )
          .with_dump_ids(dump_ids),
        )
        .await;
      result
    };

    // Bail on the upload if we are shutting down this task to avoid deadlocking the API task.
    let result = tokio::select! {
      result = upload_future => result,
      () = self.shutdown.cancelled() => return Ok(()),
    };

    log::debug!("completed continuous upload with result: {result:?}");

    // Regardless of the outcome of the upload, advance the read cursor to mark the records as
    // written.
    for _ in 0 .. logs_len {
      self.consumer.advance_read_cursor()?;
    }
    match self.consumer.oldest_timestamp_micros() {
      Some(oldest_micros) => self.retention_handle.update_retention_micros(oldest_micros),
      None => self
        .retention_handle
        .update_retention_micros(RetentionHandle::RETENTION_NONE),
    }

    Ok(())
  }
}

// Uploads live-tail batches independently of regular buffer uploads. Workflow attachment metadata
// is forwarded without staging payloads or tracking attachment retention here; the owning regular
// buffer upload remains responsible. Receiving a reference through tail does not imply that the
// attachment is available for download.
struct StreamedBufferUpload {
  // The ring buffer consumer to use to consume logs. We use the cursor consumer to get us async
  // reads, we could technically use the non-cursor version.
  // TODO(mattklein123): I don't think this provides enough value in the streaming case. We should
  // probably just use a memory bound channel for this?
  consumer: Box<dyn bd_buffer::RingBufferConsumer>,

  // Service used to send logs to upload to the uploader.
  log_upload_service: service::Upload,

  batch_builder: BatchBuilder,

  shutdown: ComponentShutdown,
}

impl StreamedBufferUpload {
  async fn start(mut self) -> anyhow::Result<()> {
    loop {
      log::debug!("awaiting stream log");

      let first_log = tokio::select! {
        log = self.consumer.read() => log,
        () = self.shutdown.cancelled() => return Ok(()),
      }?;

      log::debug!("received first log, starting stream upload");

      debug_assert_eq!(self.batch_builder.logs, [] as [Vec<u8>; 0]);
      self.batch_builder.add_log(first_log.to_vec());

      self.consumer.finish_read()?;
      let deadline = tokio::time::sleep_until(
        Instant::now()
          + self
            .batch_builder
            .flags
            .streaming_batch_deadline
            .read()
            .unsigned_abs(),
      );
      tokio::pin!(deadline);

      loop {
        if self.batch_builder.limit_reached() {
          log::debug!("batch size reached, uploading batch");
          break;
        }

        let result = tokio::select! {
          () = &mut deadline => {
            log::debug!("streaming batch deadline hit, uploading batch");
            break;
          },
          () = self.shutdown.cancelled() => return Ok(()),
          result = self.consumer.read() => {
            result
          },
        };

        match result {
          Ok(log) => {
            self.batch_builder.add_log(log.to_vec());
            self.consumer.finish_read()?;
          },
          Err(e) => {
            anyhow::bail!("failed to read from stream buffer: {e:?}")
          },
        }
      }

      // TODO(snowp): Handle streaming state updates.

      let (logs, field_sets) = self.batch_builder.take();
      let upload_future = async {
        let Ok(service) = self.log_upload_service.ready().await;
        let Ok(result) = service
          .call(UploadRequest::new(
            LogBatch {
              logs,
              buffer_id: "streamed".to_string(),
              field_sets,
            },
            true,
          ))
          .await;
        result
      };

      // Bail on the upload if we are shutting down this task to avoid deadlocking the API task.
      let result = tokio::select! {
        result = upload_future => result,
        () = self.shutdown.cancelled() => return Ok(()),
      };

      log::debug!("completed stream upload with result: {result:?}");
    }
  }
}

// CompleteBufferUpload is used to manage a one-off complete upload of a buffer, caused by a trigger
// being hit or the server requesting the buffer to be uploaded.
struct CompleteBufferUpload {
  // The ring buffer consumer to use to consume logs.
  consumer: Consumer,

  // Used to construct the current trigger-upload batch before it is durably staged.
  batch_builder: BatchBuilder,

  // Service used to send logs to upload to the uploader.
  log_upload_service: service::Upload,

  // The buffer that is being uploaded.
  buffer_id: String,

  lookback_window: Option<time::OffsetDateTime>,

  old_logs_dropped: Counter,

  // State upload handle for uploading state snapshots before logs.
  state_upload_handle: Option<Arc<StateUploadHandle>>,
  workflow_upload_handle: Option<Arc<WorkflowAttachmentUploadHandle>>,
  shutdown: ComponentShutdown,

  // The trigger upload persists in two layers while it is in flight: the registry tracks lifecycle
  // and per-buffer progress, while the artifact store holds concrete log batches that are safe to
  // replay after restart. The remaining fields track the live, not-yet-staged batch being built
  // from the buffer in this process.
  pending_trigger_uploads: PendingTriggerUploadsStore,
  trigger_upload_identity: TriggerUploadIdentity,
  command_stream_id: Option<String>,
  device_command_upload: Option<DeviceCommandUploadMetadata>,
  has_marked_uploading_from_buffer: bool,
  pending_batch_reads: usize,
  consumed: bool,
  artifact_store: TriggerUploadArtifactStore,
  group_grant: Option<GroupUploadGrant>,
  buffer: Arc<Buffer>,
  output_truncated: bool,
}

const STREAM_IDS_FIELD_TAG: u64 = (8 << 3) | 2;

fn encoded_varint_len(mut value: u64) -> u64 {
  let mut length = 1;
  while value >= 0x80 {
    value >>= 7;
    length += 1;
  }
  length
}

fn append_varint(encoded: &mut Vec<u8>, mut value: u64) -> anyhow::Result<()> {
  while value >= 0x80 {
    let byte = u8::try_from(value & 0x7f)?;
    encoded.push(byte | 0x80);
    value >>= 7;
  }
  encoded.push(u8::try_from(value)?);
  Ok(())
}

fn command_stream_id_field_size(command_stream_id: &str) -> anyhow::Result<u64> {
  let stream_id_len = u64::try_from(command_stream_id.len())?;
  encoded_varint_len(STREAM_IDS_FIELD_TAG)
    .checked_add(encoded_varint_len(stream_id_len))
    .and_then(|size| size.checked_add(stream_id_len))
    .ok_or_else(|| anyhow::anyhow!("device command stream ID field size overflow"))
}

fn append_command_stream_id(
  encoded_log: &mut Vec<u8>,
  command_stream_id: &str,
) -> anyhow::Result<()> {
  // Device command IDs are server-issued UUIDs that cannot already be present in a log's stream
  // IDs. Append exactly one protobuf field so the admission total and emitted bytes stay aligned.
  let stream_id_len = u64::try_from(command_stream_id.len())?;
  append_varint(encoded_log, STREAM_IDS_FIELD_TAG)?;
  append_varint(encoded_log, stream_id_len)?;
  encoded_log.extend_from_slice(command_stream_id.as_bytes());
  Ok(())
}

impl CompleteBufferUpload {
  fn new(
    consumer: Consumer,
    runtime_flags: Flags,
    log_upload_service: service::Upload,
    buffer_id: String,
    old_logs_dropped: Counter,
    state_upload_handle: Option<Arc<StateUploadHandle>>,
    workflow_upload_handle: Option<Arc<WorkflowAttachmentUploadHandle>>,
    shutdown: ComponentShutdown,
    pending_trigger_uploads: PendingTriggerUploadsStore,
    trigger_upload_identity: TriggerUploadIdentity,
    command_stream_id: Option<String>,
    artifact_store: TriggerUploadArtifactStore,
    buffer: Arc<Buffer>,
  ) -> Self {
    let lookback_window_limit = *runtime_flags.upload_lookback_window_feature_flag.read();

    let lookback_window = if command_stream_id.is_some() || lookback_window_limit.is_zero() {
      None
    } else {
      Some(OffsetDateTime::now_utc() - lookback_window_limit)
    };

    Self {
      consumer,
      batch_builder: BatchBuilder::new(runtime_flags),
      log_upload_service,
      buffer_id,
      lookback_window,
      old_logs_dropped,
      state_upload_handle,
      workflow_upload_handle,
      shutdown,
      pending_trigger_uploads,
      trigger_upload_identity,
      command_stream_id,
      device_command_upload: None,
      has_marked_uploading_from_buffer: false,
      pending_batch_reads: 0,
      consumed: false,
      artifact_store,
      group_grant: None,
      buffer,
      output_truncated: false,
    }
  }

  fn device_command_payload_bytes(&self) -> anyhow::Result<u64> {
    let Some(command_stream_id) = &self.command_stream_id else {
      return Ok(0);
    };
    let stats = self.consumer.remaining_payload_stats()?;
    let stream_id_bytes = stats
      .record_count
      .checked_mul(command_stream_id_field_size(command_stream_id)?)
      .ok_or_else(|| anyhow::anyhow!("device command stream ID bytes overflow"))?;
    stats
      .payload_bytes
      .checked_add(stream_id_bytes)
      .ok_or_else(|| anyhow::anyhow!("device command result bytes overflow"))
  }

  fn set_device_command_upload(&mut self, metadata: DeviceCommandUploadMetadata) {
    self.device_command_upload = Some(metadata);
  }

  async fn run(mut self) -> anyhow::Result<(u64, bool, bool)> {
    log::debug!("starting trigger consumption task");

    // TODO(snowp): Consider tokio::task::yield_now to avoid starving other tasks if the batch size
    // is large.

    // A recovered upload may already have durable batches waiting in the artifact store. We first
    // reconcile any queued artifact with the current buffer head, then flush persisted work before
    // reading new logs. That ordering avoids re-uploading batches that were already staged before
    // the previous process died.
    self.discard_duplicate_queued_batch().await?;
    self.flush_persisted_batches().await?;

    let mut total_logs = 0u64;
    loop {
      let entry = self.consumer.start_read(false);

      match entry {
        // Accumulate a full trigger batch in memory, then persist it once before the buffer is
        // advanced in bulk.
        Ok(mut log) => {
          if let Some(lookback_window) = self.lookback_window {
            // We are defensive here as we can't be sure the log is well formed.
            if let Some(ts) = EncodableLog::extract_timestamp(&log)
              && ts < lookback_window
            {
              log::debug!("skipping log, outside lookback window");
              self.old_logs_dropped.inc();
              self.output_truncated = true;
              self.consumer.finish_read()?;
              self.consumed = true;
              continue;
            }
          }

          if !self.has_marked_uploading_from_buffer {
            self
              .pending_trigger_uploads
              .mark_uploading(
                self.trigger_upload_identity.durable_upload_id(),
                &self.buffer_id,
              )
              .await;
            self.has_marked_uploading_from_buffer = true;
          }

          if let Some(command_stream_id) = &self.command_stream_id {
            append_command_stream_id(&mut log, command_stream_id)?;
          }

          self.batch_builder.add_log(log);
          self.pending_batch_reads += 1;
          total_logs = total_logs.saturating_add(1);

          if self.batch_builder.limit_reached() {
            self.persist_and_flush_current_batch().await?;
          }
        },
        // No more logs available, flush any durable artifact backlog.
        Err(Error::AbslStatus(AbslCode::Unavailable, _)) => {
          self.persist_and_flush_current_batch().await?;
          self.flush_persisted_batches().await?;

          log::debug!("trigger upload complete, sent {total_logs} logs");
          return Ok((total_logs, self.output_truncated, self.consumed));
        },
        // Unexpected error, bubble up.
        Err(e) => return Err(e.into()),
      }
    }
  }

  #[allow(clippy::needless_pass_by_ref_mut)]
  async fn discard_duplicate_queued_batch(&mut self) -> anyhow::Result<()> {
    // A staged group batch already has a fixed UUID and membership. Replay it first and let
    // successful recovery advance the buffer if the matching logs are still present.
    if self.group_grant.is_some() {
      return Ok(());
    }
    let Some(queued_batch) = self.artifact_store.queued_batch().await? else {
      return Ok(());
    };
    let Some(mut buffer_log) = self.buffer.peek_oldest_record()? else {
      return Ok(());
    };

    if let Some(command_stream_id) = &self.command_stream_id {
      append_command_stream_id(&mut buffer_log, command_stream_id)?;
    }

    // A queued batch has been durably staged but has not yet been promoted to inflight. If the
    // current buffer head still matches the first log in that artifact, we know this process has
    // not advanced past the staged batch, so it is safe to drop the queued artifact and rebuild it
    // from the live buffer instead of replaying a stale duplicate copy.
    if queued_batch
      .logs
      .first()
      .is_some_and(|log| *log == buffer_log)
    {
      log::debug!(
        "dropping recovered queued trigger batch that still exists in buffer {}",
        self.buffer_id
      );
      self.artifact_store.remove_queued_batch().await?;
    }

    Ok(())
  }

  async fn persist_and_flush_current_batch(&mut self) -> anyhow::Result<()> {
    if self.batch_builder.logs.is_empty() {
      return Ok(());
    }

    // The critical ordering here is: stage the concrete logs durably, then advance the live buffer
    // cursor, then promote the staged batch to the single inflight artifact. That guarantees a
    // crash cannot lose logs silently: after restart we will either find them still readable in the
    // buffer or recover them from the artifact store.
    let workflow_attachment_ids = workflow_artifact_ids_for_enabled_uploader(
      self.workflow_upload_handle.as_ref(),
      &self.batch_builder.logs,
    )?;
    if !stage_workflow_attachments(
      self.workflow_upload_handle.as_ref(),
      workflow_attachment_ids.clone(),
      &mut self.shutdown,
    )
    .await?
    {
      log::debug!("trigger upload canceled during workflow attachment staging");
      return Err(TriggerBatchUploadCanceled.into());
    }
    // The staged batch does not keep its field sets: they are used from memory below. A batch
    // recovered after a restart resolves them from the table instead.
    let mut dump_ids = Vec::new();
    if let Some(grant) = &self.group_grant {
      let now = group_now();
      if grant.expires_at_ms > now {
        dump_ids.push(grant.dump_id.clone());
      }
      if let Some(upload) = self
        .pending_trigger_uploads
        .pending_upload(self.trigger_upload_identity.durable_upload_id())
        .await
        && let Some(buffer) = upload
          .buffers
          .into_iter()
          .find(|buffer| buffer.buffer_id == self.buffer_id)
      {
        dump_ids.extend(
          buffer
            .attached_groups
            .into_iter()
            .filter(|group| group.expires_at_ms > now)
            .map(|group| group.dump_id),
        );
      }
      dump_ids.truncate(5);
      if dump_ids.is_empty() {
        return Err(TriggerBatchUploadCanceled.into());
      }
    }
    let (logs, field_sets) = self.batch_builder.take();
    self
      .artifact_store
      .stage_group_batch(
        logs,
        workflow_attachment_ids
          .into_iter()
          .map(|(artifact_id, session_id)| WorkflowAttachmentReference {
            artifact_id: artifact_id.to_string(),
            session_id,
          })
          .collect(),
        dump_ids,
      )
      .await?;
    self.consumer.finish_reads(self.pending_batch_reads)?;
    self.consumed = true;
    self.pending_batch_reads = 0;

    let batch = self
      .artifact_store
      .promote_queued_batch_to_inflight()
      .await?
      .ok_or_else(|| anyhow::anyhow!("staged trigger batch missing from artifact store"))?;

    log::debug!(
      "staged trigger batch of {} logs before advancing buffer {}",
      batch.logs.len(),
      self.buffer_id
    );

    self.flush_batch(batch, Some(field_sets), false).await
  }

  async fn flush_persisted_batches(&mut self) -> anyhow::Result<()> {
    // Recovery may leave both an inflight artifact and additional queued artifacts on disk. We
    // always flush the inflight batch first, then keep promoting queued batches until the durable
    // backlog is empty before returning to live buffer reads.
    if let Some(batch) = self.artifact_store.inflight_batch().await? {
      self.flush_batch(batch, None, true).await?;
    }

    while let Some(batch) = self
      .artifact_store
      .promote_queued_batch_to_inflight()
      .await?
    {
      self.flush_batch(batch, None, true).await?;
    }

    Ok(())
  }

  /// Uploads a staged batch. `field_sets` are the sets resolved when the batch was read; a batch
  /// recovered after a restart passes `None` and resolves them from the table now.
  async fn flush_batch(
    &mut self,
    batch: PersistedTriggerUploadArtifactBatch,
    field_sets: Option<Vec<FieldSet>>,
    discard_recovered_prefix: bool,
  ) -> anyhow::Result<()> {
    // A recovered batch can lose its field sets: see "Restarts" in the `bd_field_interning` docs.
    let field_sets = field_sets
      .unwrap_or_else(|| resolve_field_sets(&self.batch_builder.flags.field_sets, &batch.logs));
    let logs_len = u64::try_from(batch.logs.len()).unwrap_or(u64::MAX);
    if !stage_workflow_attachments(
      self.workflow_upload_handle.as_ref(),
      batch
        .workflow_attachments
        .iter()
        .map(|reference| {
          Ok((
            uuid::Uuid::parse_str(&reference.artifact_id)?,
            reference.session_id.clone(),
          ))
        })
        .collect::<Result<HashMap<_, _>, uuid::Error>>()?,
      &mut self.shutdown,
    )
    .await?
    {
      log::debug!("trigger upload canceled during workflow attachment staging");
      return Err(TriggerBatchUploadCanceled.into());
    }
    let uploaded_logs = batch.logs.clone();
    let timestamp_range = timestamp_range_for_logs(&batch.logs);
    log::debug!("flushing {logs_len} logs from trigger artifact");

    // Once a batch is uploaded from durable artifact storage, the registry should reflect that the
    // buffer is no longer being read directly from the live ring buffer. This distinction matters
    // for restart because subsequent recovery should resume from the artifact backlog first.
    self
      .pending_trigger_uploads
      .mark_uploading_from_artifact(
        self.trigger_upload_identity.durable_upload_id(),
        &self.buffer_id,
      )
      .await;

    // Upload state snapshot if needed before uploading logs
    if let (Some(handle), Some((oldest, newest))) = (&self.state_upload_handle, timestamp_range) {
      handle.notify_upload_needed(oldest, newest);
    }

    // Attempt to perform an upload of these buffers, with retries ++. See logger/service.rs for
    // details about retry policies etc.
    let Ok(service) = self.log_upload_service.ready().await;
    let Ok(result) = service
      .call(
        UploadRequest::new_with_uuid(
          batch.upload_uuid,
          LogBatch {
            logs: batch.logs,
            buffer_id: self.buffer_id.clone(),
            field_sets,
          },
          false,
        )
        .with_dump_ids(batch.dump_ids)
        .with_request_trigger_uuid(self.trigger_upload_identity.request_trigger_uuid.clone())
        .with_device_command_upload(self.device_command_upload.clone()),
      )
      .await;

    match result {
      UploadResult::Success => {
        self.artifact_store.clear_inflight_batch().await?;

        // Record progress before attempting any buffer-prefix cleanup. The uploaded batch is now
        // durable history regardless of whether the current buffer still matches its contents.
        self
          .pending_trigger_uploads
          .record_uploaded_chunk(
            self.trigger_upload_identity.durable_upload_id(),
            &self.buffer_id,
            logs_len,
          )
          .await;

        if discard_recovered_prefix {
          self.discard_uploaded_buffer_prefix(&uploaded_logs)?;
        }

        log::debug!("completed trigger batch upload with result: {result:?}");
        Ok(())
      },
      UploadResult::Failure => {
        anyhow::bail!("trigger batch upload failed")
      },
      UploadResult::Canceled => Err(TriggerBatchUploadCanceled.into()),
    }
  }

  fn discard_uploaded_buffer_prefix(&mut self, uploaded_logs: &[Vec<u8>]) -> anyhow::Result<()> {
    if uploaded_logs.is_empty() {
      return Ok(());
    }

    if self.group_grant.is_some() {
      // Peeking does not reserve a divergent record. Leave it at the head for the
      // normal batch reader, rather than skipping it on this recovery pass.
      for log in uploaded_logs {
        if self.buffer.peek_oldest_record()?.as_ref() != Some(log) {
          break;
        }
        self.consumer.start_read(false)?;
        self.consumer.finish_read()?;
      }
      return Ok(());
    }

    // This path only runs for recovered artifact uploads. The previous process may have staged and
    // even partially uploaded logs before dying, so the live buffer can contain a prefix that is
    // now redundant. We only retire the longest matching prefix and stop on the first divergence so
    // newly written logs behind the recovered artifact remain intact.
    let mut matched_logs = 0;
    for uploaded_log in uploaded_logs {
      match self.consumer.start_read(false) {
        Ok(buffer_log) if buffer_log == *uploaded_log => {
          matched_logs += 1;
        },
        Ok(_) => {
          log::debug!(
            "stopped discarding recovered trigger artifact prefix for {} after {matched_logs} \
             matched logs because the buffer diverged",
            self.buffer_id,
          );
          break;
        },
        Err(Error::AbslStatus(AbslCode::Unavailable, _)) => {
          break;
        },
        Err(e) => {
          return Err(e.into());
        },
      }
    }

    if matched_logs != 0 {
      self.consumer.finish_reads(matched_logs)?;
      self.consumed = true;
      log::debug!(
        "discarded {matched_logs} buffered logs already uploaded from recovered trigger artifact"
      );
    }

    Ok(())
  }
}

fn timestamp_range_for_logs(logs: &[Vec<u8>]) -> Option<(u64, u64)> {
  let mut oldest_micros = None;
  let mut newest_micros = None;

  for log in logs {
    if let Some(ts) = EncodableLog::extract_timestamp(log) {
      let ts_micros = ts.unix_timestamp_micros().cast_unsigned();
      oldest_micros = Some(oldest_micros.map_or(ts_micros, |oldest: u64| oldest.min(ts_micros)));
      newest_micros = Some(newest_micros.map_or(ts_micros, |newest: u64| newest.max(ts_micros)));
    }
  }

  oldest_micros.zip(newest_micros)
}

fn group_now() -> i64 {
  i64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000).unwrap_or(i64::MAX)
}
