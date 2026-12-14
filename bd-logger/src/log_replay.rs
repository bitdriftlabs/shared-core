// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use crate::buffer_selector::BufferSelector;
use crate::client_config::TailConfigurations;
use crate::consumer::{FlushStreamingKind, RemoteFlushStreamingRequest};
use crate::flush_registry::PendingTriggerUploadsStore;
use crate::logger::TestHooks;
use crate::logging_state::{BufferProducers, ConfigUpdate, InitializedLoggingContextStats};
use crate::write_log_to_buffer;
use bd_api::{DataUpload, TriggerUpload, TriggerUploadSource};
use bd_buffer::BuffersWithAck;
use bd_client_stats::FlushTrigger;
use bd_client_stats_store::{Counter, Histogram};
use bd_field_interning::FieldInterner;
use bd_log_filter::{FilterChain, ScrubRules};
use bd_log_metadata::LogFields;
use bd_log_primitives::command_attachment::{AttachmentSource, LogAttachment};
use bd_log_primitives::tiny_set::TinySet;
use bd_log_primitives::{
  AnnotatedLogFields,
  EncodableLog,
  FieldsRef,
  Log,
  LogMessage,
  LossyIntToU32,
  log_level,
};
use bd_log_util::warn_every;
use bd_proto::protos::logging::payload::LogType;
use bd_proto_util::serialization::ProtoMessageSerialize;
use bd_runtime::runtime::log_upload::MinLogCompressionSize;
use bd_runtime::runtime::{ConfigLoader, IntWatch};
use bd_stats_common::Counter as _;
use bd_time::OffsetDateTimeExt;
use bd_workflows::actions_flush_buffers::BuffersToFlush;
use bd_workflows::config::FlushBufferId;
use bd_workflows::engine::{
  ProcessLocalPendingFlushState,
  WorkflowCommandLog,
  WorkflowsEngine,
  WorkflowsEngineConfig,
};
use bd_workflows::workflow::{
  CommandCancellationReason,
  WorkflowCommandCompletionError,
  WorkflowCommandCompletionToken,
  WorkflowCommandEvent,
  WorkflowCommandOutcome,
  WorkflowCommandRequest,
  WorkflowDebugStateMap,
  WorkflowEvent,
};
use itertools::Itertools;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use time::OffsetDateTime;
use time::ext::NumericalDuration;
use tokio::sync::mpsc::{Receiver, Sender};

#[derive(Default)]
pub struct LogReplayResult {
  pub logs_to_inject: Vec<Log>,
  pub workflow_commands_to_start: Vec<WorkflowCommandRequest>,
  pub workflow_debug_state: Vec<(String, WorkflowDebugStateMap)>,
  pub engine_has_debug_workflows: bool,
  pub committed_workflow_attachment: bool,
}

//
// BufferWriteError
//

#[derive(Debug)]
pub struct BufferWriteError {
  pub(crate) committed: bool,
  error: anyhow::Error,
}

impl BufferWriteError {
  fn new(error: anyhow::Error, committed: bool) -> Self {
    Self { committed, error }
  }
}

impl Display for BufferWriteError {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
    self.error.fmt(formatter)
  }
}

impl std::error::Error for BufferWriteError {}

//
// LogReplay
//

// An abstraction for logger replay. It's a layer of indirection that's supposed to make testing
// easier.
#[async_trait::async_trait]
pub trait LogReplay {
  // Replays logs for further processing.
  // In production code, this method acts as an indirection layer that
  // takes in a log and a processing pipeline, using the pipeline to process the log.
  // In tests, this method can be used to capture replayed logs for confirmation that they look as
  // expected.
  async fn replay_log(
    &mut self,
    log: Log,
    command_event: Option<WorkflowCommandEvent>,
    intern: Option<InternContext<'_>>,
    pipeline: &mut ProcessingPipeline,
    state: &bd_state::Store,
    now: OffsetDateTime,
  ) -> anyhow::Result<LogReplayResult>;

  // Replays state changes for further processing.
  async fn replay_state_change(
    &mut self,
    state_change: bd_state::StateChange,
    pipeline: &mut ProcessingPipeline,
    state: &bd_state::Store,
    now: OffsetDateTime,
    session_id: &str,
    fields: &LogFields,
    matching_fields: &LogFields,
  ) -> LogReplayResult;
}

//
// InternContext
//

/// What the pipeline needs to intern the persistent fields of a log written by this process.
/// Logs from a previous process are never interned: their fields come from that process's state.
pub struct InternContext<'a> {
  pub interner: &'a mut FieldInterner,
  pub persistent: &'a AnnotatedLogFields,
}

//
// LoggerReplay
//

pub struct LoggerReplay;

#[async_trait::async_trait]
impl LogReplay for LoggerReplay {
  async fn replay_log(
    &mut self,
    log: Log,
    command_event: Option<WorkflowCommandEvent>,
    intern: Option<InternContext<'_>>,
    pipeline: &mut ProcessingPipeline,
    state_store: &bd_state::Store,
    now: OffsetDateTime,
  ) -> anyhow::Result<LogReplayResult> {
    pipeline
      .process_log(log, command_event.as_ref(), intern, state_store, now)
      .await
  }

  async fn replay_state_change(
    &mut self,
    state_change: bd_state::StateChange,
    pipeline: &mut ProcessingPipeline,
    state: &bd_state::Store,
    now: OffsetDateTime,
    session_id: &str,
    fields: &LogFields,
    matching_fields: &LogFields,
  ) -> LogReplayResult {
    pipeline
      .process_state_change(
        state_change,
        state,
        now,
        session_id,
        fields,
        matching_fields,
      )
      .await
  }
}

//
// ProcessingPipeline
//

// Maintains the machinery required to process incoming logs.
// Processing a log involves (not a full list):
//  * redacting it according to active scrub rules, then modifying it according to active filter
//    chain.
//  * processing it using workflows engine.
//  * potentially streaming it according to bd tail configuration.
//  * writing it to buffers according to active buffer selector(s).
pub struct ProcessingPipeline {
  buffer_producers: BufferProducers,
  routing_config: Arc<()>,
  buffer_selector: BufferSelector,
  pub(crate) workflows_engine: WorkflowsEngine<Counter, Histogram>,
  tail_configs: TailConfigurations,
  scrub_rules: Arc<ScrubRules>,
  filter_chain: FilterChain,
  min_log_compression_size: IntWatch<MinLogCompressionSize>,

  pub(crate) flush_buffers_tx: Sender<BuffersWithAck>,
  pub(crate) flush_stats_trigger: FlushTrigger,

  // The channel used to signal to the buffer consumer that it should flush the buffers.
  trigger_upload_tx: Sender<TriggerUpload>,
  // The channel used to receive a signal from the workflows engine that it should flush the
  // buffers.
  buffers_to_flush_rx: Receiver<BuffersToFlush>,
  remote_flush_streaming_rx: Receiver<RemoteFlushStreamingRequest>,
  is_tracing_active: Arc<AtomicBool>,
  test_hooks: Option<Arc<dyn TestHooks>>,

  stats: InitializedLoggingContextStats,
}

impl ProcessingPipeline {
  pub(crate) async fn new(
    data_upload_tx: Sender<DataUpload>,
    flush_buffers_tx: Sender<BuffersWithAck>,
    flush_stats_trigger: FlushTrigger,
    trigger_upload_tx: Sender<TriggerUpload>,
    remote_flush_streaming_rx: Receiver<RemoteFlushStreamingRequest>,

    config: ConfigUpdate,

    sdk_directory: &Path,
    runtime: &ConfigLoader,
    stats: InitializedLoggingContextStats,
    is_tracing_active: Arc<AtomicBool>,
    process_local_pending_flush_state: Arc<ProcessLocalPendingFlushState>,
    test_hooks: Option<Arc<dyn TestHooks>>,
  ) -> Self {
    // Startup rebuilds the workflow-side pending set by projecting the durable logger registry
    // down to flush IDs. The registry stays authoritative across restart; workflows only need the
    // in-memory membership check.
    process_local_pending_flush_state.replace_pending_flushes(
      PendingTriggerUploadsStore::new(sdk_directory)
        .pending_uploads()
        .await
        .into_iter()
        .map(|upload| upload.source.to_flush_buffer_id()),
    );

    let (workflows_engine, buffers_to_flush_rx) = {
      let (mut workflows_engine, flush_buffers_tx) =
        WorkflowsEngine::new_with_flush_completion_tracker(
          &stats.root_scope,
          Some(sdk_directory),
          Some(runtime),
          data_upload_tx,
          stats.stats.clone(),
          process_local_pending_flush_state.clone(),
        );

      workflows_engine
        .start(
          WorkflowsEngineConfig::new(
            config.workflows_configuration,
            config.buffer_producers.trigger_buffer_ids.clone(),
            config.buffer_producers.continuous_buffer_ids.clone(),
          ),
          config.from_cache,
        )
        .await;

      is_tracing_active.store(workflows_engine.is_tracing_active(), Ordering::Relaxed);

      (workflows_engine, flush_buffers_tx)
    };

    Self {
      buffer_producers: config.buffer_producers,
      routing_config: Arc::new(()),
      buffer_selector: config.buffer_selector,
      workflows_engine,
      tail_configs: config.tail_configs,
      scrub_rules: config.scrub_rules,
      filter_chain: config.filter_chain,
      min_log_compression_size: runtime.register_int_watch(),

      flush_buffers_tx,
      flush_stats_trigger,

      trigger_upload_tx,
      buffers_to_flush_rx,
      remote_flush_streaming_rx,
      is_tracing_active,
      test_hooks,

      stats,
    }
  }

  pub(crate) fn update(&mut self, config: ConfigUpdate) {
    self.routing_config = Arc::new(());
    self.buffer_selector = config.buffer_selector;
    self.buffer_producers = config.buffer_producers;
    self.tail_configs = config.tail_configs;
    self.scrub_rules = config.scrub_rules;
    self.filter_chain = config.filter_chain;

    let workflows_engine_config = WorkflowsEngineConfig::new(
      config.workflows_configuration,
      self.buffer_producers.trigger_buffer_ids.clone(),
      self.buffer_producers.continuous_buffer_ids.clone(),
    );

    self.workflows_engine.update(workflows_engine_config);
  }

  pub(crate) fn workflow_command_outcome_log(
    &self,
    token: &WorkflowCommandCompletionToken,
    outcome: WorkflowCommandOutcome,
    now: OffsetDateTime,
  ) -> Result<Log, WorkflowCommandCompletionError> {
    self
      .workflows_engine
      .workflow_command_outcome_log(token, outcome, now)
  }

  pub(crate) fn accept_workflow_command_completion(
    &mut self,
    token: &WorkflowCommandCompletionToken,
  ) -> Result<(), WorkflowCommandCompletionError> {
    self
      .workflows_engine
      .accept_workflow_command_completion(token)
  }

  pub(crate) fn fail_recovered_workflow_commands(
    &mut self,
    now: OffsetDateTime,
  ) -> Vec<WorkflowCommandLog> {
    self.workflows_engine.fail_recovered_workflow_commands(now)
  }

  pub(crate) fn take_cancelled_workflow_commands(
    &mut self,
    now: OffsetDateTime,
  ) -> Vec<WorkflowCommandLog> {
    self.workflows_engine.take_cancelled_workflow_commands(now)
  }

  pub(crate) fn cancel_workflow_command(
    &mut self,
    token: &WorkflowCommandCompletionToken,
    reason: CommandCancellationReason,
    now: OffsetDateTime,
  ) -> Result<WorkflowCommandLog, WorkflowCommandCompletionError> {
    self
      .workflows_engine
      .cancel_workflow_command(token, reason, now)
  }

  async fn process_log(
    &mut self,
    mut log: Log,
    command_event: Option<&WorkflowCommandEvent>,
    intern: Option<InternContext<'_>>,
    state: &bd_state::Store,
    now: OffsetDateTime,
  ) -> anyhow::Result<LogReplayResult> {
    self.stats.logs_received.inc();

    let state_reader = state.read().await;
    // TODO(Augustyniak): Add a histogram for the time it takes to process a log.
    // Scrub rules run before every filter so that a filter copying a field, such as the
    // server-synthesized `_path_template` filter, copies the redacted value.
    self.scrub_rules.process(&mut log);
    self.filter_chain.process(&mut log, &state_reader);
    let mut log = EncodableLog::new(log, (*self.min_log_compression_size.read()).into());
    let has_workflow_attachment = log
      .log
      .command_attachment
      .as_ref()
      .is_some_and(|attachment| attachment.source == AttachmentSource::WORKFLOW);

    let matching_buffers = self.buffer_selector.buffers(
      log.log.log_type,
      log.log.log_level,
      &log.log.message,
      FieldsRef::new(&log.log.fields, &log.log.matching_fields),
      &state_reader,
    );

    // Routing authority is out-of-band, not inferred from public span fields that user logs or
    // filters can imitate. Only Completion carries a pending traversal's token; all command event
    // variants keep historical attribution without replacing an established engine session.
    let event = match command_event {
      Some(WorkflowCommandEvent::Start) => WorkflowEvent::CommandStart(&log.log),
      Some(WorkflowCommandEvent::Cancelled) => WorkflowEvent::CommandCancelled(&log.log),
      Some(WorkflowCommandEvent::Log) => WorkflowEvent::CommandLog(&log.log),
      Some(WorkflowCommandEvent::Completion(token)) => WorkflowEvent::CommandCompletion {
        log: &log.log,
        token,
      },
      None => WorkflowEvent::Log(&log.log),
    };
    let mut result =
      self
        .workflows_engine
        .process_event(event, &matching_buffers, &state_reader, now);
    self
      .is_tracing_active
      .store(result.is_tracing_active, Ordering::Relaxed);
    let mut log_replay_result = LogReplayResult {
      logs_to_inject: std::mem::take(&mut result.logs_to_inject)
        .into_values()
        .collect(),
      workflow_commands_to_start: std::mem::take(&mut result.workflow_commands_to_start),
      workflow_debug_state: std::mem::take(&mut result.workflow_debug_state),
      engine_has_debug_workflows: result.has_debug_workflows,
      committed_workflow_attachment: false,
    };

    log::debug!(
      "processed {:?} log, destination buffer(s): {:?}, capture session {:?}",
      log.log.message.as_str().unwrap_or("[DATA]"),
      result.log_destination_buffer_ids,
      log.log.capture_session
    );

    Self::handle_common_pre_buffer_write(&result.triggered_flush_buffers_action_ids);

    // Interning compares the final log, after scrub rules and filters, with the current field set.
    // It is decided once, so every buffer and the stream store the same encoding, and only for a
    // log that may be written, so every version has a log that refers to it.
    let streams = self.tail_configs.matching_streams(&log.log, &state_reader);
    if let Some(intern) = intern
      && (!result.log_destination_buffer_ids.is_empty()
        || !streams.is_empty()
        || !result.group_trigger_buffers.is_empty())
    {
      let interned = intern
        .interner
        .intern(&log.log, intern.persistent, &self.scrub_rules)
        .await;
      log.set_interned(interned);
    }

    let mut written_to_buffers = TinySet::default();
    let committed = match Self::write_to_buffers(
      &mut self.buffer_producers,
      &result.log_destination_buffer_ids,
      &mut log,
      &result
        .triggered_flush_buffers_action_ids
        .iter()
        .filter_map(|id| match id.as_ref() {
          bd_workflows::config::FlushBufferId::WorkflowActionId(workflow) => Some(workflow),
          bd_workflows::config::FlushBufferId::ExplicitSessionCapture(_)
          | bd_workflows::config::FlushBufferId::RecordGroup(_)
          | bd_workflows::config::FlushBufferId::RemoteCommand(_) => None,
        })
        .map(std::convert::AsRef::as_ref)
        .collect_vec(),
      &mut written_to_buffers,
    ) {
      Ok(committed) => committed,
      Err(error) => {
        warn_every!(
          15.seconds(),
          "failed to write log to buffer; dropping it: {error}"
        );
        error.committed
      },
    };
    let group_committed = if written_to_buffers.is_disjoint(&result.group_trigger_buffers)
      && let Some(buffer) = result.group_trigger_buffers.first()
      && let Ok(producer) = BufferProducers::producer(&mut self.buffer_producers.buffers, buffer)
    {
      write_log_to_buffer(producer, &mut log, &[], &[]).unwrap_or_else(|error| {
        log::debug!("could not write Record Group trigger log: {error}");
        false
      })
    } else {
      false
    };
    let synthetic_committed = Self::process_flush_buffers_actions(
      &result.triggered_flush_buffers_action_ids,
      &mut self.buffer_producers,
      &result.triggered_flushes_buffer_ids,
      &written_to_buffers,
      &log.log.message,
      (&log.log.fields, log.log.command_attachment.as_deref()),
      &log.log.session_id,
      log.log.occurred_at,
    );
    log_replay_result.committed_workflow_attachment =
      (committed || synthetic_committed || group_committed) && has_workflow_attachment;
    // Live tail does not retain workflow attachment payloads; they need a regular or synthetic
    // buffer reference. Without one, the terminal log is omitted even if its start was streamed,
    // and the caller releases the payload. Other logs stream regardless of regular buffer writes.
    if !has_workflow_attachment || log_replay_result.committed_workflow_attachment {
      // TODO: Coordinate workflow attachment staging/upload and retention with live tail. A
      // committed reference is not upload readiness: continuous uploads can lag, and an unflushed
      // trigger buffer may never upload the payload. Direct command attachments are already
      // uploaded before their terminal logs are emitted.
      match self.tail_configs.stream_log(&mut log, &streams) {
        Ok(true) => self.stats.streamed_logs.inc(),
        Ok(false) => {},
        Err(error) => log::debug!("failed to stream log: {error:?}"),
      }
    }

    // Command execution is best-effort across restarts: persistence may be deferred or fail, so
    // an interrupted command may be lost or executed again after a restart.
    self.workflows_engine.maybe_persist(false).await;
    if let Some(test_hooks) = &self.test_hooks {
      test_hooks.workflow_event_processed();
    }

    Ok(log_replay_result)
  }

  fn handle_common_pre_buffer_write(
    triggered_flush_buffers_action_ids: &BTreeSet<Cow<'_, FlushBufferId>>,
  ) {
    if !triggered_flush_buffers_action_ids.is_empty() {
      log::debug!("triggered flush buffer action IDs: {triggered_flush_buffers_action_ids:?}");
    }
  }

  pub(crate) async fn process_state_change(
    &mut self,
    state_change: bd_state::StateChange,
    state: &bd_state::Store,
    now: OffsetDateTime,
    session_id: &str,
    fields: &LogFields,
    matching_fields: &LogFields,
  ) -> LogReplayResult {
    let state_reader = state.read().await;

    // The global fields reach workflows and, when the state change triggers a flush, a synthetic
    // log, so they are scrubbed as the same fields are on every log.
    let scrubbed_fields;
    let (fields, matching_fields) = if self.scrub_rules.is_empty() {
      (fields, matching_fields)
    } else {
      scrubbed_fields = (
        self.scrub_rules.scrub_fields(fields),
        self.scrub_rules.scrub_fields(matching_fields),
      );
      (&scrubbed_fields.0, &scrubbed_fields.1)
    };

    let empty_set = TinySet::default();
    let mut result = self.workflows_engine.process_event(
      bd_workflows::workflow::WorkflowEvent::StateChange(
        &state_change,
        FieldsRef::new(fields, matching_fields),
        session_id,
      ),
      &empty_set,
      &state_reader,
      now,
    );
    self
      .is_tracing_active
      .store(result.is_tracing_active, Ordering::Relaxed);

    let log_replay_result = LogReplayResult {
      logs_to_inject: std::mem::take(&mut result.logs_to_inject)
        .into_values()
        .collect(),
      workflow_commands_to_start: std::mem::take(&mut result.workflow_commands_to_start),
      workflow_debug_state: result.workflow_debug_state,
      engine_has_debug_workflows: result.has_debug_workflows,
      committed_workflow_attachment: false,
    };

    log::debug!("processed {state_change:?} state change");

    Self::handle_common_pre_buffer_write(&result.triggered_flush_buffers_action_ids);

    // In order to work with session capture we need there to be a log that can be emitted with the
    // action ID for the flush action. Since state changes typically don't have associated logs, we
    // need to rely on the mechanism to synthesize a log here. Now we pass the collected fields
    // (global metadata) so they can be included in the synthetic log.
    Self::process_flush_buffers_actions(
      &result.triggered_flush_buffers_action_ids,
      &mut self.buffer_producers,
      &result.triggered_flushes_buffer_ids,
      &result.log_destination_buffer_ids,
      &"State Change".into(),
      (fields, None),
      session_id,
      state_change.timestamp,
    );

    // State changes are never blocking, so we pass false for force_state_persistence.
    self.workflows_engine.maybe_persist(false).await;

    log_replay_result
  }

  fn write_to_buffers<'a>(
    buffers: &mut BufferProducers,
    matching_buffers: &TinySet<Cow<'a, str>>,
    log: &mut EncodableLog,
    action_ids: &[&str],
    written_to_buffers: &mut TinySet<Cow<'a, str>>,
  ) -> Result<bool, BufferWriteError> {
    if matching_buffers.is_empty() {
      return Ok(false);
    }

    let mut committed = false;
    for buffer in matching_buffers.iter() {
      // TODO(snowp): For both logger and buffer lookup we end up doing a map lookup, which
      // seems less than ideal in the logging path. Look into ways to optimize this,
      // possibly via vector indices instead of string keys.
      let producer = BufferProducers::producer(&mut buffers.buffers, buffer)
        .map_err(|error| BufferWriteError::new(error, committed))?;
      let write_committed = write_log_to_buffer(producer, log, action_ids, &[])
        .map_err(|error| BufferWriteError::new(error, committed))?;
      committed |= write_committed;
      if write_committed {
        written_to_buffers.insert(buffer.clone());
      }
    }

    Ok(committed)
  }

  /// Processes flush buffer actions that were triggered by the log being processed.
  /// If the log that triggered the flush was not written to any of the buffers that are
  /// about to be flushed, a synthetic log resembling the original log is created and added
  /// to one of the buffers scheduled for flushing.
  fn process_flush_buffers_actions(
    triggered_flush_buffers_action_ids: &BTreeSet<Cow<'_, FlushBufferId>>,
    buffers: &mut BufferProducers,
    triggered_flushes_buffer_ids: &TinySet<Cow<'_, str>>,
    written_to_buffers: &TinySet<Cow<'_, str>>,
    log_message: &LogMessage,
    (log_fields, command_attachment): (&LogFields, Option<&LogAttachment>),
    session_id: &str,
    occurred_at: OffsetDateTime,
  ) -> bool {
    if triggered_flush_buffers_action_ids.is_empty() {
      return false;
    }

    // Indicates whether the log was written to any of the continuous buffers. Continuous buffers
    // are periodically uploaded, so if the log was written to a continuous buffer, we assume
    // that it will eventually be uploaded to the remote.
    let written_to_continuous_buffer =
      !written_to_buffers.is_disjoint(&buffers.continuous_buffer_ids);

    // Indicates whether the log was written to any of the trigger buffers. Trigger buffers are
    // uploaded only if there is a workflow action that instructs the system to flush them.
    // Therefore, we assume that the log ends up being uploaded only if it is directed to one of the
    // trigger buffers that is about to be flushed.
    let written_to_flushed_trigger_buffer =
      !written_to_buffers.is_disjoint(&buffers.trigger_buffer_ids);

    let is_log_about_to_be_uploaded =
      written_to_continuous_buffer || written_to_flushed_trigger_buffer;

    // The log that triggered a flush of the buffer(s) has not been written to any of the buffers,
    // so it's not going to be flushed. To work around that, create a synthetic log that
    // resembles the original log and add it to one of the buffers scheduled to be uploaded.
    if !is_log_about_to_be_uploaded
      // Select a 'random' buffer from the 'list' of buffers scheduled for flushing.
      && let Some(arbitrary_buffer_id_to_flush) = triggered_flushes_buffer_ids
        .iter()
        .next()
        .map(std::string::ToString::to_string)
    {
      log::debug!(
        "adding synthetic log \"{log_message:?}\" to \"{arbitrary_buffer_id_to_flush}\" buffer; \
         flush buffer action IDs {triggered_flush_buffers_action_ids:?}"
      );

      if let Ok(buffer_producer) =
        BufferProducers::producer(&mut buffers.buffers, arbitrary_buffer_id_to_flush.as_str())
      {
        let result = (|| {
          let action_ids: Vec<&str> = triggered_flush_buffers_action_ids
            .iter()
            .filter_map(|id| match id.as_ref() {
              bd_workflows::config::FlushBufferId::WorkflowActionId(workflow) => Some(workflow),
              bd_workflows::config::FlushBufferId::ExplicitSessionCapture(_)
              | bd_workflows::config::FlushBufferId::RecordGroup(_)
              | bd_workflows::config::FlushBufferId::RemoteCommand(_) => None,
            })
            .map(std::convert::AsRef::as_ref)
            .collect();

          // Use RawLogRef directly for zero-allocation serialization
          let raw_log = bd_log_primitives::RawLogRef {
            command_attachment,
            occurred_at: occurred_at.unix_timestamp_micros(),
            log_level: log_level::DEBUG,
            message: log_message,
            fields: bd_log_primitives::LogFieldsRef::inline(log_fields),
            session_id,
            action_ids: &action_ids,
            log_type: LogType::INTERNAL_SDK,
            stream_ids: &[],
            // The synthetic log is never interned.
            field_set_version: 0,
          };
          let size = raw_log.compute_message_size();
          let reserved = buffer_producer.reserve(size.to_u32_lossy(), true)?;
          {
            let mut os = protobuf::CodedOutputStream::bytes(reserved);
            raw_log.serialize_message(&mut os)?;
          } // Drop CodedOutputStream before calling commit()
          buffer_producer.commit()?;
          Ok::<_, anyhow::Error>(())
        })();
        if let Err(error) = result {
          log::debug!("failed to write synthetic log to buffer: {error}");
        } else {
          return true;
        }
      }
    }
    false
  }

  pub(crate) fn buffer_routing_snapshot(
    &self,
    session_id: &str,
  ) -> bd_event_buffer::BufferRoutingSnapshot {
    let mut instances = Vec::new();
    for id in self.workflows_engine.routed_trigger_buffers(session_id) {
      if let Some(instance) = self.buffer_producers.trigger_buffer_instances.get(id)
        && !instances.contains(instance)
      {
        if instances.len() == crate::buffer_accounting::MAX_SUMMARIES {
          instances.clear();
          break;
        }
        instances.push(*instance);
      }
    }
    bd_event_buffer::BufferRoutingSnapshot {
      config: Arc::downgrade(&self.routing_config),
      trigger_buffer_instances: instances,
    }
  }

  pub(crate) async fn run(&mut self) {
    tokio::select! {
      () = self.workflows_engine.run()  => {}
      Some(buffers_to_flush) =  self.buffers_to_flush_rx.recv() => {
        log::debug!("received flush buffers action signal, buffer IDs to flush: \"{:?}\"", buffers_to_flush.buffer_ids);

        let trigger_upload_source = match &buffers_to_flush.flush_id {
          FlushBufferId::WorkflowActionId(id) => TriggerUploadSource::WorkflowAction(id.clone()),
          FlushBufferId::ExplicitSessionCapture(id) => {
            TriggerUploadSource::ExplicitSessionCapture(id.clone())
          },
          FlushBufferId::RemoteCommand(id) => TriggerUploadSource::RemoteCommand(id.clone()),
          FlushBufferId::RecordGroup(_) => {
            let Some(grant) = buffers_to_flush.group_grant else { return };
            TriggerUploadSource::RecordGroup(grant)
          },
        };

        let request_trigger_uuid = buffers_to_flush.request_trigger_uuid.filter(|_| {
          !matches!(trigger_upload_source, TriggerUploadSource::RecordGroup(_))
        });
        let trigger_upload = if let Some(request_trigger_uuid) = request_trigger_uuid {
          TriggerUpload::new_with_request_trigger_uuid(
            buffers_to_flush.buffer_ids
              .iter()
              .map(std::string::ToString::to_string)
              .collect(),
            buffers_to_flush.streaming,
            trigger_upload_source,
            request_trigger_uuid,
            buffers_to_flush.session_id,
          )
        } else {
          TriggerUpload::new(
            buffers_to_flush.buffer_ids
              .iter()
              .map(std::string::ToString::to_string)
              .collect(),
            buffers_to_flush.streaming,
            trigger_upload_source,
            buffers_to_flush.session_id,
          )
        };

        let result = self.trigger_upload_tx.try_send(trigger_upload);
        match result {
          Ok(()) => {
            log::debug!("triggered flush buffers action with buffer IDs: \"{:?}\"", buffers_to_flush.buffer_ids);
          },
          Err(e) => {
            log::debug!("failed to send trigger flush: {e}");
            self.workflows_engine.mark_flush_completed(&buffers_to_flush.flush_id);
            self.stats.trigger_upload_stats.record(&e);
          }
        }
      },
      Some(remote_flush_streaming) = self.remote_flush_streaming_rx.recv() => {
        let buffer_ids = remote_flush_streaming.buffer_ids.into_iter().collect();
        let started = match remote_flush_streaming.kind {
          FlushStreamingKind::Group(grant) => {
            self.workflows_engine.start_group_streaming(
              grant, buffer_ids, &remote_flush_streaming.session_id,
            );
            self.workflows_engine.maybe_persist(false).await;
            return;
          },
          FlushStreamingKind::Remote(streaming) => {
            self.workflows_engine.start_remote_flush_streaming(
              remote_flush_streaming.id, buffer_ids, &remote_flush_streaming.session_id, streaming,
            )
          },
        };

        if started {
          self
            .is_tracing_active
            .store(self.workflows_engine.is_tracing_active(), Ordering::Relaxed);
        }
        if let Some(test_hooks) = &self.test_hooks {
          test_hooks.remote_streaming_action_processed();
        }
      },
    }
  }
}
