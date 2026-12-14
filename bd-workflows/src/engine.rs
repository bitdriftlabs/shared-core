// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#[cfg(test)]
#[path = "./engine_test_helpers.rs"]
mod engine_test_helpers;

#[cfg(test)]
pub(crate) use engine_test_helpers::{make_is_set_match, make_state_change_rule};

#[cfg(test)]
#[path = "./engine_test.rs"]
mod engine_test;

#[cfg(test)]
#[path = "./engine_cancellation_test.rs"]
mod engine_cancellation_test;

#[cfg(test)]
#[path = "./engine_state_change_test.rs"]
mod engine_state_change_test;

use crate::actions_flush_buffers::{
  BuffersToFlush,
  Negotiator,
  NegotiatorOutput,
  PendingFlushBuffersAction,
  Resolver,
  ResolverConfig,
  StreamingBuffersAction,
};
use crate::config::{
  ActionEmitMetric,
  ActionFlushBuffers,
  Config,
  FlushBufferId,
  Streaming,
  WorkflowDebugMode,
  WorkflowsConfiguration,
};
use crate::metrics::MetricsCollector;
use crate::sankey_diagram::{self, PendingSankeyPathUpload};
use crate::workflow::{
  CommandCancellationReason,
  CommandSpan,
  SankeyPath,
  TriggeredAction,
  TriggeredActionEmitSankey,
  Workflow,
  WorkflowCommandCompletionError,
  WorkflowCommandCompletionToken,
  WorkflowCommandOutcome,
  WorkflowCommandRequest,
  WorkflowDebugStateMap,
  WorkflowEvent,
  workflow_command_cooldown_key_prefix,
};
use anyhow::anyhow;
use bd_api::upload::GroupUploadGrant;
use bd_api::{DataUpload, TriggerUploadStreaming};
use bd_client_common::file::{read_compressed_protobuf_file, write_compressed_protobuf_file};
use bd_client_stats_store::{Counter, Histogram, Scope};
use bd_error_reporter::reporter::handle_unexpected;
use bd_log_primitives::Log;
use bd_log_primitives::tiny_set::{TinyMap, TinySet};
use bd_runtime::runtime::workflows::{JsonPathStringMatchingEnabled, PersistenceWriteIntervalFlag};
use bd_runtime::runtime::{BoolWatch, ConfigLoader, DurationWatch, IntWatch, session_capture};
use bd_stats_common::{Counter as CounterTrait, Histogram as HistogramTrait, labels};
use bd_workflow_stats::StatsCollector;
use bd_workflow_stats::workflow::WorkflowDebugKey;
use parking_lot::RwLock;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use time::OffsetDateTime;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::task::JoinHandle;
use tokio::time::Instant;

fn group_now_ms() -> i64 {
  i64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000).unwrap_or(i64::MAX)
}

// This was previously serialized with bincode so we had to update the file every time we changed
// the serialization format. The current version uses protobuf so we can avoid changing the file
// name every time we change the serialization format.
// The state version was updated from 11 to 12 after a serialization bug was present in version 1
// that would lose some data when serializing/deserializing.
pub const WORKFLOWS_STATE_FILE_NAME: &str = "workflows_state_snapshot.12.bin";

/// A command log accompanied by its owning token. Cancellation logs must be replayed as
/// `WorkflowEvent::CommandCancelled`, never as a completion granting transition authority.
pub struct WorkflowCommandLog {
  pub log: Log,
  pub token: WorkflowCommandCompletionToken,
}

//
// ProcessLocalPendingFlushState
//

/// Keeps a process-local mirror of flush IDs that are still pending in durable logger state.
///
/// `PendingTriggerUploadsStore` remains the durable source of truth across restart. The logger
/// projects that persisted state into this in-memory set during startup so the workflow engine can
/// cheaply decide whether streaming is still waiting on its originating flush to complete.
#[derive(Default)]
pub struct ProcessLocalPendingFlushState {
  pending_flushes: RwLock<HashSet<FlushBufferId>>,
  groups: RwLock<HashMap<String, i64>>,
  group_streams: RwLock<Vec<GroupStream>>,
  #[cfg(feature = "test")]
  test_hook: Option<Arc<dyn PendingFlushStateTestHook>>,
}

#[derive(PartialEq, Eq)]
struct GroupStream {
  dump_id: String,
  expires_at_ms: i64,
  buffers: TinySet<Cow<'static, str>>,
}

#[cfg(feature = "test")]
pub trait PendingFlushStateTestHook: Send + Sync {
  fn flush_state_changed(&self, flush_id: FlushBufferId, is_pending: bool);
}

impl ProcessLocalPendingFlushState {
  #[cfg(feature = "test")]
  pub fn new_with_test_hook(test_hook: Arc<dyn PendingFlushStateTestHook>) -> Self {
    Self {
      pending_flushes: RwLock::default(),
      groups: RwLock::default(),
      group_streams: RwLock::default(),
      test_hook: Some(test_hook),
    }
  }

  pub fn replace_pending_flushes(&self, flush_ids: impl IntoIterator<Item = FlushBufferId>) {
    *self.pending_flushes.write() = flush_ids.into_iter().collect();
  }

  pub fn group_count(&self, now_ms: i64) -> usize {
    self
      .groups
      .read()
      .values()
      .filter(|&&deadline| deadline > now_ms)
      .count()
  }

  pub fn track_group(&self, dump_id: String, until_ms: i64, now_ms: i64) -> bool {
    let mut groups = self.groups.write();
    groups.retain(|_, deadline| *deadline > now_ms);
    if groups.contains_key(&dump_id) {
      return true;
    }
    if groups.len() >= 5 {
      return false;
    }
    groups.insert(dump_id, until_ms);
    true
  }

  pub fn forget_group(&self, dump_id: &str) {
    self.groups.write().remove(dump_id);
  }

  pub fn streaming_dump_ids(&self, buffer_id: &str) -> Vec<String> {
    let streams = self.group_streams.read();
    if streams.is_empty() {
      return Vec::new();
    }
    let now = group_now_ms();
    let mut ids: Vec<_> = streams
      .iter()
      .filter(|stream| stream.expires_at_ms > now && stream.buffers.contains(buffer_id))
      .map(|stream| stream.dump_id.clone())
      .collect();
    ids.sort_unstable();
    ids.truncate(5);
    ids
  }

  pub fn mark_pending(&self, flush_id: FlushBufferId) {
    #[cfg(feature = "test")]
    {
      let changed = self.pending_flushes.write().insert(flush_id.clone());
      if changed && let Some(test_hook) = &self.test_hook {
        test_hook.flush_state_changed(flush_id, true);
      }
    }
    #[cfg(not(feature = "test"))]
    {
      self.pending_flushes.write().insert(flush_id);
    }
  }

  pub fn mark_completed(&self, flush_id: &FlushBufferId) {
    #[cfg(feature = "test")]
    {
      let changed = self.pending_flushes.write().remove(flush_id);
      if changed && let Some(test_hook) = &self.test_hook {
        test_hook.flush_state_changed(flush_id.clone(), false);
      }
    }
    #[cfg(not(feature = "test"))]
    {
      self.pending_flushes.write().remove(flush_id);
    }
  }

  pub fn is_pending(&self, flush_id: &FlushBufferId) -> bool {
    self.pending_flushes.read().contains(flush_id)
  }
}

//
// WorkflowsEngine
//

/// Orchestrates the execution and management of workflows. It is also responsible for
/// persisting and restoring its state in disk when any workflow has changed.
pub struct WorkflowsEngine<C, H> {
  // Number of elements in configs and
  // state.workflows should be always the same.
  // A config at index `i` corresponds to a workflow (state.workflows list)
  // at index `i`.
  configs: Vec<Config>,
  state: WorkflowsState,
  pending_workflow_command_index: HashMap<String, PendingWorkflowCommandLocation>,
  // Invalidation removes token authority synchronously. The logger later drains this outbox to
  // stop executors and emit observations using identity captured before destructive mutations.
  cancelled_workflow_commands: Vec<(
    String,
    PendingWorkflowCommandLocation,
    CommandCancellationReason,
  )>,
  pending_session_start: bool,
  // Tracks the immediately preceding session for detecting out-of-order logs that return to it.
  // This is process local as the most relevant case of this is during startup when sequencing
  // crash logs that occurred in a previous session.
  previous_session_id: String,
  state_store: Option<StateStore>,
  process_local_pending_flush_state: Arc<ProcessLocalPendingFlushState>,

  needs_state_persistence: bool,

  stats: WorkflowsEngineStats,

  flush_buffers_actions_resolver: Resolver,
  flush_buffers_negotiator_input_tx: Sender<PendingFlushBuffersAction>,
  flush_buffers_negotiator_output_rx: Receiver<NegotiatorOutput>,
  flush_buffers_negotiator_join_handle: JoinHandle<()>,

  sankey_processor_input_tx: Sender<SankeyPath>,
  sankey_processor_output_rx: Receiver<SankeyPath>,

  sankey_processor_join_handle: JoinHandle<()>,

  metrics_collector: MetricsCollector<C, H>,

  buffers_to_flush_tx: Sender<BuffersToFlush>,

  explicit_session_capture_streaming_log_count:
    Option<IntWatch<session_capture::StreamingLogCount>>,
  json_path_string_matching_enabled: Option<BoolWatch<JsonPathStringMatchingEnabled>>,
}

impl<C: CounterTrait, H: HistogramTrait> WorkflowsEngine<C, H> {
  pub fn new(
    scope: &Scope,
    sdk_directory: Option<&Path>,
    runtime: Option<&ConfigLoader>,
    data_upload_tx: Sender<DataUpload>,
    stats: Arc<dyn StatsCollector<Counter = C, Histogram = H>>,
  ) -> (Self, Receiver<BuffersToFlush>) {
    Self::new_with_flush_completion_tracker(
      scope,
      sdk_directory,
      runtime,
      data_upload_tx,
      stats,
      Arc::new(ProcessLocalPendingFlushState::default()),
    )
  }

  pub fn new_with_flush_completion_tracker(
    scope: &Scope,
    sdk_directory: Option<&Path>,
    runtime: Option<&ConfigLoader>,
    data_upload_tx: Sender<DataUpload>,
    stats: Arc<dyn StatsCollector<Counter = C, Histogram = H>>,
    process_local_pending_flush_state: Arc<ProcessLocalPendingFlushState>,
  ) -> (Self, Receiver<BuffersToFlush>) {
    let scope = scope.scope("workflows");

    // An arbitrary size for the channel that should be sufficient to handle incoming flush buffer
    // triggers. It should be acceptable to drop events if the size limit is exceeded.
    let (buffers_to_flush_tx, buffers_to_flush_rx) = tokio::sync::mpsc::channel(10);

    let actions_scope = scope.scope("actions");

    let (input_tx, input_rx) = tokio::sync::mpsc::channel(10);
    let (flush_buffers_actions_negotiator, output_rx) =
      Negotiator::new(input_rx, data_upload_tx.clone(), &actions_scope);
    let flush_buffers_negotiator_join_handle = flush_buffers_actions_negotiator.run();

    let flush_buffers_actions_resolver = Resolver::new(&actions_scope);

    let (sankey_input_tx, sankey_input_rx) = tokio::sync::mpsc::channel(10);
    let (sankey_output_tx, sankey_output_rx) = tokio::sync::mpsc::channel(10);
    let sankey_diagram_processor = sankey_diagram::Processor::new(
      sankey_input_rx,
      data_upload_tx,
      sankey_output_tx,
      &actions_scope,
    );
    let sankey_processor_join_handle = sankey_diagram_processor.run();

    let (state_store, explicit_session_capture_streaming_log_count) = if let Some(sdk_directory) =
      sdk_directory
      && let Some(runtime) = runtime
    {
      (
        Some(StateStore::new(sdk_directory, &scope, runtime)),
        Some(runtime.register_int_watch()),
      )
    } else {
      (None, None)
    };
    let json_path_string_matching_enabled = runtime.map(ConfigLoader::register_bool_watch);

    let workflows_engine = Self {
      configs: vec![],
      state: WorkflowsState::default(),
      pending_workflow_command_index: HashMap::new(),
      cancelled_workflow_commands: Vec::new(),
      pending_session_start: false,
      previous_session_id: String::new(),
      stats: WorkflowsEngineStats::new(&scope),
      state_store,
      needs_state_persistence: false,
      flush_buffers_actions_resolver,
      flush_buffers_negotiator_join_handle,
      flush_buffers_negotiator_input_tx: input_tx,
      flush_buffers_negotiator_output_rx: output_rx,
      sankey_processor_input_tx: sankey_input_tx,
      sankey_processor_output_rx: sankey_output_rx,
      sankey_processor_join_handle,
      metrics_collector: MetricsCollector::new(stats),
      buffers_to_flush_tx,
      process_local_pending_flush_state,
      explicit_session_capture_streaming_log_count,
      json_path_string_matching_enabled,
    };

    (workflows_engine, buffers_to_flush_rx)
  }

  pub fn start_remote_flush_streaming(
    &mut self,
    id: String,
    buffer_ids: BTreeSet<String>,
    session_id: &str,
    streaming: TriggerUploadStreaming,
  ) -> bool {
    let action_id = FlushBufferId::RemoteCommand(id);
    let Some(streaming_action) = self
      .flush_buffers_actions_resolver
      .make_remote_streaming_action(action_id.clone(), buffer_ids, session_id, streaming.into())
    else {
      log::debug!("remote flush streaming not activated: no eligible buffers or destinations");
      return false;
    };

    if self
      .state
      .streaming_actions
      .iter()
      .any(|action| action.has_equivalent_reroute(&streaming_action))
    {
      log::debug!(
        "remote flush streaming not activated: equivalent streaming action already active"
      );
      return false;
    }

    self
      .process_local_pending_flush_state
      .mark_pending(action_id);
    self.state.streaming_actions.push(streaming_action);
    self.needs_state_persistence = true;
    true
  }

  pub fn start_group_streaming(
    &mut self,
    grant: GroupUploadGrant,
    buffer_ids: BTreeSet<String>,
    session_id: &str,
  ) {
    let action_id = FlushBufferId::RecordGroup(grant.dump_id);
    let now = group_now_ms();
    let max_logs = self
      .explicit_session_capture_streaming_log_count
      .as_ref()
      .map_or(0, |count| *count.read());
    if max_logs == 0
      || grant.expires_at_ms <= now
      || (!self.state.session_id.is_empty() && self.state.session_id != session_id)
      || self
        .state
        .streaming_actions
        .iter()
        .any(|action| action.id == action_id)
    {
      return;
    }
    let Some(mut action) = self
      .flush_buffers_actions_resolver
      .make_remote_streaming_action(
        action_id,
        buffer_ids,
        session_id,
        Streaming {
          destination_continuous_buffer_ids: BTreeSet::new(),
          max_logs_count: Some(max_logs.into()),
        },
      )
    else {
      return;
    };
    action.group_expires_at_ms = Some(grant.expires_at_ms);
    self.state.streaming_actions.push(action);
    self.sync_group_streams();
    self.needs_state_persistence = true;
  }

  fn sync_group_streams(&self) {
    *self.process_local_pending_flush_state.group_streams.write() = self
      .state
      .streaming_actions
      .iter()
      .filter_map(|action| {
        let FlushBufferId::RecordGroup(id) = &action.id else {
          return None;
        };
        let expires_at_ms = action.group_expires_at_ms?;
        (!action.meets_termination_criteria()).then(|| GroupStream {
          dump_id: id.clone(),
          expires_at_ms,
          buffers: action.destination_continuous_buffer_ids.clone(),
        })
      })
      .collect();
  }

  pub fn mark_flush_completed(&self, action_id: &FlushBufferId) {
    self
      .process_local_pending_flush_state
      .mark_completed(action_id);
  }

  pub async fn start(&mut self, config: WorkflowsEngineConfig, config_from_cache: bool) {
    self
      .flush_buffers_actions_resolver
      .update(ResolverConfig::new(
        config.trigger_buffer_ids,
        config.continuous_buffer_ids,
      ));

    let workflows_state = if let Some(store) = &self.state_store {
      store.load().await
    } else {
      None
    };

    if let Some(state) = workflows_state {
      self.state.pending_flush_actions = self
        .flush_buffers_actions_resolver
        .standardize_pending_actions(state.pending_flush_actions);
      self.state.streaming_actions = self
        .flush_buffers_actions_resolver
        .standardize_streaming_buffers(state.streaming_actions);
      self.state.pending_sankey_actions = state.pending_sankey_actions;

      self.state.session_id.clone_from(&state.session_id);
      let now = group_now_ms();
      for action in &self.state.streaming_actions {
        if let FlushBufferId::RecordGroup(id) = &action.id
          && let Some(expiry) = action.group_expires_at_ms
          && expiry > now
        {
          self
            .process_local_pending_flush_state
            .track_group(id.clone(), expiry, now);
        }
      }
      self.sync_group_streams();
      let restored_cooldown_count = state.command_last_started_at_ns.len();
      self.state.command_last_started_at_ns = state
        .command_last_started_at_ns
        .into_iter()
        .filter(|(key, _)| {
          config
            .workflows_configuration
            .workflows
            .iter()
            .any(|workflow| {
              key.starts_with(&workflow_command_cooldown_key_prefix(workflow.inner().id()))
            })
        })
        .collect();
      if self.state.command_last_started_at_ns.len() != restored_cooldown_count {
        self.needs_state_persistence = true;
      }
      self.add_workflows(
        config.workflows_configuration.workflows,
        Some(state.workflows),
        config_from_cache,
      );
    } else {
      self.add_workflows(
        config.workflows_configuration.workflows,
        None,
        config_from_cache,
      );
    }

    for action in &self.state.pending_flush_actions {
      if let Err(e) = self
        .flush_buffers_negotiator_input_tx
        .try_send(action.clone())
      {
        log::debug!("failed to send pending action for intent negotiation: {e}");
        self.stats.intent_negotiation_channel_send_failures.inc();
      }
    }

    for sankey_path in &self.state.pending_sankey_actions {
      if let Err(e) = self
        .sankey_processor_input_tx
        .try_send(sankey_path.sankey_path.clone())
      {
        log::debug!("failed to process sankey: {e}");
      }
    }

    self.state.refresh_tracing_counts_from_state();
    self.rebuild_pending_workflow_command_index();

    log::debug!(
      "started workflows engine with {} workflow(s); {} pending processing action(s); {} pending \
       sankey path uploads; {} streaming action(s); session ID: \"{}\"",
      self.state.workflows.len(),
      self.state.pending_flush_actions.len(),
      self.state.pending_sankey_actions.len(),
      self.state.streaming_actions.len(),
      self.state.session_id,
    );
  }

  /// Updates the configuration of workflows managed by the receiver with a provided
  /// workflows list proto config.
  /// As the result of each update:
  ///  * workflows that exists on the client and which are not a part of the provided workflow
  ///    config update (together with their runs and traversals) are removed.
  ///  * new workflows are created for workflows that are a part of the provided workflow config
  ///    update but do not exists in client's memory yet.
  pub fn update(&mut self, config: WorkflowsEngineConfig) {
    // To limit the memory usage remove the outdated workflows before creating new ones.
    log::debug!(
      "received workflows config update containing {} workflow(s)",
      config.workflows_configuration.workflows.len()
    );

    // Introduce hash look ups to avoid N^2 complexity later in this method.
    let latest_workflow_ids_to_index: HashMap<&str, usize> = config
      .workflows_configuration
      .workflows
      .iter()
      .enumerate()
      .map(|(index, config)| (config.inner().id(), index))
      .collect();

    // Process workflows in reversed order as we may end up removing workflows while iterating.
    for index in (0 .. self.state.workflows.len()).rev() {
      let should_remove_existing_workflow = match self
        .state
        .workflows
        .get(index)
        .map(super::workflow::Workflow::id)
        .and_then(|id| latest_workflow_ids_to_index.get(id))
      {
        Some(latest_workflows_index) => {
          // Handle an edge case where a client receives a config update containing a workflow with
          // a config field unknown to the client, which is later updated to understand this field.
          // In such cases, the server's config is converted to the client's representation and
          // cached for future use (with the unknown field removed when written back to disk for
          // caching). If the client is later updated to understand the previously unsupported
          // field, we check for a config mismatch between the cached client representation and the
          // fresh client representation from the server. If there's a mismatch, we discard the
          // cached version and replace it with the fresh one later on. This will only happen when
          // workflows are updated obviously.
          // TODO(mattklein123): We already silently drop workflows with unknown fields in many
          // cases, so ultimately we should just implement partial NACKs and never accept configs
          // with fields that we don't understand and push the server to correctly gate workflows
          // being sent to appropriate client versions.
          config
            .workflows_configuration
            .workflows
            .get(*latest_workflows_index)
            .map(Config::inner)
            != self.configs.get(index).map(Config::inner)
        },
        // The latest config update doesn't contain a workflow with an ID of the existing
        // workflow. Remove existing workflow.
        None => true,
      };

      if should_remove_existing_workflow {
        self.remove_workflow(index);
      }
    }

    // Introduce hash look ups to avoid N^2 complexity later in this method.
    let existing_workflow_ids_to_index: HashMap<String, usize> = self
      .state
      .workflows
      .iter()
      .enumerate()
      .map(|(index, workflow)| (workflow.id().to_string(), index))
      .collect();

    // Iterate over the list of configs from the latest update and create workflows for the ones
    // that do not have their representation on the client yet.
    for workflow_config in config.workflows_configuration.workflows {
      if let Some(index) = existing_workflow_ids_to_index.get(workflow_config.inner().id())
        && let Some(existing_workflow_config) = self.configs.get_mut(*index)
        && let Some(existing_workflow) = self.state.workflows.get_mut(*index)
      {
        if workflow_config.mode() != existing_workflow_config.mode() {
          log::debug!(
            "workflow={}: updating workflow debug mode from {:?} to {:?}",
            workflow_config.inner().id(),
            existing_workflow_config.mode(),
            workflow_config.mode()
          );
          existing_workflow_config.set_mode(workflow_config.mode());

          // If disabling debug mode we should clear any debug state from the workflow state.
          if workflow_config.mode() == WorkflowDebugMode::None {
            existing_workflow.clear_workflow_debug_state();
            self.needs_state_persistence = true;
          }
        }
      } else {
        self.add_workflow(
          Workflow::new(workflow_config.inner().id().to_string(), true),
          workflow_config,
        );
      }
    }

    self
      .flush_buffers_actions_resolver
      .update(ResolverConfig::new(
        config.trigger_buffer_ids,
        config.continuous_buffer_ids,
      ));

    self.state.pending_flush_actions = self
      .flush_buffers_actions_resolver
      .standardize_pending_actions(self.state.pending_flush_actions.clone());
    self.state.streaming_actions = self
      .flush_buffers_actions_resolver
      .standardize_streaming_buffers(self.state.streaming_actions.clone());
    self.sync_group_streams();
    self.rebuild_pending_workflow_command_index();
    self.state.refresh_tracing_counts_from_state();

    log::debug!(
      "consumed received workflows config update; workflows engine contains {} workflow(s)",
      self.state.workflows.len()
    );
  }

  fn add_workflows(
    &mut self,
    workflows: Vec<Config>,
    existing_workflows: Option<Vec<Workflow>>,
    from_cache: bool,
  ) {
    // `workflows` is the source of truth for workflow configurations from the server
    // while `existing_workflows` contains state of workflow who have been running on a device.
    //  * Combine the two by iterating over the list of configs from the server and associating
    //    configs with relevant workflow state (if any).
    //  * Discard workflow states that don't have a corresponding server-side config.
    let mut existing_workflow_ids_to_workflows =
      existing_workflows.map_or_else(HashMap::new, |workflows| {
        workflows
          .into_iter()
          .map(|workflow| (workflow.id().to_string(), workflow))
          .collect()
      });

    let workflows_and_configs = workflows.into_iter().map(|config| {
      let workflow = existing_workflow_ids_to_workflows
        .remove(config.inner().id())
        .map_or_else(
          // No cached state for a given workflow ID, start from scratch.
          || Workflow::new(config.inner().id().to_string(), !from_cache),
          // We have cache state for a given workflow ID. It's possible that when coming back
          // online the debug state has changed so clean it if it's now disabled.
          |mut workflow| {
            if config.mode() == WorkflowDebugMode::None {
              workflow.clear_workflow_debug_state();
            }
            workflow
          },
        );
      (workflow, config)
    });

    for (workflow, config) in workflows_and_configs {
      self.add_workflow(workflow, config);
    }
    // A recovered owner can disappear before recovery runs if its configuration was removed.
    // Preserve its unfinished span observations even though it never enters the live index.
    let mut discarded_commands = HashMap::new();
    for workflow in existing_workflow_ids_to_workflows.into_values() {
      Self::index_pending_workflow_commands(
        &mut discarded_commands,
        0,
        &workflow,
        &self.state.session_id,
      );
      if !workflow.is_in_initial_state() {
        self.needs_state_persistence = true;
      }
    }
    self
      .cancelled_workflow_commands
      .extend(
        discarded_commands
          .into_iter()
          .filter_map(|(token, location)| {
            (!location.completion_received).then_some((
              token,
              location,
              CommandCancellationReason::SdkRestart,
            ))
          }),
      );
  }

  // Configuration reconciliation can move surviving traversals or destroy their owners. Compare
  // tokens, not coordinates: only vanished, unaccepted invocations need a cancellation end.
  fn rebuild_pending_workflow_command_index(&mut self) {
    let previous_index = std::mem::take(&mut self.pending_workflow_command_index);
    for (workflow_index, workflow) in self.state.workflows.iter().enumerate() {
      Self::index_pending_workflow_commands(
        &mut self.pending_workflow_command_index,
        workflow_index,
        workflow,
        &self.state.session_id,
      );
    }
    let cancellation_count = self.cancelled_workflow_commands.len();
    self
      .cancelled_workflow_commands
      .extend(previous_index.into_iter().filter_map(|(token, location)| {
        (!location.completion_received && !self.pending_workflow_command_index.contains_key(&token))
          .then_some((token, location, CommandCancellationReason::WorkflowReset))
      }));
    if self.cancelled_workflow_commands.len() != cancellation_count {
      self.needs_state_persistence = true;
    }
  }

  fn index_pending_workflow_commands(
    index: &mut HashMap<String, PendingWorkflowCommandLocation>,
    workflow_index: usize,
    workflow: &Workflow,
    session_id: &str,
  ) {
    for (run_index, run) in workflow.runs.iter().enumerate() {
      for (traversal_index, traversal) in run.traversals.iter().enumerate() {
        if let Some(pending_command) = &traversal.pending_command {
          index.insert(
            pending_command.completion_token.clone(),
            PendingWorkflowCommandLocation {
              workflow_index,
              run_index,
              traversal_index,
              session_id: session_id.to_string(),
              started_at: pending_command.started_at.map(|timestamp| timestamp.0),
              command_details: pending_command.command_details.clone(),
              completion_received: pending_command.completion_received,
            },
          );
        }
      }
    }
  }

  fn add_workflow(&mut self, workflow: Workflow, config: Config) {
    self.stats.workflow_starts_total.inc();

    log::trace!(
      "workflow={}: workflow added, runs count {}",
      workflow.id(),
      workflow.runs().len(),
    );

    self.configs.push(config);
    self.state.workflows.push(workflow);
  }

  fn remove_workflow(&mut self, workflow_index: usize) {
    self.configs.remove(workflow_index);
    let workflow = self.state.workflows.remove(workflow_index);
    let workflow_key_prefix = workflow_command_cooldown_key_prefix(workflow.id());
    let cooldown_count_before_removal = self.state.command_last_started_at_ns.len();
    self
      .state
      .command_last_started_at_ns
      .retain(|key, _| !key.starts_with(&workflow_key_prefix));
    let removed_cooldown =
      cooldown_count_before_removal != self.state.command_last_started_at_ns.len();

    self.stats.workflow_stops_total.inc();

    log::debug!("workflow={}: workflow removed", workflow.id());

    // If there exists a run that is not in an initial state.
    if removed_cooldown || !workflow.is_in_initial_state() {
      log::debug!(
        "workflow={}: workflow removed, marking state as dirty",
        workflow.id()
      );
      // Mark the state as dirty so that the state associated with
      // the workflow that was just removed can be removed from disk.
      self.needs_state_persistence = true;
    }
  }

  /// Attempts to persist the client-side state of the workflows to disk while ignoring any errors.
  /// Does nothing if state has not changed since the last time it was saved.
  ///
  /// # Arguments
  ///
  /// * `force` - If `true`, the state will be stored regardless of the time since the last save.
  pub async fn maybe_persist(&mut self, force: bool) {
    // Only attempt to persist the state if there has been any changes
    if !self.needs_state_persistence {
      return;
    }

    let Some(store) = &mut self.state_store else {
      return;
    };

    if store.maybe_store(&self.state, force).await {
      self.needs_state_persistence = false;
    }
  }

  #[must_use]
  pub fn is_tracing_active(&self) -> bool {
    self.state.is_tracing_active()
  }

  /// Trigger-buffer redirects that would apply to a matching log in the supplied SDK session.
  /// The engine's own session may not have advanced yet; inspection doesn't advance it.
  pub fn routed_trigger_buffers<'a>(
    &'a self,
    session_id: &'a str,
  ) -> impl Iterator<Item = &'a str> {
    self.state.streaming_actions.iter().flat_map(move |action| {
      action.routed_sources(
        session_id,
        !self
          .process_local_pending_flush_state
          .is_pending(&action.id),
      )
    })
  }

  /// Completes exactly one pending command and returns the synthetic outcome log that must be
  /// replayed through the normal logger pipeline to resume the matching traversal.
  pub fn complete_workflow_command(
    &mut self,
    token: &WorkflowCommandCompletionToken,
    outcome: WorkflowCommandOutcome,
    now: OffsetDateTime,
  ) -> Result<WorkflowCommandLog, WorkflowCommandCompletionError> {
    if let WorkflowCommandOutcome::Cancelled { reason } = outcome {
      return self.cancel_workflow_command(token, reason, now);
    }
    let log = self.workflow_command_outcome_log(token, outcome, now)?;
    self.accept_workflow_command_completion(token)?;
    Ok(WorkflowCommandLog {
      log,
      token: token.clone(),
    })
  }

  /// Previews the owner's end span without accepting the completion or advancing its traversal.
  /// The logger can normalize it before reserving the terminal decision with accept.
  pub fn workflow_command_outcome_log(
    &self,
    token: &WorkflowCommandCompletionToken,
    outcome: WorkflowCommandOutcome,
    now: OffsetDateTime,
  ) -> Result<Log, WorkflowCommandCompletionError> {
    let location = self
      .pending_workflow_command_index
      .get(&token.0)
      .ok_or(WorkflowCommandCompletionError::UnknownToken)?;
    if location.completion_received {
      return Err(WorkflowCommandCompletionError::AlreadyCompleted);
    }
    Ok(outcome.into_log(
      location.session_id.clone(),
      now,
      &CommandSpan {
        id: token.0.clone(),
        started_at: location.started_at,
        command_details: location.command_details.clone(),
      },
    ))
  }

  /// Reserves a normal terminal outcome, serialized with reset processing by the logging loop.
  /// This does not evaluate the outcome matcher or run actions; private completion replay must
  /// follow. Once accepted, later invalidation must not manufacture a cancellation end.
  pub fn accept_workflow_command_completion(
    &mut self,
    token: &WorkflowCommandCompletionToken,
  ) -> Result<(), WorkflowCommandCompletionError> {
    let Some(location) = self.pending_workflow_command_index.get_mut(&token.0) else {
      return Err(WorkflowCommandCompletionError::UnknownToken);
    };
    let Some(pending_command) = self
      .state
      .workflows
      .get_mut(location.workflow_index)
      .and_then(|workflow| workflow.runs.get_mut(location.run_index))
      .and_then(|run| run.traversals.get_mut(location.traversal_index))
      .and_then(|traversal| traversal.pending_command.as_mut())
    else {
      return Err(WorkflowCommandCompletionError::UnknownToken);
    };
    if pending_command.completion_received {
      return Err(WorkflowCommandCompletionError::AlreadyCompleted);
    }

    pending_command.completion_received = true;
    location.completion_received = true;
    self.needs_state_persistence = true;
    Ok(())
  }

  /// Drains cancellation observations for commands whose owning traversal was invalidated.
  /// Their tokens no longer authorize completion; callers must stop the workers and replay these
  /// as cancellation observations, not as completions of the removed transitions.
  pub fn take_cancelled_workflow_commands(
    &mut self,
    now: OffsetDateTime,
  ) -> Vec<WorkflowCommandLog> {
    std::mem::take(&mut self.cancelled_workflow_commands)
      .into_iter()
      .map(|(token, location, reason)| location.cancelled_log(token, reason, now))
      .collect()
  }

  /// Discards only the command's pending traversal, preserving siblings and skipping its actions.
  /// The returned canceled end may still trigger ordinary observer workflows when replayed.
  pub fn cancel_workflow_command(
    &mut self,
    token: &WorkflowCommandCompletionToken,
    reason: CommandCancellationReason,
    now: OffsetDateTime,
  ) -> Result<WorkflowCommandLog, WorkflowCommandCompletionError> {
    let location = self.remove_pending_workflow_command(token, now)?;
    Ok(location.cancelled_log(token.0.clone(), reason, now))
  }

  fn remove_pending_workflow_command(
    &mut self,
    token: &WorkflowCommandCompletionToken,
    now: OffsetDateTime,
  ) -> Result<PendingWorkflowCommandLocation, WorkflowCommandCompletionError> {
    let location = self
      .pending_workflow_command_index
      .get(&token.0)
      .ok_or(WorkflowCommandCompletionError::UnknownToken)?;
    if location.completion_received {
      return Err(WorkflowCommandCompletionError::AlreadyCompleted);
    }
    let config = self
      .configs
      .get(location.workflow_index)
      .ok_or(WorkflowCommandCompletionError::UnknownToken)?;
    let workflow = self
      .state
      .workflows
      .get_mut(location.workflow_index)
      .ok_or(WorkflowCommandCompletionError::UnknownToken)?;
    let run = workflow
      .runs
      .get_mut(location.run_index)
      .ok_or(WorkflowCommandCompletionError::UnknownToken)?;
    if run
      .traversals
      .get(location.traversal_index)
      .and_then(|traversal| traversal.pending_command.as_ref())
      .is_none_or(|pending| pending.completion_token != token.0)
    {
      return Err(WorkflowCommandCompletionError::UnknownToken);
    }
    run.traversals.remove(location.traversal_index);
    let removed_run = run.traversals.is_empty();
    let ended_tracing = removed_run && run.tracing_active();
    if removed_run {
      workflow.runs.remove(location.run_index);
      workflow.promote_initial_run(config, now);
    }
    // The caller owns this token's terminal observation. Only adjust surviving index coordinates.
    let location = self
      .pending_workflow_command_index
      .remove(&token.0)
      .ok_or(WorkflowCommandCompletionError::UnknownToken)?;
    for remaining in self.pending_workflow_command_index.values_mut() {
      if remaining.workflow_index != location.workflow_index {
        continue;
      }
      if removed_run {
        if remaining.run_index > location.run_index {
          remaining.run_index -= 1;
        }
      } else if remaining.run_index == location.run_index
        && remaining.traversal_index > location.traversal_index
      {
        remaining.traversal_index -= 1;
      }
    }
    self.state.active_run_tracing_count = self
      .state
      .active_run_tracing_count
      .saturating_sub(u32::from(ended_tracing));
    self.needs_state_persistence = true;
    log::debug!("discarded pending workflow command {}", token.0);
    Ok(location)
  }

  /// Prunes interrupted command traversals, retaining siblings and unrelated recovered progress.
  /// Persisted wait state cannot resume an old platform task, and retrying its selector could
  /// duplicate side effects. Already accepted completions are pruned without a second terminal end.
  pub fn fail_recovered_workflow_commands(
    &mut self,
    now: OffsetDateTime,
  ) -> Vec<WorkflowCommandLog> {
    if self.pending_workflow_command_index.is_empty() {
      return vec![];
    }
    for (workflow, config) in self.state.workflows.iter_mut().zip(&self.configs) {
      let previous_run_count = workflow.runs.len();
      workflow.runs.retain_mut(|run| {
        run
          .traversals
          .retain(|traversal| traversal.pending_command.is_none());
        !run.traversals.is_empty()
      });
      if workflow.runs.len() != previous_run_count {
        workflow.promote_initial_run(config, now);
      }
    }
    self.state.refresh_tracing_counts_from_state();
    self.needs_state_persistence = true;
    std::mem::take(&mut self.pending_workflow_command_index)
      .into_iter()
      .filter_map(|(token, location)| {
        (!location.completion_received)
          .then(|| location.cancelled_log(token, CommandCancellationReason::SdkRestart, now))
      })
      .collect()
  }

  pub async fn run(&mut self) {
    loop {
      self.run_once().await;
    }
  }

  pub(crate) async fn run_once(&mut self) {
    tokio::select! {
      Some(negotiator_output) = self.flush_buffers_negotiator_output_rx.recv() => {
        log::debug!("received flush buffers negotiator output: \"{negotiator_output:?}\"");

        match negotiator_output {
          NegotiatorOutput::UploadApproved(action) => {
              self.on_log_upload_approved(&action);
          },
          NegotiatorOutput::GroupApproved(action, grant) => {
            self.state.pending_flush_actions.remove(&action);
            self.needs_state_persistence = true;
            let now = OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000;
            let now = i64::try_from(now).unwrap_or(i64::MAX);
            if !self.process_local_pending_flush_state.track_group(
              grant.dump_id.clone(), grant.expires_at_ms, now,
            ) {
              log::debug!("skipping approved Record Group intent at local dump limit");
              return;
            }
            let mut flush = BuffersToFlush::new(&action);
            flush.group_grant = Some(grant);
            if let Err(error) = self.buffers_to_flush_tx.try_send(flush) {
              log::debug!("could not queue approved group recording: {error}");
              if let Some(grant) = error.into_inner().group_grant {
                self.process_local_pending_flush_state.forget_group(&grant.dump_id);
              }
              self.stats.buffers_to_flush_channel_send_failures.inc();
            }
          },
          NegotiatorOutput::UploadRejected(action) => {
            if action.has_tracing_lease() {
              self.state.active_streaming_tracing_count = self
                .state
                .active_streaming_tracing_count
                .saturating_sub(1);
            }
            self.state.pending_flush_actions.remove(&action);
            self.needs_state_persistence = true;
          }
        }
      },
      Some(processed_sankey_path) = self.sankey_processor_output_rx.recv() => {
        log::debug!("received processed sankey path: \"{processed_sankey_path:?}\"");

        self.state.pending_sankey_actions.remove(&PendingSankeyPathUpload {
            sankey_path: processed_sankey_path
        });
        self.needs_state_persistence = true;
      },
    }
  }

  fn flush_has_completed(&self, action_id: &FlushBufferId) -> bool {
    !self.process_local_pending_flush_state.is_pending(action_id)
  }

  fn on_log_upload_approved(&mut self, action: &PendingFlushBuffersAction) {
    self.state.pending_flush_actions.remove(action);

    // If there is already a pending buffer flush we don't want to signal another one, as
    // this would do nothing but mess up our tracking of the in-flight flush.
    let flush_buffers = self.flush_has_completed(&action.id);

    if !flush_buffers {
      log::debug!(
        "not uploading due to pending durable buffer flush: \"{:?}\"",
        action.id
      );
    }

    log::debug!(
      "uploading due to flush buffers action: \"{:?}\"; flush_buffers={}",
      action.id,
      flush_buffers
    );

    // A remote command can arrive as soon as the trigger upload is published. Register local
    // streaming first so its equivalent-reroute check cannot miss this workflow action.
    if let Some(streaming_action) = self
      .flush_buffers_actions_resolver
      .make_streaming_action(action.clone())
    {
      log::debug!("streaming started: \"{streaming_action:?}\"");
      self.state.streaming_actions.push(streaming_action);
    } else {
      if action.has_tracing_lease() {
        self.state.active_streaming_tracing_count =
          self.state.active_streaming_tracing_count.saturating_sub(1);
      }
      log::debug!("no streaming configuration defined for action: \"{action:?}\"");
    }

    if flush_buffers {
      let buffer_flush = BuffersToFlush::new(action);

      if let Err(e) = self.buffers_to_flush_tx.try_send(buffer_flush) {
        self.stats.buffers_to_flush_channel_send_failures.inc();
        log::debug!("failed to send information about buffers to flush: {e}");
      } else {
        self
          .process_local_pending_flush_state
          .mark_pending(action.id.clone());
      }
    }

    self.needs_state_persistence = true;
  }

  // Ordinary ingress supplies the effective session, not cross-thread strategy notifications.
  // A completion accepted before that ingress can still win after the application resets strategy.
  fn maybe_update_session(&mut self, incoming_session_id: &str) -> bool {
    if self.state.session_id.is_empty() {
      log::debug!("workflows engine: moving from no session to session \"{incoming_session_id}\"");
      // There was no state on a disk when workflows engine was started
      // and engine just observed first session ID.
      // We do not have to rush to persist it to disk until any of the
      // workflows makes progress. That's because in the context of cleaning workflows
      // state on session change, having empty session ID
      // ("") stored on disk is equal to storing a session ID (i.e., "foo") with
      // all workflows in their initial states.
      self.state.session_id = incoming_session_id.to_string();
      self.stats.sessions_total.inc();
      return true;
    } else if self.state.session_id != incoming_session_id {
      if self.previous_session_id == incoming_session_id {
        self.stats.session_thrashes_total.inc();
        log::debug!(
          "workflows engine: session \"{incoming_session_id}\" returned after an intervening \
           session"
        );
      }

      log::debug!(
        "workflows engine: moving from \"{}\" to new session \"{}\", cleaning workflows state",
        self.state.session_id,
        incoming_session_id
      );
      // We are lazy and don't say that state needs persistence.
      // That may result in new session ID not being stored to disk
      // (if the app is killed before the next time we store state)
      // which means that the next time SDK launches we start with empty
      // session ID (""). It should be OK as in the context of cleaning workflows
      // state on session change, having empty session ID
      // ("") stored on disk is equal to storing a session ID (i.e., "foo") with
      // all workflows in their initial states.
      self.previous_session_id.clone_from(&self.state.session_id);
      self.clean_state();
      self.state.session_id = incoming_session_id.to_string();
      self.stats.sessions_total.inc();
      return true;
    }

    false
  }

  /// Process a single workflow event against all managed workflows. This advances the active
  /// workflows based on the event, collecting any resulting triggered actions and logs to inject.
  pub fn process_event<'a>(
    &'a mut self,
    event: WorkflowEvent<'_>,
    log_destination_buffer_ids: &'a TinySet<Cow<'a, str>>,
    state_reader: &dyn bd_state::StateReader,
    now: OffsetDateTime,
  ) -> WorkflowsEngineResult<'a> {
    // Measure duration in here even if the list of workflows is empty.
    let _timer = self.stats.process_log_duration.start_timer();

    // Command ingress may initialize an empty session, but only ordinary ingress can replace an
    // established session. Historical command attribution must never rewind newer progress.
    let session_start_result = match event {
      WorkflowEvent::Log(log) => {
        let session_changed = self.maybe_update_session(&log.session_id);
        if !session_changed && !self.pending_session_start {
          None
        } else {
          self.pending_session_start = false;
          let empty_buffer_ids = TinySet::default();
          Some(PrecedingEventCarryover::from_result(
            // TODO(mattklein123): Using the incoming log to provide the fields for this event is a
            // hack. We should really only be providing the persisted field provider fields and
            // OOTB fields. We can live with this for now as it's simpler.
            self.process_event_inner(
              WorkflowEvent::SessionStart(log),
              &empty_buffer_ids,
              state_reader,
              now,
              None,
            ),
          ))
        }
      },
      WorkflowEvent::StateChange(_, _, session_id) => {
        self.pending_session_start |= self.maybe_update_session(session_id);
        None
      },
      WorkflowEvent::CommandStart(log)
      | WorkflowEvent::CommandCancelled(log)
      | WorkflowEvent::CommandLog(log)
      | WorkflowEvent::CommandCompletion { log, .. } => {
        if self.state.session_id.is_empty() {
          // As with state-change initialization, defer SessionStart until ordinary log ingress.
          self.pending_session_start |= self.maybe_update_session(&log.session_id);
        }
        None
      },
      WorkflowEvent::SessionStart(_) => None,
    };

    self.process_event_inner(
      event,
      log_destination_buffer_ids,
      state_reader,
      now,
      session_start_result,
    )
  }

  fn process_event_inner<'a>(
    &'a mut self,
    event: WorkflowEvent<'_>,
    log_destination_buffer_ids: &'a TinySet<Cow<'a, str>>,
    state_reader: &dyn bd_state::StateReader,
    now: OffsetDateTime,
    preceding_event: Option<PrecedingEventCarryover>,
  ) -> WorkflowsEngineResult<'a> {
    let match_context = bd_log_matcher::matcher::MatchContext {
      json_path_string_matching_enabled: self
        .json_path_string_matching_enabled
        .as_ref()
        .is_none_or(|flag| *flag.read()),
    };
    // Return early if there's no work to process.
    // In order to support explicit session capture even when there are no workflows we need to
    // proceed with the processing if either this is a log requesting a session capture or if there
    // is an active streaming action.
    if self.state.workflows.is_empty()
      && event.capture_session().is_none()
      && self.state.streaming_actions.is_empty()
    {
      let result = WorkflowsEngineResult {
        log_destination_buffer_ids: Cow::Borrowed(log_destination_buffer_ids),
        triggered_flushes_buffer_ids: TinySet::default(),
        group_trigger_buffers: TinySet::default(),
        triggered_flush_buffers_action_ids: BTreeSet::default(),
        is_tracing_active: self.state.is_tracing_active(),
        logs_to_inject: TinyMap::default(),
        workflow_commands_to_start: vec![],
        workflow_debug_state: vec![],
        has_debug_workflows: false,
      };
      return match preceding_event {
        Some(preceding_event) => preceding_event.merge_into(result),
        None => result,
      };
    }

    let mut prepared_actions = PreparedActions::default();
    let mut logs_to_inject: TinyMap<&'a str, Log> = TinyMap::default();
    let mut all_cumulative_workflow_debug_state = vec![];
    let mut all_incremental_workflow_debug_state = vec![];
    let mut tracing_carryover_flush_action_ids: TinySet<FlushBufferId> = TinySet::default();
    // Sampling decisions should be stable for a single event across every workflow/run that
    // evaluates it. Roll once here and thread the same value through matcher evaluation.
    let sampled_roll = bd_log_matcher::matcher::random_sample_roll();
    let mut has_debug_workflows = false;
    let (workflows, command_last_started_at_ns) = (
      &mut self.state.workflows,
      &mut self.state.command_last_started_at_ns,
    );
    for (index, workflow) in workflows.iter_mut().enumerate() {
      let Some(config) = self.configs.get(index) else {
        continue;
      };

      let was_in_initial_state = workflow.is_in_initial_state();
      let result = workflow.process_event(
        config,
        event,
        state_reader,
        now,
        sampled_roll,
        match_context,
        command_last_started_at_ns,
      );
      let result_has_command_start = result.has_command_start();
      let index_is_stale = self
        .pending_workflow_command_index
        .iter()
        .any(|(token, location)| {
          location.workflow_index == index
            && workflow
              .runs
              .get(location.run_index)
              .and_then(|run| run.traversals.get(location.traversal_index))
              .and_then(|traversal| traversal.pending_command.as_ref())
              .is_none_or(|pending_command| pending_command.completion_token != *token)
        });
      if result_has_command_start || index_is_stale {
        let mut previous_locations = Vec::new();
        self
          .pending_workflow_command_index
          .retain(|token, location| {
            if location.workflow_index != index {
              return true;
            }
            previous_locations.push((token.clone(), location.clone()));
            false
          });
        Self::index_pending_workflow_commands(
          &mut self.pending_workflow_command_index,
          index,
          workflow,
          &self.state.session_id,
        );
        // Owned index metadata survives destructive workflow mutations. Tokens that merely moved
        // are reindexed above; consumed completions never acquire a cancellation end.
        let cancellation_count = self.cancelled_workflow_commands.len();
        self
          .cancelled_workflow_commands
          .extend(
            previous_locations
              .into_iter()
              .filter_map(|(token, location)| {
                (!location.completion_received
                  && !self.pending_workflow_command_index.contains_key(&token))
                .then_some((token, location, CommandCancellationReason::WorkflowReset))
              }),
          );
        if self.cancelled_workflow_commands.len() != cancellation_count {
          self.needs_state_persistence = true;
        }
      }

      macro_rules! inc_by {
        ($field:ident, $value:ident) => {
          self.stats.$field.inc_by(u64::from(result.stats().$value));
        };
      }

      if result.stats().matched_logs_count > 0 {
        inc_by!(matched_logs_total, matched_logs_count);
      }

      self.state.active_run_tracing_count = self
        .state
        .active_run_tracing_count
        .saturating_add(result.stats().tracing_starts);
      self.state.active_run_tracing_count = self
        .state
        .active_run_tracing_count
        .saturating_sub(result.stats().tracing_ends);

      // Not every case of a workflow making a progress needs a state persistence.
      // If the workflow was in an initial state prior to processing a log and is in
      // an initial state after processing the log then the state of workflow did not change
      // as the result of processing a log and does not have to be persisted. An example for when
      // a workflow makes progress but does not needs persistence is the following workflow
      // with 2 nodes/states - a start log matching node and a final emit metric node,
      // such workflow may:
      //   * be in an initial state
      //   * match a single log
      //   * execute emit metric action
      //   * be an initial state
      if (result.stats().did_make_progress() || result_has_command_start)
        && !(was_in_initial_state && workflow.is_in_initial_state())
      {
        self.needs_state_persistence = true;
      }

      // In debug only mode we do not trigger any actions, but we still inject logs so that
      // workflows continue to advance if they depend on the injected logs.
      has_debug_workflows |= config.mode() != WorkflowDebugMode::None;
      let (
        triggered_actions,
        workflow_logs_to_inject,
        cumulative_workflow_debug_state,
        incremental_workflow_debug_state,
        workflow_tracing_carryover_flush_action_ids,
      ) = result.into_parts();
      if !matches!(config.mode(), WorkflowDebugMode::DebugOnly) {
        prepared_actions.incorporate_workflow_actions(index, triggered_actions);
      }
      logs_to_inject.extend(workflow_logs_to_inject);
      if let Some(cumulative_workflow_debug_state) = cumulative_workflow_debug_state {
        all_cumulative_workflow_debug_state
          .push((workflow.id().to_string(), cumulative_workflow_debug_state));
      }
      all_incremental_workflow_debug_state.extend(
        incremental_workflow_debug_state
          .into_iter()
          .map(|state_key| WorkflowDebugKey {
            workflow_id: workflow.id().to_string(),
            state_key,
          }),
      );
      tracing_carryover_flush_action_ids.extend(workflow_tracing_carryover_flush_action_ids);
    }

    let PreparedActions {
      mut flush_buffers_actions,
      emit_metric_action_counts,
      emit_sankey_diagrams_actions,
      workflow_commands_to_start,
    } = prepared_actions;

    if let Some(capture_session) = event.capture_session()
      && let Some(capture_count) = &self.explicit_session_capture_streaming_log_count
    {
      log::debug!("event requested session capture, capturing session");

      let streaming_log_count = capture_count.read();

      let action = ActionFlushBuffers {
        // Explicit session capture forwards the event's capture identifier directly. Repeated
        // captures only dedupe if upstream reuses this same value.
        id: FlushBufferId::ExplicitSessionCapture(capture_session.to_string()),
        buffer_ids: BTreeSet::new(),
        streaming: (*streaming_log_count > 0).then_some(Streaming {
          max_logs_count: Some((*streaming_log_count).into()),
          destination_continuous_buffer_ids: [].into(),
        }),
      };

      flush_buffers_actions.insert(Cow::Owned(action));
    }

    let process_local_pending_flush_state = self.process_local_pending_flush_state.clone();
    let streaming_actions = self
      .state
      .streaming_actions
      .drain(..)
      .map(|action| {
        let completed = !process_local_pending_flush_state.is_pending(&action.id);
        (action, completed)
      })
      .collect();

    let result = self
      .flush_buffers_actions_resolver
      .process_streaming_actions(
        streaming_actions,
        log_destination_buffer_ids,
        &self.state.session_id,
      );

    self.state.streaming_actions = result.updated_streaming_actions;
    self.state.active_streaming_tracing_count = self
      .state
      .active_streaming_tracing_count
      .saturating_sub(result.terminated_tracing_streaming_actions_count);

    self.needs_state_persistence |= result.has_changed_streaming_actions;
    if result.group_streams_changed {
      self.sync_group_streams();
    }

    let flush_buffers_actions_processing_result = self
      .flush_buffers_actions_resolver
      .process_flush_buffer_actions(
        flush_buffers_actions,
        &self.state.session_id,
        &self.state.pending_flush_actions,
        &self.state.streaming_actions,
      );

    if !all_incremental_workflow_debug_state.is_empty() {
      self
        .metrics_collector
        .stats
        .record_workflow_debug_state(all_incremental_workflow_debug_state);
    }

    // Emit metrics and sankeys for all event types.
    // For state changes, field/message extraction will fail to extract a value as there are no
    // associated fields/message.
    // TODO(snowp): Implement generic state extractions in favor of the feature flag extraction.
    if !emit_metric_action_counts.is_empty() {
      self
        .metrics_collector
        .emit_metrics(&emit_metric_action_counts, event, state_reader);
    }
    if !emit_sankey_diagrams_actions.is_empty() {
      self
        .metrics_collector
        .emit_sankeys(&emit_sankey_diagrams_actions, event, state_reader);
    }

    for action in emit_sankey_diagrams_actions {
      // There is no real limit on the number of sankey paths we might want to upload, so ensure
      // that we don't hold to too many of them in memory.
      if self.state.pending_sankey_actions.len() >= sankey_diagram::MAX_PENDING_SANKEY_PATH_UPLOADS
      {
        log::debug!("pending sankey actions limit reached, skipping sankey diagram upload");
        break;
      }

      self
        .state
        .pending_sankey_actions
        .insert(PendingSankeyPathUpload {
          sankey_path: action.path.clone(),
        });

      if let Err(e) = self.sankey_processor_input_tx.try_send(action.path) {
        log::debug!("failed to process sankey: {e}");
      }

      self.needs_state_persistence = true;
    }

    for mut action in flush_buffers_actions_processing_result.new_pending_actions_to_add {
      // When a traced run ends on the same event that started a streaming flush action, we keep
      // tracing active by attaching a lease to that flush action here. Tracing is then released
      // only when streaming termination is observed in `process_streaming_actions`.
      if tracing_carryover_flush_action_ids.contains(&action.id) {
        action.tracing_lease = true;
        self.state.active_streaming_tracing_count =
          self.state.active_streaming_tracing_count.saturating_add(1);
      }

      if matches!(action.id, FlushBufferId::RecordGroup(_)) {
        let pending_groups = self
          .state
          .pending_flush_actions
          .iter()
          .filter(|pending| matches!(pending.id, FlushBufferId::RecordGroup(_)))
          .count();
        let now = i64::try_from(now.unix_timestamp_nanos() / 1_000_000).unwrap_or(i64::MAX);
        if pending_groups + self.process_local_pending_flush_state.group_count(now) >= 5 {
          self.stats.group_dump_limit_skips.inc();
          log::debug!("skipping Record Group intent at local dump limit");
          continue;
        }
      }
      self.state.pending_flush_actions.insert(action.clone());
      if let Err(e) = self.flush_buffers_negotiator_input_tx.try_send(action) {
        log::debug!("failed to send flush buffers action intent for intent negotiation: {e}");
        let unsent = e.into_inner();
        if matches!(unsent.id, FlushBufferId::RecordGroup(_)) {
          self.state.pending_flush_actions.remove(&unsent);
        }
        self.stats.intent_negotiation_channel_send_failures.inc();
      }

      self.needs_state_persistence = true;
    }

    let result = WorkflowsEngineResult {
      log_destination_buffer_ids: Cow::Owned(result.log_destination_buffer_ids),
      triggered_flush_buffers_action_ids: flush_buffers_actions_processing_result
        .triggered_flush_buffers_action_ids,
      triggered_flushes_buffer_ids: flush_buffers_actions_processing_result
        .triggered_flushes_buffer_ids,
      group_trigger_buffers: flush_buffers_actions_processing_result.group_trigger_buffers,
      is_tracing_active: self.state.is_tracing_active(),
      logs_to_inject: logs_to_inject
        .into_iter()
        .map(|(log_id, log)| (Cow::Borrowed(log_id), log))
        .collect(),
      workflow_commands_to_start: workflow_commands_to_start
        .into_iter()
        .map(|action| {
          WorkflowCommandRequest::new(
            action.command_selector,
            self.state.session_id.clone(),
            action.completion_token,
            action.started_at,
            action.command_details,
          )
        })
        .collect(),
      workflow_debug_state: all_cumulative_workflow_debug_state,
      has_debug_workflows,
    };
    let mut result = match preceding_event {
      Some(preceding_event) => preceding_event.merge_into(result),
      None => result,
    };
    // A command can lose its owner later in the same pass or between SessionStart and ordinary
    // processing. Reconcile the combined requests only after both passes have finished.
    let mut undispatched_tokens = TinySet::default();
    result.workflow_commands_to_start.retain(|request| {
      let token = request.completion_token();
      let has_owner = self.pending_workflow_command_index.contains_key(&token.0);
      if !has_owner {
        log::debug!("workflow command owner invalidated before dispatch, token={token:?}");
        undispatched_tokens.insert(token.0);
      }
      has_owner
    });
    if !undispatched_tokens.is_empty() {
      // These tokens never escaped to a dispatcher, so neither a start nor an orphan end may be
      // emitted. Keep cancellation observations for commands dispatched by earlier events.
      self
        .cancelled_workflow_commands
        .retain(|(token, ..)| !undispatched_tokens.contains(token));
    }
    result
  }

  fn clean_state(&mut self) {
    // We clear the ongoing workflows state as opposed to the whole state because:
    // * pending actions (uploads) are not affected by the session change, and ongoing logs uploads
    //   should continue even as the session ID changes.
    // * streaming actions after the session ID change are cleared on the next call to the
    //   Resolver's resolve method.
    // Snapshot outstanding command ends before discarding their owners. Accepted completions
    // already won terminal arbitration and must not gain another end during session cleanup.
    self.cancelled_workflow_commands.extend(
      self
        .pending_workflow_command_index
        .drain()
        .filter_map(|(token, location)| {
          (!location.completion_received).then_some((
            token,
            location,
            CommandCancellationReason::SessionChanged,
          ))
        }),
    );
    self.state.clear_ongoing_workflows_state();
    self.state.active_run_tracing_count = 0;
    self.state.active_streaming_tracing_count = 0;
    // TODO(mattklein123): Switch pending flush actions to a map.
    self.state.pending_flush_actions = std::mem::take(&mut self.state.pending_flush_actions)
      .into_iter()
      .map(|mut action| {
        action.tracing_lease = false;
        action
      })
      .collect();
    for action in &mut self.state.streaming_actions {
      action.tracing_lease = false;
    }
    self.needs_state_persistence = true;
  }
}

impl<C, H> Drop for WorkflowsEngine<C, H> {
  fn drop(&mut self) {
    self.flush_buffers_negotiator_join_handle.abort();
    self.sankey_processor_join_handle.abort();
  }
}

#[derive(Default)]
struct PreparedActions<'a> {
  flush_buffers_actions: BTreeSet<Cow<'a, ActionFlushBuffers>>,
  emit_metric_action_counts: BTreeMap<&'a ActionEmitMetric, EmitMetricActionCount>,
  emit_sankey_diagrams_actions: BTreeSet<TriggeredActionEmitSankey<'a>>,
  workflow_commands_to_start: Vec<crate::workflow::TriggeredActionRunCommand>,
}

impl<'a> PreparedActions<'a> {
  /// Prepares workflow-triggered actions for execution while preserving first-workflow semantics
  /// for parallel metric action counts.
  fn incorporate_workflow_actions(
    &mut self,
    workflow_index: usize,
    actions: Vec<TriggeredAction<'a>>,
  ) {
    for action in actions {
      match action {
        TriggeredAction::FlushBuffers(flush_buffers_action) => {
          self
            .flush_buffers_actions
            .insert(Cow::Borrowed(flush_buffers_action));
        },
        TriggeredAction::EmitMetric(emit_metric_action) => {
          let count = self
            .emit_metric_action_counts
            .entry(emit_metric_action)
            .or_insert(EmitMetricActionCount {
              emission_count: 0,
              is_parallel: false,
              parallel_source_workflow_index: None,
            });
          debug_assert!(
            !count.is_parallel,
            "same metric action key changed execution type from parallel to exclusive"
          );
          count.emission_count = 1;
          count.parallel_source_workflow_index = None;
        },
        TriggeredAction::EmitMetricParallelRun(emit_metric_action) => {
          // For parallel workflows, only count emissions from the first workflow that matched
          // this specific metric action key. Subsequent workflows that emit the same metric action
          // for the same event are ignored to avoid cross-workflow overcounting.
          // TODO(mattklein123): This is actually broken in the case where we have 2 workflows with
          //                     a common prefix that end up getting delivered to the device
          //                     at different times. The counts would potentially be wrong in this
          //                     case. We will ignore this edge case for the first version.
          let count = self
            .emit_metric_action_counts
            .entry(emit_metric_action)
            .or_insert(EmitMetricActionCount {
              emission_count: 0,
              is_parallel: true,
              parallel_source_workflow_index: Some(workflow_index),
            });
          debug_assert!(
            count.is_parallel,
            "same metric action key changed execution type from exclusive to parallel"
          );

          match count.parallel_source_workflow_index {
            Some(first_workflow_index) if first_workflow_index != workflow_index => {
              continue;
            },
            Some(_) => {},
            None => {
              count.parallel_source_workflow_index = Some(workflow_index);
            },
          }

          count.emission_count += 1;
        },
        TriggeredAction::SankeyDiagram(action) => {
          // TODO(Augustyniak): Should we make sure that elements are unique by their ID *only*?
          self.emit_sankey_diagrams_actions.insert(action);
        },
        TriggeredAction::StartTracing => {},
        TriggeredAction::RunCommand(command) => {
          self.workflow_commands_to_start.push(command);
        },
      }
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EmitMetricActionCount {
  pub(crate) emission_count: usize,
  pub(crate) is_parallel: bool,
  pub(crate) parallel_source_workflow_index: Option<usize>,
}

//
// WorkflowsEngineResult
//

#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, PartialEq)]
pub struct WorkflowsEngineResult<'a> {
  pub log_destination_buffer_ids: Cow<'a, TinySet<Cow<'a, str>>>,

  // The identifier of workflow actions that triggered buffers flush(es).
  pub triggered_flush_buffers_action_ids: BTreeSet<Cow<'a, FlushBufferId>>,
  // The identifier of trigger buffers that should be flushed.
  pub triggered_flushes_buffer_ids: TinySet<Cow<'static, str>>,
  pub group_trigger_buffers: TinySet<Cow<'static, str>>,

  // Whether tracing is currently active for this session.
  pub is_tracing_active: bool,

  // Logs to be injected back into the workflow engine after field attachment and other processing.
  pub logs_to_inject: TinyMap<Cow<'a, str>, Log>,

  /// Commands whose execution must be delegated to the embedding platform.
  pub workflow_commands_to_start: Vec<WorkflowCommandRequest>,

  // If any workflows have debugging enabled, this will contain the *cumulative* debug state since
  // debugging started for each workflow. The state is persisted in the workflow state file to
  // handle workflows that act across process restart.
  pub workflow_debug_state: AllWorkflowsDebugState,
  // Indicate that debug workflows were processed, even if there is no cumulative state to return.
  pub has_debug_workflows: bool,
}

pub type AllWorkflowsDebugState = Vec<(String, WorkflowDebugStateMap)>;

//
// PrecedingEventCarryover
//

// This is only used when processing a SessionStart event to carry over relevant information from
// the SessionStart processing to the subsequent processing of the Log event that triggered the
// SessionStart. We can live with the copies here.
#[derive(Default)]
struct PrecedingEventCarryover {
  triggered_flush_buffers_action_ids: BTreeSet<FlushBufferId>,
  triggered_flushes_buffer_ids: TinySet<Cow<'static, str>>,
  logs_to_inject: TinyMap<String, Log>,
  workflow_commands_to_start: Vec<WorkflowCommandRequest>,
  workflow_debug_state: AllWorkflowsDebugState,
  has_debug_workflows: bool,
}

impl PrecedingEventCarryover {
  fn from_result(result: WorkflowsEngineResult<'_>) -> Self {
    Self {
      triggered_flush_buffers_action_ids: result
        .triggered_flush_buffers_action_ids
        .into_iter()
        .map(Cow::into_owned)
        .collect(),
      triggered_flushes_buffer_ids: result.triggered_flushes_buffer_ids,
      logs_to_inject: result
        .logs_to_inject
        .into_iter()
        .map(|(log_id, log)| (log_id.into_owned(), log))
        .collect(),
      workflow_commands_to_start: result.workflow_commands_to_start,
      workflow_debug_state: result.workflow_debug_state,
      has_debug_workflows: result.has_debug_workflows,
    }
  }

  fn merge_into(self, mut followup: WorkflowsEngineResult<'_>) -> WorkflowsEngineResult<'_> {
    followup.triggered_flush_buffers_action_ids.extend(
      self
        .triggered_flush_buffers_action_ids
        .into_iter()
        .map(Cow::Owned),
    );
    followup
      .triggered_flushes_buffer_ids
      .extend(self.triggered_flushes_buffer_ids);
    followup.logs_to_inject.extend(
      self
        .logs_to_inject
        .into_iter()
        .map(|(log_id, log)| (Cow::Owned(log_id), log)),
    );
    followup
      .workflow_commands_to_start
      .extend(self.workflow_commands_to_start);
    followup.has_debug_workflows |= self.has_debug_workflows;

    for (workflow_id, workflow_debug_state) in self.workflow_debug_state {
      if followup
        .workflow_debug_state
        .iter()
        .any(|(existing_workflow_id, _)| existing_workflow_id == &workflow_id)
      {
        continue;
      }

      followup
        .workflow_debug_state
        .push((workflow_id, workflow_debug_state));
    }

    followup
  }
}

//
// WorkflowsEngineConfig
//

#[cfg_attr(any(test, feature = "cloneable-config"), derive(Clone))]
#[derive(Debug, PartialEq)]
pub struct WorkflowsEngineConfig {
  pub(crate) workflows_configuration: WorkflowsConfiguration,

  pub(crate) trigger_buffer_ids: TinySet<Cow<'static, str>>,
  pub(crate) continuous_buffer_ids: TinySet<Cow<'static, str>>,
}

impl WorkflowsEngineConfig {
  #[must_use]
  pub const fn new(
    workflows_configuration: WorkflowsConfiguration,
    trigger_buffer_ids: TinySet<Cow<'static, str>>,
    continuous_buffer_ids: TinySet<Cow<'static, str>>,
  ) -> Self {
    Self {
      workflows_configuration,
      trigger_buffer_ids,
      continuous_buffer_ids,
    }
  }

  #[must_use]
  pub fn new_with_workflow_configurations(workflow_configs: Vec<Config>) -> Self {
    Self::new(
      WorkflowsConfiguration::new_with_workflow_configurations(workflow_configs),
      TinySet::default(),
      TinySet::default(),
    )
  }
}

//
// StateStore
//

#[derive(Debug)]
struct StateStore {
  state_path: PathBuf,
  last_persisted: Option<Instant>,
  stats: StateStoreStats,
  persistence_write_interval_flag: DurationWatch<PersistenceWriteIntervalFlag>,
}

impl StateStore {
  fn new(sdk_directory: &Path, scope: &Scope, runtime: &ConfigLoader) -> Self {
    let stats = StateStoreStats::new(scope);

    let description = format!(
      "failed to deserialize workflows: invalid sdk dir: {}",
      sdk_directory.display()
    );
    handle_unexpected::<(), anyhow::Error>(
      if sdk_directory.is_dir() {
        Ok(())
      } else {
        stats.state_load_failures_total.inc();
        Err(anyhow!(description.clone()))
      },
      description.as_str(),
    );

    Self {
      state_path: sdk_directory.join(WORKFLOWS_STATE_FILE_NAME),
      last_persisted: None,
      stats,
      persistence_write_interval_flag: runtime.register_duration_watch(),
    }
  }

  async fn state_exists(&self) -> bool {
    tokio::fs::try_exists(&self.state_path)
      .await
      .is_ok_and(|exists| exists)
  }

  async fn load(&self) -> Option<WorkflowsState> {
    // Try to deserialize any persisted workflows state into a map
    let workflows_state = if self.state_exists().await {
      let _timer = self.stats.state_load_duration.start_timer();
      // State is cached
      match self.load_state().await {
        Ok(state) => {
          self.stats.state_load_successes_total.inc();
          Some(state)
        },
        Err(e) => {
          log::debug!("failed to deserialize workflows: {e}");
          self.stats.state_load_failures_total.inc();
          // Clean-up the corrupted file
          self.purge().await;
          None
        },
      }
    } else {
      // Nothing has been cached yet
      None
    };

    if workflows_state.is_some() {
      log::debug!("read workflows state from disk");
      log::trace!("read workflows state from disk: {workflows_state:?}");
    } else {
      log::debug!("no workflows state available");
    }

    workflows_state
  }

  pub(self) async fn load_state(&self) -> anyhow::Result<WorkflowsState> {
    read_compressed_protobuf_file(&self.state_path).await
  }

  /// Stores states of the passed workflows if all pre-conditions are met.
  /// Returns `true` only if the state was stored successfully.
  ///
  /// # Arguments
  ///
  /// * `workflows_state` - The workflows state to store.
  /// * `force` - If `true`, the state will be stored regardless of the time since the last save. If
  ///   `false`, the state will be stored only if the time since the last save is greater than the
  ///   configured interval.
  async fn maybe_store(&mut self, workflows_state: &WorkflowsState, force: bool) -> bool {
    // Check if enough time has passed since the last save
    let now = Instant::now();
    if force {
      log::debug!("forcing persisting workflows state to disk");
    } else if let Some(last_save_time) = self.last_persisted {
      let persistence_write_interval_ms = *self.persistence_write_interval_flag.read();
      if now.duration_since(last_save_time) < persistence_write_interval_ms {
        return false;
      }
    }

    log::trace!("persisting workflows state to disk: {workflows_state:?}");

    let _timer = self.stats.state_persistence_duration.start_timer();

    let workflows_state = workflows_state.optimized();

    // Serialize state snapshot and write to disk
    let state_path = self.state_path.clone();
    match Self::store(&state_path, &workflows_state).await {
      Ok(()) => {
        log::trace!("finished persisting workflows state to disk");
        self.last_persisted = Some(now);
        self.stats.state_persistence_successes_total.inc();
        true
      },
      Err(e) => {
        log::debug!("failed to serialize workflows: {e}");
        self.stats.state_persistence_failures_total.inc();
        false
      },
    }
  }

  async fn store(state_path: &Path, state: &WorkflowsState) -> anyhow::Result<()> {
    write_compressed_protobuf_file(state_path, state).await
  }

  async fn purge(&self) {
    if !self.state_exists().await {
      return;
    }

    if let Err(e) = tokio::fs::remove_file(&self.state_path).await {
      log::debug!("failed to remove workflows state file: {e}");
    }
  }
}

//
// WorkflowsState
//

/// Maintains state about the workflow engine that is persisted to disk.
#[bd_macros::proto_serializable]
#[derive(Debug, Default)]
pub(crate) struct WorkflowsState {
  #[field(id = 1)]
  session_id: String,
  #[field(id = 2)]
  workflows: Vec<Workflow>,

  // TODO(mattklein123): Consider storing pending actions as a map keyed by FlushBufferId so we
  // can mutate per-action metadata (e.g. tracing_lease) in place without rebuilding a tree.
  #[field(id = 3)]
  pending_flush_actions: BTreeSet<PendingFlushBuffersAction>,
  #[field(id = 4)]
  pending_sankey_actions: BTreeSet<PendingSankeyPathUpload>,
  #[field(id = 5)]
  streaming_actions: Vec<StreamingBuffersAction>,
  #[field(id = 6)]
  active_run_tracing_count: u32,
  #[field(id = 7)]
  active_streaming_tracing_count: u32,
  /// Last start time, in nanoseconds, for each workflow command matcher on this device.
  #[field(id = 8)]
  command_last_started_at_ns: HashMap<String, i64>,
}

/// Mutable traversal coordinates plus an owned lifecycle snapshot. Reset can destroy the traversal
/// before the logger emits its cancellation, so neither session nor timing may be read from new
/// state.
#[derive(Clone)]
struct PendingWorkflowCommandLocation {
  workflow_index: usize,
  run_index: usize,
  traversal_index: usize,
  // Preserve lifecycle identity before a reset destroys the pending traversal or session.
  session_id: String,
  started_at: Option<OffsetDateTime>,
  command_details: Option<String>,
  completion_received: bool,
}

impl PendingWorkflowCommandLocation {
  fn cancelled_log(
    self,
    token: String,
    reason: CommandCancellationReason,
    now: OffsetDateTime,
  ) -> WorkflowCommandLog {
    WorkflowCommandLog {
      log: reason.into_log(
        self.session_id,
        now,
        &CommandSpan {
          id: token.clone(),
          started_at: self.started_at,
          command_details: self.command_details,
        },
      ),
      token: WorkflowCommandCompletionToken(token),
    }
  }
}

impl WorkflowsState {
  /// An optimized version of the workflows state with removed
  /// initial state runs and workflows that do not have any
  /// non initial state runs.
  fn optimized(&self) -> Self {
    Self {
      session_id: self.session_id.clone(),
      workflows: self
        .workflows
        .iter()
        .filter_map(|workflow| {
          // Don't store information about workflow runs that are in the initial state
          // as these can be always recreated when needed.
          let workflow = workflow.optimized();

          // Omit workflows that have no run in non initial state, and are not debugging.
          if workflow.runs().is_empty() && workflow.workflow_debug_state().is_none() {
            None
          } else {
            Some(workflow)
          }
        })
        .collect(),
      pending_flush_actions: self.pending_flush_actions.clone(),
      pending_sankey_actions: self.pending_sankey_actions.clone(),
      streaming_actions: self.streaming_actions.clone(),
      active_run_tracing_count: self.active_run_tracing_count,
      active_streaming_tracing_count: self.active_streaming_tracing_count,
      command_last_started_at_ns: self.command_last_started_at_ns.clone(),
    }
  }

  // Clear ongoing workflows state without clearing the state of pending and streaming actions.
  fn clear_ongoing_workflows_state(&mut self) {
    for workflow in &mut self.workflows {
      workflow.remove_all_runs();
    }
    self.session_id = String::new();
  }

  fn refresh_tracing_counts_from_state(&mut self) {
    let active_run_tracing_count: usize = self
      .workflows
      .iter()
      .flat_map(Workflow::runs)
      .filter(|run| run.tracing_active())
      .count();

    let pending_tracing_actions_count: usize = self
      .pending_flush_actions
      .iter()
      .filter(|action| action.has_tracing_lease())
      .count();
    let streaming_tracing_actions_count: usize = self
      .streaming_actions
      .iter()
      .filter(|action| action.has_tracing_lease())
      .count();

    self.active_run_tracing_count = active_run_tracing_count.try_into().unwrap_or(u32::MAX);
    self.active_streaming_tracing_count = pending_tracing_actions_count
      .try_into()
      .unwrap_or(u32::MAX)
      .saturating_add(
        streaming_tracing_actions_count
          .try_into()
          .unwrap_or(u32::MAX),
      );
  }

  fn is_tracing_active(&self) -> bool {
    self.active_run_tracing_count > 0 || self.active_streaming_tracing_count > 0
  }
}

//
// WorkflowsEngineStats
//

/// A simple wrapper for various workflows-related stats.
#[derive(Debug)]
struct WorkflowsEngineStats {
  /// The number of started workflows. Workflows are started on SDK configuration
  /// and in response to workflow config updates from a server.
  workflow_starts_total: Counter,
  /// The number of workflows on the client that were stopped due to an update from a
  /// server that removed them from the list of workflows.
  workflow_stops_total: Counter,

  /// The number of matched logs. A single log can be matched multiple times
  matched_logs_total: Counter,

  /// The amount of time workflows engine spend on each `process_log` method call.
  process_log_duration: Histogram,

  /// The number of times the engine failed to send information about buffers to flush over a tokio
  /// channel.
  buffers_to_flush_channel_send_failures: Counter,
  // The number of times the engine failed to send a log upload intent request to the intent
  // negotiator.
  intent_negotiation_channel_send_failures: Counter,
  group_dump_limit_skips: Counter,

  /// The number of new sessions observed. Note that thrashing between sessions will count the
  /// same session multiple times.
  sessions_total: Counter,
  /// The number of immediate returns to the preceding session, indicating out-of-order logs
  /// caused an additional workflow state reset.
  session_thrashes_total: Counter,
}

impl WorkflowsEngineStats {
  fn new(scope: &Scope) -> Self {
    // TODO(Augustyniak): Consider adding "workflow advance" stat.
    let workflow_starts_total =
      scope.counter_with_labels("workflows_total", labels!("operation" => "start"));
    let workflow_stops_total =
      scope.counter_with_labels("workflows_total", labels!("operation" => "stop"));

    Self {
      workflow_starts_total,
      workflow_stops_total,

      matched_logs_total: scope.counter("matched_logs_total"),

      process_log_duration: scope.histogram("engine_process_log_duration_s"),

      buffers_to_flush_channel_send_failures: scope
        .counter("buffers_to_flush_channel_send_failures_total"),
      group_dump_limit_skips: scope.counter("group_dump_limit_skips"),
      intent_negotiation_channel_send_failures: scope
        .counter("intent_negotiation_channel_send_failures_total"),
      sessions_total: scope.counter("sessions_total"),
      session_thrashes_total: scope.counter("session_thrashes_total"),
    }
  }
}

//
// StateStoreStats
//

#[derive(Debug)]
#[allow(clippy::struct_field_names)]
struct StateStoreStats {
  /// The number of workflows state persistence operations that have succeeded.
  state_persistence_successes_total: Counter,
  /// The number of workflows state persistence operations that have failed.
  state_persistence_failures_total: Counter,
  /// The amount of time workflows engine needs to persist state.
  state_persistence_duration: Histogram,
  /// The number of workflows state load operations that have succeeded.
  state_load_successes_total: Counter,
  /// The number of workflows state load operations that have failed.
  state_load_failures_total: Counter,
  /// The amount of time workflows engine needs to load workflows state.
  state_load_duration: Histogram,
}

impl StateStoreStats {
  fn new(scope: &Scope) -> Self {
    let state_persistence_successes_total =
      scope.counter_with_labels("state_persistences_total", labels!("result" => "success"));
    let state_persistence_failures_total =
      scope.counter_with_labels("state_persistences_total", labels!("result" => "failure"));

    let state_load_successes_total =
      scope.counter_with_labels("state_loads_total", labels!("result" => "success"));
    let state_load_failures_total =
      scope.counter_with_labels("state_loads_total", labels!("result" => "failure"));

    Self {
      state_persistence_successes_total,
      state_persistence_failures_total,
      state_persistence_duration: scope.histogram("state_persistence_duration_s"),
      state_load_successes_total,
      state_load_failures_total,
      state_load_duration: scope.histogram("state_load_duration_s"),
    }
  }
}
