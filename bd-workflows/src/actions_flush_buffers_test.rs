// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::{Negotiator, NegotiatorOutput};
use crate::actions_flush_buffers::{
  FlushBuffersActionsProcessingResult,
  PendingFlushBuffersAction,
  Resolver,
  ResolverConfig,
  Streaming,
  StreamingBuffersAction,
  StreamingBuffersActionsProcessingResult,
};
use crate::config::{ActionFlushBuffers, FlushBufferId};
use assert_matches::assert_matches;
use bd_api::DataUpload;
use bd_api::upload::{IntentDecision, IntentResponse, LogUploadIntentRequest};
use bd_client_stats_store::Collector;
use bd_client_stats_store::test::StatsHelper;
use bd_log_primitives::tiny_set::TinySet;
use bd_stats_common::labels;
use pretty_assertions::assert_eq;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::time::Duration;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::task::JoinHandle;

// Easy-to-use wrapper that helps with "Negotiator" testing.
#[derive(Default)]
struct Setup {
  collector: Collector,
}

impl Setup {
  fn make_negotiator(&self, response_decision: IntentResponse) -> NegotiatorWrapper {
    let (input_tx, input_rx) = tokio::sync::mpsc::channel(1);
    let (data_upload_tx, data_upload_rx) = tokio::sync::mpsc::channel(1);
    let (intent_tx, intent_rx) = tokio::sync::mpsc::channel(1);

    let (negotiator, output_rx) =
      Negotiator::new(input_rx, data_upload_tx, &self.collector.scope("test"));

    NegotiatorWrapper {
      input_tx,
      intent_rx,
      output_rx,
      negotiator_task_handle: negotiator.run(),
      intent_server_task_handle: tokio::task::spawn(async move {
        let intent_tx = intent_tx;
        let mut data_upload_rx = data_upload_rx;
        loop {
          if let Some(data_upload) = data_upload_rx.recv().await {
            if let DataUpload::LogsUploadIntent(intent) = data_upload {
              intent_tx.send(intent.payload.clone()).await.unwrap();
              intent.response_tx.send(response_decision.clone()).unwrap();
            } else {
              panic!("unknown request type");
            }
          }
        }
      }),
    }
  }
}

struct NegotiatorWrapper {
  input_tx: Sender<PendingFlushBuffersAction>,
  intent_rx: Receiver<LogUploadIntentRequest>,
  output_rx: Receiver<NegotiatorOutput>,

  negotiator_task_handle: JoinHandle<()>,
  intent_server_task_handle: JoinHandle<()>,
}

impl std::ops::Drop for NegotiatorWrapper {
  fn drop(&mut self) {
    self.negotiator_task_handle.abort();
    self.intent_server_task_handle.abort();
  }
}

#[tokio::test]
async fn pending_buffers_standardization_removes_references_to_non_existing_trigger_buffers() {
  let mut resolver = Resolver::new(&Collector::default().scope("test"));
  resolver.update(ResolverConfig::new(
    TinySet::from([
      "existing_trigger_buffer_id_1".into(),
      "existing_trigger_buffer_id_2".into(),
    ]),
    TinySet::default(),
  ));

  let result = resolver.standardize_pending_actions(BTreeSet::from([
    PendingFlushBuffersAction {
      tracing_lease: false,
      id: FlushBufferId::WorkflowActionId("action_id_1".to_string()),
      request_trigger_uuid: Some("trigger".to_string()),
      session_id: "foo_session_id".to_string(),
      trigger_buffer_ids: TinySet::from([
        "existing_trigger_buffer_id_1".into(),
        "unknown_trigger_buffer_id".into(),
      ]),
      streaming: None,
    },
    PendingFlushBuffersAction {
      tracing_lease: false,
      id: FlushBufferId::WorkflowActionId("action_id_2".to_string()),
      request_trigger_uuid: Some("trigger".to_string()),
      session_id: "foo_session_id".to_string(),
      trigger_buffer_ids: TinySet::from(["unknown_trigger_buffer_id".into()]),
      streaming: None,
    },
    PendingFlushBuffersAction {
      tracing_lease: false,
      id: FlushBufferId::WorkflowActionId("action_id_3".to_string()),
      request_trigger_uuid: Some("trigger".to_string()),
      session_id: "bar_session_id".to_string(),
      trigger_buffer_ids: TinySet::from(["existing_trigger_buffer_id_2".into()]),
      streaming: Some(Streaming {
        destination_continuous_buffer_ids: TinySet::from(["unknown_continuous_buffer_id".into()]),
        max_logs_count: Some(10),
      }),
    },
  ]));

  assert_eq!(
    BTreeSet::from([
      PendingFlushBuffersAction {
        tracing_lease: false,
        id: FlushBufferId::WorkflowActionId("action_id_1".to_string()),
        request_trigger_uuid: Some("trigger".to_string()),
        session_id: "foo_session_id".to_string(),
        trigger_buffer_ids: TinySet::from([
          // The unknown trigger buffer ID present in the original flush buffers action is no
          // longer present.
          "existing_trigger_buffer_id_1".into(),
        ]),
        streaming: None,
      },
      // "action_id_2" is not present anymore as it didn't define any valid (known) source
      // trigger buffer ID.
      PendingFlushBuffersAction {
        tracing_lease: false,
        id: FlushBufferId::WorkflowActionId("action_id_3".to_string()),
        request_trigger_uuid: Some("trigger".to_string()),
        session_id: "bar_session_id".to_string(),
        trigger_buffer_ids: TinySet::from([
          // The unknown continuous buffer ID present in the original flush buffers action is
          // no longer present.
          "existing_trigger_buffer_id_2".into(),
        ]),
        streaming: Some(Streaming {
          destination_continuous_buffer_ids: TinySet::from(["unknown_continuous_buffer_id".into()]),
          max_logs_count: Some(10),
        }),
      },
    ]),
    result
  );
}

#[tokio::test]
async fn streaming_buffers_standardization_removes_references_to_non_existing_buffers() {
  let mut resolver = Resolver::new(&Collector::default().scope("test"));
  resolver.update(ResolverConfig::new(
    TinySet::from([
      "existing_trigger_buffer_id_1".into(),
      "existing_trigger_buffer_id_2".into(),
    ]),
    TinySet::from([
      "existing_continuous_buffer_id_1".into(),
      "existing_continuous_buffer_id_2".into(),
    ]),
  ));

  let result = resolver.standardize_streaming_buffers(vec![
    StreamingBuffersAction {
      group_expires_at_ms: None,
      tracing_lease: false,
      id: FlushBufferId::WorkflowActionId("action_id_1".to_string()),
      session_id: "foo_session_id".to_string(),
      source_trigger_buffer_ids: TinySet::from(["existing_trigger_buffer_id_1".into()]),
      destination_continuous_buffer_ids: TinySet::from([
        "existing_continuous_buffer_id_1".into(),
        "unknown_continuous_buffer_id".into(),
      ]),
      max_logs_count: Some(10),
      logs_count: 0,
    },
    StreamingBuffersAction {
      group_expires_at_ms: None,
      tracing_lease: false,
      id: FlushBufferId::WorkflowActionId("action_id_2".to_string()),
      session_id: "foo_session_id".to_string(),
      source_trigger_buffer_ids: TinySet::from(["unknown_trigger_buffer_id".into()]),
      destination_continuous_buffer_ids: TinySet::from([
        "existing_continuous_buffer_id_1".into(),
        "unknown_continuous_buffer_id".into(),
      ]),
      max_logs_count: Some(10),
      logs_count: 0,
    },
    StreamingBuffersAction {
      group_expires_at_ms: None,
      tracing_lease: false,
      id: FlushBufferId::WorkflowActionId("action_id_3".to_string()),
      session_id: "foo_session_id".to_string(),
      source_trigger_buffer_ids: TinySet::from([
        "existing_trigger_buffer_id_1".into(),
        "unknown_trigger_buffer_id".into(),
      ]),
      destination_continuous_buffer_ids: TinySet::from([
        "existing_continuous_buffer_id_1".into(),
        "unknown_continuous_buffer_id".into(),
      ]),
      max_logs_count: Some(10),
      logs_count: 0,
    },
    StreamingBuffersAction {
      group_expires_at_ms: None,
      tracing_lease: false,
      id: FlushBufferId::WorkflowActionId("action_id_4".to_string()),
      session_id: "foo_session_id".to_string(),
      source_trigger_buffer_ids: TinySet::from([
        "existing_trigger_buffer_id_1".into(),
        "unknown_trigger_buffer_id".into(),
      ]),
      destination_continuous_buffer_ids: TinySet::from(["unknown_continuous_buffer_id".into()]),
      max_logs_count: Some(10),
      logs_count: 0,
    },
    StreamingBuffersAction {
      group_expires_at_ms: None,
      tracing_lease: false,
      id: FlushBufferId::WorkflowActionId("action_id_5".to_string()),
      session_id: "bar_session_id".to_string(),
      source_trigger_buffer_ids: TinySet::from([
        "existing_trigger_buffer_id_1".into(),
        "unknown_trigger_buffer_id".into(),
      ]),
      destination_continuous_buffer_ids: TinySet::from([
        "existing_continuous_buffer_id_1".into(),
        "unknown_continuous_buffer_id".into(),
      ]),
      max_logs_count: Some(10),
      logs_count: 0,
    },
  ]);

  assert_eq!(
    vec![
      StreamingBuffersAction {
        group_expires_at_ms: None,
        tracing_lease: false,
        id: FlushBufferId::WorkflowActionId("action_id_1".to_string()),
        session_id: "foo_session_id".to_string(),
        source_trigger_buffer_ids: TinySet::from(["existing_trigger_buffer_id_1".into()]),
        destination_continuous_buffer_ids: TinySet::from([
          "existing_continuous_buffer_id_1".into(),
        ]),
        max_logs_count: Some(10),
        logs_count: 0,
      },
      StreamingBuffersAction {
        group_expires_at_ms: None,
        tracing_lease: false,
        id: FlushBufferId::WorkflowActionId("action_id_3".to_string()),
        session_id: "foo_session_id".to_string(),
        source_trigger_buffer_ids: TinySet::from(["existing_trigger_buffer_id_1".into(),]),
        destination_continuous_buffer_ids: TinySet::from([
          "existing_continuous_buffer_id_1".into(),
        ]),
        max_logs_count: Some(10),
        logs_count: 0,
      },
      StreamingBuffersAction {
        group_expires_at_ms: None,
        tracing_lease: false,
        id: FlushBufferId::WorkflowActionId("action_id_5".to_string()),
        session_id: "bar_session_id".to_string(),
        source_trigger_buffer_ids: TinySet::from(["existing_trigger_buffer_id_1".into(),]),
        destination_continuous_buffer_ids: TinySet::from([
          "existing_continuous_buffer_id_1".into(),
        ]),
        max_logs_count: Some(10),
        logs_count: 0,
      },
    ],
    result
  );
}

#[test]
fn process_flush_buffers_actions() {
  let collector = Collector::default();

  let mut resolver = Resolver::new(&collector.scope("test"));
  resolver.update(ResolverConfig::new(
    TinySet::from(["existing_trigger_buffer_id".into()]),
    TinySet::default(),
  ));

  let actions = TinySet::from([
    ActionFlushBuffers {
      id: FlushBufferId::WorkflowActionId("action_id_1".to_string()),
      buffer_ids: BTreeSet::from(["existing_trigger_buffer_id".to_string()]),
      streaming: None,
    },
    ActionFlushBuffers {
      id: FlushBufferId::WorkflowActionId("action_id_2".to_string()),
      buffer_ids: BTreeSet::from(["existing_trigger_buffer_id".to_string()]),
      streaming: None,
    },
    ActionFlushBuffers {
      id: FlushBufferId::WorkflowActionId("action_id_3".to_string()),
      buffer_ids: BTreeSet::from(["existing_trigger_buffer_id".to_string()]),
      streaming: None,
    },
    ActionFlushBuffers {
      id: FlushBufferId::WorkflowActionId("action_id_4".to_string()),
      buffer_ids: BTreeSet::from(["non_existing_trigger_buffer_id".to_string()]),
      streaming: None,
    },
  ]);

  let result = resolver.process_flush_buffer_actions(
    actions.iter().map(Cow::Borrowed).collect(),
    "foo_session_id",
    &BTreeSet::from([PendingFlushBuffersAction {
      tracing_lease: false,
      id: FlushBufferId::WorkflowActionId("action_id_2".to_string()),
      request_trigger_uuid: Some("trigger".to_string()),
      session_id: "foo_session_id".to_string(),
      trigger_buffer_ids: TinySet::default(),
      streaming: None,
    }]),
    &[StreamingBuffersAction {
      group_expires_at_ms: None,
      tracing_lease: false,
      id: FlushBufferId::WorkflowActionId("action_id_3".to_string()),
      session_id: "foo_session_id".to_string(),
      source_trigger_buffer_ids: TinySet::from(["existing_trigger_buffer_id".into()]),
      destination_continuous_buffer_ids: TinySet::default(),
      max_logs_count: Some(10),
      logs_count: 0,
    }],
  );

  assert_eq!(
    FlushBuffersActionsProcessingResult {
      new_pending_actions_to_add: BTreeSet::from([PendingFlushBuffersAction {
        tracing_lease: false,
        id: FlushBufferId::WorkflowActionId("action_id_1".to_string()),
        request_trigger_uuid: Some("trigger".to_string()),
        session_id: "foo_session_id".to_string(),
        trigger_buffer_ids: TinySet::from(["existing_trigger_buffer_id".into(),]),
        streaming: None,
      }]),
      triggered_flush_buffers_action_ids: BTreeSet::from([
        Cow::Owned(FlushBufferId::WorkflowActionId("action_id_1".into())),
        Cow::Owned(FlushBufferId::WorkflowActionId("action_id_2".into())),
        Cow::Owned(FlushBufferId::WorkflowActionId("action_id_3".into())),
        Cow::Owned(FlushBufferId::WorkflowActionId("action_id_4".into())),
      ]),
      group_trigger_buffers: TinySet::default(),
      triggered_flushes_buffer_ids: TinySet::from(["existing_trigger_buffer_id".into()])
    },
    result
  );

  collector.assert_counter_eq(
    1,
    "test:flush_buffers_action_initiations_total",
    labels! { "result" => "success" },
  );
  collector.assert_counter_eq(
    1,
    "test:flush_buffers_action_initiations_total",
    labels! { "result" => "dismiss_already_uploading" },
  );
  collector.assert_counter_eq(
    1,
    "test:flush_buffers_action_initiations_total",
    labels! { "result" => "dismiss_already_streaming" },
  );
  collector.assert_counter_eq(
    1,
    "test:flush_buffers_action_initiations_total",
    labels! { "result" => "dismiss_other" },
  );
}

#[test]
fn process_flush_buffer_action_with_no_buffers() {
  let collector = Collector::default();

  let mut resolver = Resolver::new(&collector.scope("test"));
  resolver.update(ResolverConfig::new(
    TinySet::from(["existing_trigger_buffer_id".into()]),
    TinySet::from(["existing_continuous_buffer_id".into()]),
  ));

  let actions = TinySet::from([ActionFlushBuffers {
    id: FlushBufferId::WorkflowActionId("action_id".to_string()),
    buffer_ids: BTreeSet::new(),
    streaming: Some(crate::config::Streaming {
      destination_continuous_buffer_ids: BTreeSet::new(),
      max_logs_count: Some(10),
    }),
  }]);

  let result = resolver.process_flush_buffer_actions(
    actions.iter().map(Cow::Borrowed).collect(),
    "foo_session_id",
    &BTreeSet::default(),
    &[],
  );

  assert_eq!(
    FlushBuffersActionsProcessingResult {
      new_pending_actions_to_add: BTreeSet::from([PendingFlushBuffersAction {
        tracing_lease: false,
        id: FlushBufferId::WorkflowActionId("action_id".to_string()),
        request_trigger_uuid: Some("trigger".to_string()),
        session_id: "foo_session_id".to_string(),
        trigger_buffer_ids: TinySet::from(["existing_trigger_buffer_id".into(),]),
        streaming: Some(Streaming {
          destination_continuous_buffer_ids: TinySet::from(
            ["existing_continuous_buffer_id".into()]
          ),
          max_logs_count: Some(10),
        }),
      }]),
      triggered_flush_buffers_action_ids: BTreeSet::from([Cow::Owned(
        FlushBufferId::WorkflowActionId("action_id".into())
      )]),
      group_trigger_buffers: TinySet::default(),
      triggered_flushes_buffer_ids: TinySet::from(["existing_trigger_buffer_id".into(),])
    },
    result
  );
}

#[test]
fn process_streaming_buffers_actions() {
  let collector = Collector::default();

  let mut resolver = Resolver::new(&collector.scope("test"));
  resolver.update(ResolverConfig::new(
    TinySet::from(["existing_trigger_buffer_id".into()]),
    TinySet::from(["existing_continuous_buffer_id".into()]),
  ));

  let result = resolver.process_streaming_actions(
    vec![
      (
        StreamingBuffersAction {
          group_expires_at_ms: None,
          tracing_lease: false,
          id: FlushBufferId::WorkflowActionId("action_id_1".to_string()),
          session_id: "foo_session_id".to_string(),
          source_trigger_buffer_ids: TinySet::from(["existing_trigger_buffer_id".into()]),
          destination_continuous_buffer_ids: TinySet::from(["continuous_buffer_id".into()]),
          max_logs_count: Some(10),
          logs_count: 0,
        },
        true,
      ),
      (
        StreamingBuffersAction {
          group_expires_at_ms: None,
          tracing_lease: false,
          id: FlushBufferId::WorkflowActionId("action_id_2".to_string()),
          session_id: "foo_session_id".to_string(),
          source_trigger_buffer_ids: TinySet::from(["existing_trigger_buffer_id".into()]),
          destination_continuous_buffer_ids: TinySet::from(["continuous_buffer_id".into()]),
          max_logs_count: Some(10),
          logs_count: 10,
        },
        true,
      ),
    ],
    &TinySet::from(["existing_trigger_buffer_id".into()]),
    "foo_session_id",
  );

  assert_eq!(
    StreamingBuffersActionsProcessingResult {
      log_destination_buffer_ids: TinySet::from(["continuous_buffer_id".into()]),
      has_changed_streaming_actions: true,
      group_streams_changed: false,
      terminated_tracing_streaming_actions_count: 0,
      updated_streaming_actions: vec![StreamingBuffersAction {
        group_expires_at_ms: None,
        tracing_lease: false,
        id: FlushBufferId::WorkflowActionId("action_id_1".to_string()),
        session_id: "foo_session_id".to_string(),
        source_trigger_buffer_ids: TinySet::from(["existing_trigger_buffer_id".into()]),
        destination_continuous_buffer_ids: TinySet::from(["continuous_buffer_id".into()]),
        max_logs_count: Some(10),
        logs_count: 1,
      },],
    },
    result
  );

  collector.assert_counter_eq(
    1,
    "test:streaming_buffers_action_applications_total",
    labels! {},
  );
  collector.assert_counter_eq(
    1,
    "test:streaming_buffers_action_completions_total",
    labels! { "type" => "termination_criterion_met" },
  );
}

#[tokio::test]
async fn negotiator_upload_flow() {
  let setup = Setup::default();
  let mut negotiator = setup.make_negotiator(IntentResponse {
    uuid: "action_id".to_string(),
    decision: IntentDecision::UploadImmediately,
  });

  let pending_action = PendingFlushBuffersAction {
    tracing_lease: false,
    id: FlushBufferId::WorkflowActionId("action_id".to_string()),
    request_trigger_uuid: Some("trigger".to_string()),
    session_id: "session_id".to_string(),
    trigger_buffer_ids: TinySet::default(),
    streaming: None,
  };

  negotiator
    .input_tx
    .try_send(pending_action.clone())
    .unwrap();

  let intent_request = negotiator.intent_rx.recv().await.unwrap();
  assert_eq!(intent_request.session_id, pending_action.session_id);

  assert_matches!(
    negotiator.output_rx.recv().await.unwrap(),
    NegotiatorOutput::UploadApproved(action)
        if action == pending_action
  );

  setup.collector.assert_counter_eq(
    1,
    "test:logs_upload_intent_negotiation_initiations_total",
    labels! {},
  );
  setup.collector.assert_counter_eq(
    1,
    "test:logs_upload_intent_negotiation_completions_total",
    labels! { "result" => "upload" },
  );

  negotiator
    .input_tx
    .try_send(pending_action.clone())
    .unwrap();

  assert_matches!(
    negotiator.output_rx.recv().await.unwrap(),
    NegotiatorOutput::UploadApproved(action)
        if action == pending_action
  );

  setup.collector.assert_counter_eq(
    2,
    "test:logs_upload_intent_negotiation_initiations_total",
    labels! {},
  );
  setup.collector.assert_counter_eq(
    2,
    "test:logs_upload_intent_negotiation_completions_total",
    labels! { "result" => "upload" },
  );
}

#[tokio::test]
async fn negotiator_drop_flow() {
  let setup = Setup::default();
  let mut negotiator = setup.make_negotiator(IntentResponse {
    uuid: "action_id".to_string(),
    decision: IntentDecision::Drop,
  });

  let pending_action = PendingFlushBuffersAction {
    tracing_lease: false,
    id: FlushBufferId::WorkflowActionId("action_id".to_string()),
    request_trigger_uuid: Some("trigger".to_string()),
    session_id: "session_id".to_string(),
    trigger_buffer_ids: TinySet::default(),
    streaming: None,
  };

  negotiator
    .input_tx
    .try_send(pending_action.clone())
    .unwrap();

  assert_matches!(
    negotiator.output_rx.recv().await.unwrap(),
    NegotiatorOutput::UploadRejected(action)
        if action == pending_action
  );

  setup.collector.assert_counter_eq(
    1,
    "test:logs_upload_intent_negotiation_initiations_total",
    labels! {},
  );
  setup.collector.assert_counter_eq(
    1,
    "test:logs_upload_intent_negotiation_completions_total",
    labels! { "result" => "drop" },
  );

  negotiator
    .input_tx
    .try_send(pending_action.clone())
    .unwrap();

  assert_matches!(
    negotiator.output_rx.recv().await.unwrap(),
    NegotiatorOutput::UploadRejected(action)
        if action == pending_action
  );

  setup.collector.assert_counter_eq(
    2,
    "test:logs_upload_intent_negotiation_initiations_total",
    labels! {},
  );
  setup.collector.assert_counter_eq(
    1,
    "test:logs_upload_intent_negotiation_completions_total",
    labels! { "result" => "drop_already_rejected" },
  );
  setup.collector.assert_counter_eq(
    1,
    "test:logs_upload_intent_negotiation_completions_total",
    labels! { "result" => "drop" },
  );
}

#[tokio::test]
async fn record_group_requires_a_group_grant_and_does_not_cache_rejection() {
  let setup = Setup::default();
  let mut negotiator = setup.make_negotiator(IntentResponse {
    uuid: "group/action_id".to_string(),
    decision: IntentDecision::UploadImmediately,
  });

  for trigger_id in ["first-trigger", "next-trigger"] {
    let action = PendingFlushBuffersAction {
      tracing_lease: false,
      id: FlushBufferId::RecordGroup("group/action_id".to_string()),
      request_trigger_uuid: Some(trigger_id.to_string()),
      session_id: "session_id".to_string(),
      trigger_buffer_ids: TinySet::default(),
      streaming: None,
    };

    negotiator.input_tx.send(action.clone()).await.unwrap();
    let intent = tokio::time::timeout(Duration::from_secs(2), negotiator.intent_rx.recv())
      .await
      .expect("a new group trigger must negotiate again")
      .unwrap();
    assert_eq!(intent.intent_uuid, trigger_id);
    assert_matches!(
      negotiator.output_rx.recv().await.unwrap(),
      NegotiatorOutput::UploadRejected(rejected) if rejected == action
    );
  }
}
