// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::WorkflowsEngine;
use super::engine_test_helpers::{
  DebugStateType,
  Setup,
  assert_workflow_debug_state,
  make_runtime,
};
use crate::actions_flush_buffers::StreamingBuffersAction;
use crate::config::{Action, Config, FlushBufferId, WorkflowDebugMode, WorkflowsConfiguration};
use crate::engine::{ProcessLocalPendingFlushState, WorkflowsEngineConfig, WorkflowsEngineResult};
use crate::test::{MakeConfig, TestLog};
use crate::workflow::{
  CommandArtifactMetadata,
  CommandCancellationReason,
  Workflow,
  WorkflowCommandCompletionError,
  WorkflowCommandOutcome,
  WorkflowCommandRequest,
  WorkflowEvent,
  WorkflowTransitionDebugState,
};
use crate::{engine_assert_active_run_traversals, engine_assert_active_runs};
use assert_matches::assert_matches;
use base64::Engine as _;
use bd_api::TriggerUploadStreaming;
use bd_api::upload::IntentDecision;
use bd_client_stats_store::Collector;
use bd_client_stats_store::test::StatsHelper;
use bd_error_reporter::reporter::{Reporter, UnexpectedErrorHandler};
use bd_log_matcher::builder::{and, field_equals, log_type_equals, message_equals, or};
use bd_log_primitives::tiny_set::{TinyMap, TinySet};
use bd_log_primitives::{
  COMMAND_OUTCOME_MESSAGE,
  COMMAND_START_MESSAGE,
  DataValue,
  FieldsRef,
  LOG_FIELD_NAME_DURATION_MS,
  LOG_FIELD_NAME_SPAN_ID,
  LOG_FIELD_NAME_SPAN_NAME,
  LOG_FIELD_NAME_SPAN_TYPE,
  Log,
  LogFields,
  LogMessage,
  SPAN_NAME_DEVICE_COMMAND,
  SPAN_TYPE_END,
  SPAN_TYPE_START,
  log_level,
};
use bd_proto::protos::client::api::sankey_path_upload_request::Node;
use bd_proto::protos::client::api::{
  SankeyIntentRequest,
  SankeyPathUploadRequest,
  log_upload_intent_request,
};
use bd_proto::protos::log_matcher::log_matcher::LogMatcher;
use bd_proto::protos::log_matcher::log_matcher::log_matcher::{
  BaseLogMatcher,
  Matcher,
  base_log_matcher,
};
use bd_proto::protos::logging::payload::LogType;
use bd_proto::protos::value_matcher::value_matcher::json_path_value_match::{
  KeyOrIndex,
  key_or_index,
};
use bd_proto::protos::value_matcher::value_matcher::{
  JsonPathValueMatch,
  Operator,
  StringValueMatch,
  string_value_match,
};
use bd_proto::protos::workflow::workflow::workflow::rule::Rule_type;
use bd_proto::protos::workflow::workflow::workflow::{MatchRunCommand, Rule};
use bd_proto::protos::workflow::workflow_command::{
  WorkflowCommandSelector,
  workflow_command_selector,
};
use bd_runtime::runtime::FeatureFlag;
use bd_runtime::runtime::workflows::JsonPathStringMatchingEnabled;
use bd_state::StateChange;
use bd_stats_common::{NameType, labels};
use bd_test_helpers::runtime::{ValueKind, make_update};
use bd_test_helpers::sankey_value;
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
  make_emit_sankey_action,
  make_flush_buffers_action,
  make_generate_log_action_proto,
  make_on_new_session_rule,
  make_save_field_extraction,
  make_save_timestamp_extraction,
  make_start_tracing_action,
  metric_tag,
  metric_value,
  state,
};
use bd_time::TimeDurationExt;
use bd_workflow_stats::workflow::WorkflowDebugTransitionType;
use itertools::Itertools;
use pretty_assertions::assert_eq;
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use std::vec;
use time::OffsetDateTime;
use time::ext::NumericalDuration;
use time::macros::datetime;

#[tokio::test]
async fn export_browser_configuration_replacement_fixture() {
  use bd_proto::protos::workflow::workflow as workflow_proto;
  use protobuf::Message as _;
  use serde_json::json;

  let terminal = state("end");
  let waiting = state("waiting").declare_transition(&terminal, rule!(message_equals("finish")));
  let initial = state("start").declare_transition(&waiting, rule!(message_equals("hit"); times 2));
  let changed =
    state("start").declare_transition(&waiting, rule!(message_equals("new-hit"); times 2));
  let original_proto =
    WorkflowBuilder::new("replacement", &[&initial, &waiting, &terminal]).build();
  let changed_proto = WorkflowBuilder::new("replacement", &[&changed, &waiting, &terminal]).build();
  let original_config = Config::new(original_proto.clone(), WorkflowDebugMode::None).unwrap();
  let changed_config = Config::new(changed_proto.clone(), WorkflowDebugMode::None).unwrap();
  let encode = |proto| {
    base64::engine::general_purpose::STANDARD.encode(
      workflow_proto::WorkflowsConfiguration {
        workflows: vec![proto],
        ..Default::default()
      }
      .write_to_bytes()
      .unwrap(),
    )
  };
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![original_config.clone()],
    ))
    .await;
  let mut steps = Vec::new();
  macro_rules! record {
    ($op:expr, $expected:expr) => {{
      let runs: Vec<_> = engine
        .state
        .workflows
        .first()
        .map(|workflow| {
          workflow
            .runs()
            .iter()
            .map(|run| {
              run
                .traversals
                .iter()
                .map(|traversal| {
                  json!({
                    "state": engine.configs[0].inner().states()[traversal.state_index].id(),
                    "counts": traversal.matched_logs_counts,
                  })
                })
                .collect::<Vec<_>>()
            })
            .collect()
        })
        .unwrap_or_default();
      assert_eq!(runs, $expected);
      steps.push(json!({ "operation": $op, "runs": runs }));
    }};
  }

  engine.process_log(TestLog::new("hit"));
  record!("log:hit", vec![vec![json!({"state":"start","counts":[1]})]]);
  engine.update(WorkflowsEngineConfig::new_with_workflow_configurations(
    vec![original_config.clone()],
  ));
  record!(
    "config:original",
    vec![vec![json!({"state":"start","counts":[1]})]]
  );
  engine.process_log(TestLog::new("hit"));
  record!(
    "log:hit",
    vec![
      vec![json!({"state":"start","counts":[0]})],
      vec![json!({"state":"waiting","counts":[0]})]
    ]
  );
  engine.update(WorkflowsEngineConfig::new_with_workflow_configurations(
    vec![changed_config.clone()],
  ));
  record!("config:changed", Vec::<Vec<serde_json::Value>>::new());
  engine.process_log(TestLog::new("hit"));
  record!("log:hit", vec![vec![json!({"state":"start","counts":[0]})]]);
  engine.process_log(TestLog::new("new-hit"));
  record!(
    "log:new-hit",
    vec![vec![json!({"state":"start","counts":[1]})]]
  );
  engine.process_log(TestLog::new("new-hit"));
  record!(
    "log:new-hit",
    vec![
      vec![json!({"state":"start","counts":[0]})],
      vec![json!({"state":"waiting","counts":[0]})]
    ]
  );
  engine.update(WorkflowsEngineConfig::new_with_workflow_configurations(
    vec![],
  ));
  record!("config:empty", Vec::<Vec<serde_json::Value>>::new());
  engine.update(WorkflowsEngineConfig::new_with_workflow_configurations(
    vec![original_config],
  ));
  record!("config:original", Vec::<Vec<serde_json::Value>>::new());

  if let Ok(path) = std::env::var("BROWSER_CONFIG_REPLACEMENT_FIXTURE_OUT") {
    std::fs::write(
      path,
      serde_json::to_vec_pretty(&json!({
        "source": "bd-workflows/src/engine_test.rs::export_browser_configuration_replacement_fixture",
        "originalWorkflowBytesBase64": encode(original_proto),
        "changedWorkflowBytesBase64": encode(changed_proto),
        "steps": steps,
      }))
      .unwrap(),
    )
    .unwrap();
  }
}

#[tokio::test]
async fn export_browser_sibling_configuration_replacement_fixture() {
  use bd_proto::protos::workflow::workflow as workflow_proto;
  use protobuf::Message as _;
  use serde_json::json;

  let terminal = state("end");
  let a_waiting = state("waiting").declare_transition(&terminal, rule!(message_equals("a-end")));
  let a_start =
    state("start").declare_transition(&a_waiting, rule!(message_equals("a-start"); times 2));
  let a_changed =
    state("start").declare_transition(&a_waiting, rule!(message_equals("a-new"); times 2));
  let b_waiting = state("waiting").declare_transition(&terminal, rule!(message_equals("b-end")));
  let b_start =
    state("start").declare_transition(&b_waiting, rule!(message_equals("b-start"); times 2));
  let original_a = WorkflowBuilder::new("a", &[&a_start, &a_waiting, &terminal]).build();
  let changed_a = WorkflowBuilder::new("a", &[&a_changed, &a_waiting, &terminal]).build();
  let sibling = WorkflowBuilder::new("b", &[&b_start, &b_waiting, &terminal]).build();
  let encode = |workflows| {
    base64::engine::general_purpose::STANDARD.encode(
      workflow_proto::WorkflowsConfiguration {
        workflows,
        ..Default::default()
      }
      .write_to_bytes()
      .unwrap(),
    )
  };
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![
        Config::new(original_a.clone(), WorkflowDebugMode::None).unwrap(),
        Config::new(sibling.clone(), WorkflowDebugMode::None).unwrap(),
      ],
    ))
    .await;
  let mut steps = Vec::new();
  macro_rules! record {
    ($operation:expr) => {{
      let workflows = engine
        .configs
        .iter()
        .zip(&engine.state.workflows)
        .map(|(config, workflow)| {
          let runs: Vec<Vec<serde_json::Value>> = workflow
            .runs()
            .iter()
            .map(|run| {
              run.traversals
                .iter()
                .map(|traversal| {
                  json!({
                    "state": config.inner().states()[traversal.state_index].id(),
                    "counts": traversal.matched_logs_counts,
                  })
                })
                .collect()
            })
            .collect();
          json!({ "id": config.inner().id(), "runs": runs })
        })
        .collect::<Vec<_>>();
      steps.push(json!({ "operation": $operation, "workflows": workflows }));
    }};
  }

  engine.process_log(TestLog::new("b-start"));
  record!("log:b-start");
  engine.process_log(TestLog::new("a-start"));
  record!("log:a-start");
  engine.update(WorkflowsEngineConfig::new_with_workflow_configurations(
    vec![
      Config::new(changed_a.clone(), WorkflowDebugMode::None).unwrap(),
      Config::new(sibling.clone(), WorkflowDebugMode::None).unwrap(),
    ],
  ));
  record!("config:changed");
  engine.process_log(TestLog::new("b-start"));
  record!("log:b-start");
  engine.process_log(TestLog::new("a-start"));
  record!("log:a-start");
  engine.process_log(TestLog::new("a-new"));
  record!("log:a-new");
  engine.process_log(TestLog::new("b-end"));
  record!("log:b-end");
  engine.process_log(TestLog::new("a-new"));
  record!("log:a-new");
  engine.process_log(TestLog::new("a-end"));
  record!("log:a-end");

  let changed = &steps[2]["workflows"];
  let changed_a_runs = changed
    .as_array()
    .unwrap()
    .iter()
    .find(|workflow| workflow["id"] == "a")
    .unwrap();
  let sibling_runs = changed
    .as_array()
    .unwrap()
    .iter()
    .find(|workflow| workflow["id"] == "b")
    .unwrap();
  assert_eq!(changed_a_runs["runs"], json!([]));
  assert_eq!(sibling_runs["runs"][1][0]["counts"], json!([1]));
  if let Ok(path) = std::env::var("BROWSER_SIBLING_REPLACEMENT_FIXTURE_OUT") {
    std::fs::write(
      path,
      serde_json::to_vec_pretty(&json!({
        "source": "bd-workflows/src/engine_test.rs::export_browser_sibling_configuration_replacement_fixture",
        "originalWorkflowBytesBase64": encode(vec![original_a, sibling.clone()]),
        "changedWorkflowBytesBase64": encode(vec![changed_a, sibling]),
        "steps": steps,
      }))
      .unwrap(),
    )
    .unwrap();
  }
}

pub(super) fn workflow_command_rule() -> Rule {
  Rule {
    rule_type: Some(Rule_type::MatchRunCommand(MatchRunCommand {
      command_selector: Some(WorkflowCommandSelector {
        command_selector: Some(
          workflow_command_selector::Command_selector::RegisteredCommand(
            workflow_command_selector::RegisteredCommand {
              registered_command_id: "command".to_string(),
              ..Default::default()
            },
          ),
        ),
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

#[tokio::test]
async fn export_browser_command_chain_fixture() {
  use bd_proto::protos::workflow::workflow as workflow_proto;
  use protobuf::Message as _;
  use serde_json::json;

  let terminal = state("terminal");
  let after_command = state("after_command").declare_transition_with_actions(
    &terminal,
    rule!(message_equals("follow_up")),
    &[make_emit_counter_action(
      "follow_up",
      metric_value(1),
      vec![],
    )],
  );
  let command = state("command").declare_transition_with_actions(
    &after_command,
    workflow_command_rule(),
    &[make_emit_counter_action(
      "completed",
      metric_value(1),
      vec![],
    )],
  );
  let start = state("start").declare_transition(&command, rule!(message_equals("begin")));
  let proto = WorkflowBuilder::new(
    "native-command-chain",
    &[&start, &command, &after_command, &terminal],
  )
  .build();
  let config = Config::new(proto.clone(), WorkflowDebugMode::None).unwrap();
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![config],
    ))
    .await;
  let start_time = datetime!(2026-01-01 00:00 UTC);
  macro_rules! runs {
    () => {{
      let runs: Vec<Vec<String>> = engine
        .state
        .workflows
        .first()
        .map(|workflow| {
          workflow
            .runs()
            .iter()
            .map(|run| {
              run
                .traversals
                .iter()
                .map(|traversal| {
                  engine.configs[0].inner().states()[traversal.state_index]
                    .id()
                    .to_string()
                })
                .collect()
            })
            .collect()
        })
        .unwrap_or_default();
      runs
    }};
  }
  let mut steps = Vec::new();

  engine.process_log(timed_command_log("begin", start_time));
  steps.push(json!({"kind":"log", "message":"begin", "offsetMs":0, "runs":runs!(), "actions":[]}));
  let request = engine
    .process_log(timed_command_log("execute", start_time + 1.milliseconds()))
    .workflow_commands_to_start
    .pop()
    .unwrap();
  steps.push(json!({"kind":"log", "message":"execute", "offsetMs":1, "runs":runs!(), "actions":["runCommand"]}));
  engine.process_log(timed_command_log(
    "follow_up",
    start_time + 2.milliseconds(),
  ));
  steps
    .push(json!({"kind":"log", "message":"follow_up", "offsetMs":2, "runs":runs!(), "actions":[]}));

  let outcome = engine
    .complete_workflow_command(
      &request.completion_token(),
      WorkflowCommandOutcome::Succeeded {
        message: Some("accepted".to_string()),
        fields: LogFields::default(),
      },
      start_time + 3.milliseconds(),
    )
    .unwrap();
  engine.engine.process_event(
    WorkflowEvent::CommandCompletion {
      log: &outcome.log,
      token: &outcome.token,
    },
    &TinySet::default(),
    &bd_state::InMemoryStateReader::default(),
    start_time + 3.milliseconds(),
  );
  setup
    .collector
    .assert_workflow_counter_eq(1, "completed", labels! {});
  steps.push(json!({"kind":"completion", "message":"accepted", "offsetMs":3, "runs":runs!(), "actions":["metric:completed:1"]}));
  engine.process_log(timed_command_log(
    "follow_up",
    start_time + 4.milliseconds(),
  ));
  setup
    .collector
    .assert_workflow_counter_eq(1, "follow_up", labels! {});
  steps.push(json!({"kind":"log", "message":"follow_up", "offsetMs":4, "runs":runs!(), "actions":["metric:follow_up:1"]}));

  engine.process_log(timed_command_log("begin", start_time + 5.milliseconds()));
  steps.push(json!({"kind":"log", "message":"begin", "offsetMs":5, "runs":runs!(), "actions":[]}));
  let blocked = engine.process_log(timed_command_log("execute", start_time + 6.milliseconds()));
  assert_eq!(
    blocked.workflow_commands_to_start,
    [] as [WorkflowCommandRequest; 0]
  );
  steps
    .push(json!({"kind":"log", "message":"execute", "offsetMs":6, "runs":runs!(), "actions":[]}));
  let next_request = engine
    .process_log(timed_command_log(
      "execute",
      start_time + 60.seconds() + 2.milliseconds(),
    ))
    .workflow_commands_to_start
    .pop()
    .unwrap();
  steps.push(json!({"kind":"log", "message":"execute", "offsetMs":60002, "runs":runs!(), "actions":["runCommand"]}));
  engine
    .complete_workflow_command(
      &next_request.completion_token(),
      WorkflowCommandOutcome::Cancelled {
        reason: CommandCancellationReason::SessionChanged,
      },
      start_time + 60.seconds() + 3.milliseconds(),
    )
    .unwrap();
  steps.push(json!({"kind":"cancelled", "message":"Command canceled", "offsetMs":60003, "runs":runs!(), "actions":[]}));
  let blocked = engine.process_log(timed_command_log(
    "execute",
    start_time + 60.seconds() + 4.milliseconds(),
  ));
  assert_eq!(
    blocked.workflow_commands_to_start,
    [] as [WorkflowCommandRequest; 0]
  );
  steps.push(
    json!({"kind":"log", "message":"execute", "offsetMs":60004, "runs":runs!(), "actions":[]}),
  );

  if let Ok(path) = std::env::var("BROWSER_COMMAND_CHAIN_FIXTURE_OUT") {
    let wire = workflow_proto::WorkflowsConfiguration {
      workflows: vec![proto],
      ..Default::default()
    };
    std::fs::write(
      path,
      serde_json::to_vec_pretty(&json!({
        "source": "bd-workflows/src/engine_test.rs::export_browser_command_chain_fixture",
        "workflowBytesBase64": base64::engine::general_purpose::STANDARD.encode(wire.write_to_bytes().unwrap()),
        "startTimeMs": start_time.unix_timestamp() * 1000,
        "steps": steps,
      }))
      .unwrap(),
    )
    .unwrap();
  }
}

#[test]
fn workflow_command_rule_requires_a_selector_variant() {
  let terminal = state("terminal");
  let mut command_rule = workflow_command_rule();
  let Some(Rule_type::MatchRunCommand(command_rule_config)) = &mut command_rule.rule_type else {
    panic!("expected command matcher");
  };
  command_rule_config.command_selector = Some(WorkflowCommandSelector::default()).into();
  let command = state("command").declare_transition(&terminal, command_rule);
  let config = WorkflowBuilder::new("workflow", &[&command, &terminal]).build();

  assert_eq!(
    "invalid workflow command matcher configuration: missing command selector",
    Config::new(config, WorkflowDebugMode::None)
      .unwrap_err()
      .to_string()
  );
}

pub(super) fn timed_command_log(message: &str, now: OffsetDateTime) -> TestLog {
  TestLog::new(message).with_now(now).with_occurred_at(now)
}

fn message_matcher(message: &str) -> LogMatcher {
  LogMatcher {
    matcher: Some(Matcher::BaseMatcher(BaseLogMatcher {
      match_type: Some(base_log_matcher::Match_type::MessageMatch(
        base_log_matcher::MessageMatch {
          string_value_match: protobuf::MessageField::from_option(Some(StringValueMatch {
            operator: Operator::OPERATOR_EQUALS.into(),
            string_value_match_type: Some(string_value_match::String_value_match_type::MatchValue(
              message.to_string(),
            )),
            ..Default::default()
          })),
          ..Default::default()
        },
      )),
      ..Default::default()
    })),
    ..Default::default()
  }
}

#[tokio::test]
async fn workflow_command_waits_for_its_terminal_outcome() {
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_command_rule());
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));
  let observer_terminal = state("observer_terminal");
  let observed =
    state("observed").declare_transition(&observer_terminal, rule!(message_equals("never")));
  let observer =
    state("observer").declare_transition(&observed, rule!(message_equals(COMMAND_OUTCOME_MESSAGE)));
  let observer_start =
    state("observer_start").declare_transition(&observer, rule!(message_equals("start")));

  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![
        WorkflowBuilder::new("workflow", &[&start, &command, &terminal]).make_config(),
        WorkflowBuilder::new(
          "observer",
          &[&observer_start, &observer, &observed, &observer_terminal],
        )
        .make_config(),
      ],
    ))
    .await;

  engine.process_log(TestLog::new("start"));
  let result = engine.process_log(TestLog::new("execute"));
  assert_eq!(1, result.workflow_commands_to_start.len());
  let token = result.workflow_commands_to_start[0].completion_token();
  let start_log = result.workflow_commands_to_start[0].start_log();
  assert_eq!(start_log.log_type, LogType::SPAN);
  assert_eq!(
    start_log
      .fields
      .get(LOG_FIELD_NAME_SPAN_ID)
      .unwrap()
      .as_str(),
    Some(token.0.as_str())
  );
  let buffer_ids = TinySet::default();
  let result = engine.engine.process_event(
    WorkflowEvent::CommandStart(&start_log),
    &buffer_ids,
    &bd_state::InMemoryStateReader::default(),
    start_log.occurred_at,
  );
  assert_eq!(
    result.workflow_commands_to_start,
    [] as [WorkflowCommandRequest; 0]
  );
  assert!(
    engine
      .engine
      .pending_workflow_command_index
      .contains_key(&token.0)
  );

  assert_eq!(
    engine
      .process_log(TestLog::new("another event"))
      .workflow_commands_to_start,
    [] as [WorkflowCommandRequest; 0]
  );
  assert!(
    engine
      .engine
      .pending_workflow_command_index
      .contains_key(&token.0)
  );
  assert!(matches!(
    engine.complete_workflow_command(
      &crate::workflow::WorkflowCommandCompletionToken("unknown".to_string()),
      WorkflowCommandOutcome::Succeeded {
        message: None,
        fields: LogFields::default(),
      },
      OffsetDateTime::now_utc(),
    ),
    Err(WorkflowCommandCompletionError::UnknownToken)
  ));

  let artifact_id = uuid::Uuid::new_v4();
  let outcome_log = engine
    .complete_workflow_command(
      &token,
      WorkflowCommandOutcome::SucceededWithAttachment {
        message: Some("done".to_string()),
        fields: [
          ("_command_artifact_id".into(), "spoofed".into()),
          ("_command_artifact_content_type".into(), "spoofed".into()),
          ("_command_artifact_size_bytes".into(), DataValue::U64(999)),
        ]
        .into(),
        artifact_id,
        artifact_metadata: CommandArtifactMetadata {
          content_type: "image/jpeg".to_string(),
          size_bytes: 123,
        },
      },
      OffsetDateTime::now_utc(),
    )
    .unwrap();
  let attachment = outcome_log.log.command_attachment.as_ref().unwrap();
  assert_eq!(outcome_log.log.log_type, LogType::SPAN);
  assert_eq!(
    outcome_log.log.fields.get(LOG_FIELD_NAME_SPAN_ID),
    start_log.fields.get(LOG_FIELD_NAME_SPAN_ID)
  );
  assert_eq!(
    outcome_log
      .log
      .fields
      .get(LOG_FIELD_NAME_SPAN_TYPE)
      .unwrap()
      .as_str(),
    Some(SPAN_TYPE_END)
  );
  assert_eq!(attachment.artifact_id, artifact_id.to_string());
  assert_eq!(attachment.content_type, "image/jpeg");
  assert_eq!(attachment.size_bytes, 123);
  assert!(matches!(
    engine.complete_workflow_command(
      &token,
      WorkflowCommandOutcome::Succeeded {
        message: None,
        fields: LogFields::default(),
      },
      OffsetDateTime::now_utc(),
    ),
    Err(WorkflowCommandCompletionError::AlreadyCompleted)
  ));

  assert!(
    !outcome_log
      .log
      .fields
      .contains_key("_workflow_command_token")
  );
  assert!(
    !outcome_log
      .log
      .fields
      .contains_key("_workflow_command_outcome")
  );

  let empty_buffer_ids = TinySet::default();
  engine.engine.process_event(
    WorkflowEvent::CommandCompletion {
      log: &outcome_log.log,
      token: &crate::workflow::WorkflowCommandCompletionToken("wrong".to_string()),
    },
    &empty_buffer_ids,
    &bd_state::InMemoryStateReader::default(),
    outcome_log.log.occurred_at,
  );
  engine_assert_active_runs!(engine; 1; "observer_start", "observed");
  engine.engine.process_event(
    WorkflowEvent::CommandCompletion {
      log: &outcome_log.log,
      token: &outcome_log.token,
    },
    &empty_buffer_ids,
    &bd_state::InMemoryStateReader::default(),
    outcome_log.log.occurred_at,
  );
  assert!(
    !engine
      .engine
      .pending_workflow_command_index
      .contains_key(&token.0)
  );
  engine_assert_active_runs!(engine; 0; "start");
}

#[tokio::test]
async fn workflow_command_start_matches_logs_and_metrics_without_dispatching_commands() {
  let a_terminal = state("a_terminal");
  let a_command = state("a_command").declare_transition(&a_terminal, workflow_command_rule());
  let a_start = state("a_start").declare_transition(&a_command, rule!(message_equals("start a")));
  let b_terminal = state("b_terminal");
  let b_command = state("b_command").declare_transition(&b_terminal, workflow_command_rule());
  let b_start = state("b_start").declare_transition(&b_command, rule!(message_equals("start b")));
  let observer_terminal = state("observer_terminal");
  let observed =
    state("observed").declare_transition(&observer_terminal, rule!(message_equals("never")));
  let observer_start = state("observer_start").declare_transition_with_actions(
    &observed,
    rule!(and(vec![
      log_type_equals(LogType::SPAN),
      message_equals(COMMAND_START_MESSAGE),
      field_equals(LOG_FIELD_NAME_SPAN_NAME, SPAN_NAME_DEVICE_COMMAND),
      field_equals(LOG_FIELD_NAME_SPAN_TYPE, SPAN_TYPE_START),
    ])),
    &[make_emit_counter_action(
      "command_start_observed",
      metric_value(1),
      vec![
        extract_metric_tag(LOG_FIELD_NAME_SPAN_ID, "span_id"),
        extract_metric_tag(LOG_FIELD_NAME_SPAN_NAME, "span_name"),
        extract_metric_tag(LOG_FIELD_NAME_SPAN_TYPE, "span_type"),
        extract_metric_tag("log_level", "level"),
        extract_metric_tag("log_type", "type"),
        extract_log_body_tag(),
      ],
    )],
  );
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![
        WorkflowBuilder::new("a", &[&a_start, &a_command, &a_terminal]).make_config(),
        WorkflowBuilder::new("b", &[&b_start, &b_command, &b_terminal]).make_config(),
        WorkflowBuilder::new(
          "observer",
          &[&observer_start, &observed, &observer_terminal],
        )
        .make_config(),
      ],
    ))
    .await;
  engine.process_log(TestLog::new("start a"));
  let request = engine
    .process_log(TestLog::new("execute a"))
    .workflow_commands_to_start
    .pop()
    .unwrap();
  engine.process_log(TestLog::new("start b"));
  let start_log = request.start_log();
  let token = request.completion_token();
  let buffer_ids = TinySet::default();
  let result = engine.engine.process_event(
    WorkflowEvent::CommandStart(&start_log),
    &buffer_ids,
    &bd_state::InMemoryStateReader::default(),
    start_log.occurred_at,
  );
  assert_eq!(
    result.workflow_commands_to_start,
    [] as [WorkflowCommandRequest; 0]
  );
  assert!(engine.pending_workflow_command_index.contains_key(&token.0));
  engine_assert_active_runs!(engine; 2; "observed");
  setup.collector.assert_workflow_counter_eq(
    1,
    "command_start_observed",
    labels! {
      "span_id" => token.0.as_str(),
      "span_name" => SPAN_NAME_DEVICE_COMMAND,
      "span_type" => SPAN_TYPE_START,
      "level" => log_level::INFO.to_string().as_str(),
      "type" => (LogType::SPAN as u32).to_string().as_str(),
      "__log_body__" => COMMAND_START_MESSAGE,
    },
  );
  assert_eq!(
    engine
      .process_log(TestLog::new("execute b"))
      .workflow_commands_to_start
      .len(),
    1
  );
}

#[tokio::test]
async fn state_change_command_uses_the_active_session() {
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_command_rule());
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![WorkflowBuilder::new("workflow", &[&command, &terminal]).make_config()],
    ))
    .await;
  let state_change = StateChange::inserted(
    bd_state::Scope::System,
    "key",
    bd_state::string_value("value"),
    OffsetDateTime::now_utc(),
  );
  let fields = LogFields::default();
  let empty_buffer_ids = TinySet::default();
  let result = engine.engine.process_event(
    WorkflowEvent::StateChange(
      &state_change,
      FieldsRef::new(&fields, &fields),
      "state-change-session",
    ),
    &empty_buffer_ids,
    &bd_state::InMemoryStateReader::default(),
    state_change.timestamp,
  );

  assert_eq!(1, result.workflow_commands_to_start.len());
  assert_eq!(
    "state-change-session",
    result.workflow_commands_to_start[0].session_id
  );
}

#[tokio::test]
async fn state_change_preserves_session_start_for_the_first_log() {
  let c = state("C");
  let b = state("B").declare_transition(&c, rule!(message_equals("never")));
  let a = state("A").declare_transition(&b, make_on_new_session_rule());
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![WorkflowBuilder::new("workflow", &[&a, &b, &c]).make_config()],
    ))
    .await;
  let state_change = StateChange::inserted(
    bd_state::Scope::System,
    "key",
    bd_state::string_value("value"),
    OffsetDateTime::now_utc(),
  );
  let fields = LogFields::default();
  engine.engine.process_event(
    WorkflowEvent::StateChange(
      &state_change,
      FieldsRef::new(&fields, &fields),
      "state-change-session",
    ),
    &TinySet::default(),
    &bd_state::InMemoryStateReader::default(),
    state_change.timestamp,
  );

  engine.process_log(TestLog::new("first log").with_session("state-change-session"));

  engine_assert_active_runs!(engine; 0; "A", "B");
}

#[tokio::test]
async fn workflow_command_rejected_outcome_does_not_trigger_expired_timeout() {
  let terminal = state("terminal");
  let timeout = state("timeout");
  let mut command_rule = workflow_command_rule();
  let Some(Rule_type::MatchRunCommand(command_rule_config)) = &mut command_rule.rule_type else {
    panic!("expected command matcher");
  };
  command_rule_config.outcome_log_matcher = Some(message_matcher("accepted")).into();
  let command = state("command")
    .declare_transition(&terminal, command_rule)
    .with_timeout(&timeout, 1.seconds(), &[]);
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));

  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![
        WorkflowBuilder::new("workflow", &[&start, &command, &terminal, &timeout]).make_config(),
      ],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  engine.process_log(timed_command_log("start", started_at));
  let request = engine
    .process_log(timed_command_log("execute", started_at))
    .workflow_commands_to_start
    .pop()
    .unwrap();
  let completed_at = started_at + 1.seconds();
  let outcome = engine
    .complete_workflow_command(
      &request.completion_token(),
      WorkflowCommandOutcome::Succeeded {
        message: Some("rejected".to_string()),
        fields: LogFields::default(),
      },
      completed_at,
    )
    .unwrap();

  engine.engine.process_event(
    WorkflowEvent::CommandCompletion {
      log: &outcome.log,
      token: &outcome.token,
    },
    &TinySet::default(),
    &bd_state::InMemoryStateReader::default(),
    completed_at,
  );

  engine_assert_active_runs!(engine; 0; "start");
}

#[tokio::test]
async fn workflow_command_blocks_other_transitions_until_completion() {
  let terminal = state("terminal");
  let bypass = state("bypass").declare_transition(&terminal, rule!(message_equals("never")));
  let command = state("command")
    .declare_transition(&terminal, workflow_command_rule())
    .declare_transition(&bypass, rule!(message_equals("another event")))
    .declare_transition(&bypass, rule!(message_equals(COMMAND_OUTCOME_MESSAGE)));
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![WorkflowBuilder::new("workflow", &[&start, &command, &bypass, &terminal]).make_config()],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  engine.process_log(timed_command_log("start", started_at));
  let request = engine
    .process_log(timed_command_log("execute", started_at))
    .workflow_commands_to_start
    .pop()
    .unwrap();

  engine.process_log(timed_command_log("another event", started_at));
  engine_assert_active_runs!(engine; 0; "start", "command");

  let outcome = engine
    .complete_workflow_command(
      &request.completion_token(),
      WorkflowCommandOutcome::Succeeded {
        message: None,
        fields: LogFields::default(),
      },
      started_at,
    )
    .unwrap();
  engine.engine.process_event(
    WorkflowEvent::CommandCompletion {
      log: &outcome.log,
      token: &outcome.token,
    },
    &TinySet::default(),
    &bd_state::InMemoryStateReader::default(),
    started_at,
  );
  engine_assert_active_runs!(engine; 0; "start");
}

#[tokio::test]
async fn debug_only_workflow_command_does_not_become_pending() {
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_command_rule());
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![
        WorkflowBuilder::new("workflow", &[&start, &command, &terminal])
          .make_config_with_debug_mode(WorkflowDebugMode::DebugOnly),
      ],
    ))
    .await;

  engine.process_log(TestLog::new("start"));
  let result = engine.process_log(TestLog::new("execute"));

  assert_eq!(
    result.workflow_commands_to_start,
    [] as [WorkflowCommandRequest; 0]
  );
  assert!(engine.engine.pending_workflow_command_index.is_empty());
  engine_assert_active_runs!(engine; 0; "start", "command");
}

#[tokio::test]
async fn workflow_command_interval_applies_to_successive_runs() {
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_command_rule());
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![WorkflowBuilder::new("workflow", &[&start, &command, &terminal]).make_config()],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  let empty_buffer_ids = TinySet::default();
  engine.process_log(timed_command_log("start", started_at));
  let mut request = engine
    .process_log(timed_command_log("execute", started_at))
    .workflow_commands_to_start
    .pop()
    .unwrap();

  for started_seconds in [0, 60] {
    let command_at = started_at + started_seconds.seconds();
    let outcome = engine
      .complete_workflow_command(
        &request.completion_token(),
        WorkflowCommandOutcome::Succeeded {
          message: None,
          fields: LogFields::default(),
        },
        command_at,
      )
      .unwrap();
    engine.engine.process_event(
      WorkflowEvent::CommandCompletion {
        log: &outcome.log,
        token: &outcome.token,
      },
      &empty_buffer_ids,
      &bd_state::InMemoryStateReader::default(),
      command_at,
    );
    engine_assert_active_runs!(engine; 0; "start");

    let before_next_start = command_at + 60.seconds() - time::Duration::NANOSECOND;
    engine.process_log(timed_command_log("start", before_next_start));
    assert_eq!(
      engine
        .process_log(timed_command_log("execute", before_next_start))
        .workflow_commands_to_start,
      [] as [WorkflowCommandRequest; 0]
    );
    engine_assert_active_runs!(engine; 0; "start", "command");
    let at_next_start = command_at + 60.seconds();
    let mut requests = engine
      .process_log(timed_command_log("execute", at_next_start))
      .workflow_commands_to_start;
    assert_eq!(1, requests.len());
    request = requests.pop().unwrap();
  }
}

#[tokio::test]
async fn workflow_command_interval_survives_restart() {
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_command_rule());
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));
  let workflows =
    vec![WorkflowBuilder::new("workflow", &[&start, &command, &terminal]).make_config()];
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows.clone(),
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  engine.process_log(timed_command_log("start", started_at));
  let request = engine
    .process_log(timed_command_log("execute", started_at))
    .workflow_commands_to_start
    .pop()
    .unwrap();
  let outcome = engine
    .complete_workflow_command(
      &request.completion_token(),
      WorkflowCommandOutcome::Succeeded {
        message: None,
        fields: LogFields::default(),
      },
      started_at,
    )
    .unwrap();
  engine.engine.process_event(
    WorkflowEvent::CommandCompletion {
      log: &outcome.log,
      token: &outcome.token,
    },
    &TinySet::default(),
    &bd_state::InMemoryStateReader::default(),
    started_at,
  );
  engine.maybe_persist(true).await;

  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;
  let before_interval = started_at + 60.seconds() - time::Duration::NANOSECOND;
  engine.process_log(timed_command_log("start", before_interval));
  assert_eq!(
    engine
      .process_log(timed_command_log("execute", before_interval))
      .workflow_commands_to_start,
    [] as [WorkflowCommandRequest; 0]
  );
  assert_eq!(
    1,
    engine
      .process_log(timed_command_log("execute", started_at + 60.seconds()))
      .workflow_commands_to_start
      .len()
  );
}

#[tokio::test]
async fn workflow_command_interval_respects_nanoseconds() {
  let mut command_rule = workflow_command_rule();
  let Some(Rule_type::MatchRunCommand(command_rule_config)) = &mut command_rule.rule_type else {
    panic!("expected command matcher");
  };
  command_rule_config.minimum_execution_interval =
    Some(protobuf::well_known_types::duration::Duration {
      nanos: 500,
      ..Default::default()
    })
    .into();
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, command_rule);
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![WorkflowBuilder::new("workflow", &[&start, &command, &terminal]).make_config()],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  engine.process_log(timed_command_log("start", started_at));
  let request = engine
    .process_log(timed_command_log("execute", started_at))
    .workflow_commands_to_start
    .pop()
    .unwrap();
  let outcome = engine
    .complete_workflow_command(
      &request.completion_token(),
      WorkflowCommandOutcome::Succeeded {
        message: None,
        fields: LogFields::default(),
      },
      started_at,
    )
    .unwrap();
  engine.engine.process_event(
    WorkflowEvent::CommandCompletion {
      log: &outcome.log,
      token: &outcome.token,
    },
    &TinySet::default(),
    &bd_state::InMemoryStateReader::default(),
    started_at,
  );

  let before_interval = started_at + time::Duration::nanoseconds(499);
  engine.process_log(timed_command_log("start", before_interval));
  assert_eq!(
    engine
      .process_log(timed_command_log("execute", before_interval))
      .workflow_commands_to_start,
    [] as [WorkflowCommandRequest; 0]
  );
  assert_eq!(
    1,
    engine
      .process_log(timed_command_log(
        "execute",
        started_at + time::Duration::nanoseconds(500),
      ))
      .workflow_commands_to_start
      .len()
  );
}

#[tokio::test]
async fn workflow_command_interval_is_shared_by_parallel_runs() {
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_command_rule());
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![
        WorkflowBuilder::new("workflow", &[&start, &command, &terminal])
          .with_parallel_execution(Some(3))
          .make_config(),
      ],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  engine.process_log(timed_command_log("start", started_at));
  assert_eq!(
    1,
    engine
      .process_log(timed_command_log("execute", started_at))
      .workflow_commands_to_start
      .len()
  );
  let before_interval = started_at + 1.seconds();
  engine.process_log(timed_command_log("start", before_interval));
  assert_eq!(
    engine
      .process_log(timed_command_log("execute", before_interval))
      .workflow_commands_to_start,
    [] as [WorkflowCommandRequest; 0]
  );
  assert_eq!(
    1,
    engine
      .process_log(timed_command_log("execute", started_at + 60.seconds()))
      .workflow_commands_to_start
      .len()
  );
}

#[tokio::test]
async fn workflow_command_index_tracks_parallel_run_shift() {
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_command_rule());
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![
        WorkflowBuilder::new("workflow", &[&start, &command, &terminal])
          .with_parallel_execution(Some(3))
          .make_config(),
      ],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  engine.process_log(timed_command_log("start", started_at));
  let token = engine
    .process_log(timed_command_log("execute", started_at))
    .workflow_commands_to_start[0]
    .completion_token();
  let original_run_index = engine.engine.pending_workflow_command_index[&token.0].run_index;

  engine.process_log(timed_command_log("start", started_at + 1.seconds()));
  engine.process_log(timed_command_log("start", started_at + 2.seconds()));
  assert_ne!(
    original_run_index,
    engine.engine.pending_workflow_command_index[&token.0].run_index
  );
  assert!(
    engine
      .engine
      .take_cancelled_workflow_commands(started_at)
      .is_empty()
  );
  engine
    .complete_workflow_command(
      &token,
      WorkflowCommandOutcome::Succeeded {
        message: None,
        fields: LogFields::default(),
      },
      started_at + 2.seconds(),
    )
    .unwrap();
}

#[tokio::test]
async fn workflow_command_completion_uses_its_own_transition_after_cooldown() {
  let first = state("first");
  let terminal = state("terminal");
  let second = state("second").declare_transition(&terminal, rule!(message_equals("never")));
  let command = state("command")
    .declare_transition(&first, workflow_command_rule())
    .declare_transition(&second, workflow_command_rule());
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![
        WorkflowBuilder::new("workflow", &[&start, &command, &first, &second, &terminal])
          .make_config(),
      ],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  engine.process_log(timed_command_log("start", started_at));
  let first_request = engine
    .process_log(timed_command_log("execute", started_at))
    .workflow_commands_to_start
    .pop()
    .unwrap();
  let first_outcome = engine
    .complete_workflow_command(
      &first_request.completion_token(),
      WorkflowCommandOutcome::Succeeded {
        message: None,
        fields: LogFields::default(),
      },
      started_at,
    )
    .unwrap();
  let empty_buffer_ids = TinySet::default();
  engine.engine.process_event(
    WorkflowEvent::CommandCompletion {
      log: &first_outcome.log,
      token: &first_outcome.token,
    },
    &empty_buffer_ids,
    &bd_state::InMemoryStateReader::default(),
    started_at,
  );
  engine_assert_active_runs!(engine; 0; "start");

  let second_at = started_at + 1.seconds();
  engine.process_log(timed_command_log("start", second_at));
  let second_request = engine
    .process_log(timed_command_log("execute", second_at))
    .workflow_commands_to_start
    .pop()
    .unwrap();
  let second_outcome = engine
    .complete_workflow_command(
      &second_request.completion_token(),
      WorkflowCommandOutcome::Succeeded {
        message: None,
        fields: LogFields::default(),
      },
      second_at,
    )
    .unwrap();
  engine.engine.process_event(
    WorkflowEvent::CommandCompletion {
      log: &second_outcome.log,
      token: &second_outcome.token,
    },
    &empty_buffer_ids,
    &bd_state::InMemoryStateReader::default(),
    second_at,
  );
  engine_assert_active_runs!(engine; 0; "start", "second");
}

#[tokio::test]
async fn workflow_command_prevents_sibling_transition_from_discarding_completion_token() {
  let terminal = state("terminal");
  let sibling = state("sibling").declare_transition(&terminal, rule!(message_equals("never")));
  let command = state("command")
    .declare_transition(&terminal, workflow_command_rule())
    .declare_transition(&sibling, rule!(message_equals("execute")));
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![
        WorkflowBuilder::new("workflow", &[&start, &command, &sibling, &terminal]).make_config(),
      ],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  engine.process_log(timed_command_log("start", started_at));

  let request = engine
    .process_log(timed_command_log("execute", started_at))
    .workflow_commands_to_start
    .pop()
    .unwrap();

  assert!(
    engine
      .complete_workflow_command(
        &request.completion_token(),
        WorkflowCommandOutcome::Succeeded {
          message: None,
          fields: LogFields::default(),
        },
        started_at,
      )
      .is_ok()
  );
}

#[tokio::test]
async fn initial_command_start_replaces_the_previous_exclusive_run_after_cooldown() {
  let terminal = state("terminal");
  let active = state("active").declare_transition(&terminal, rule!(message_equals("never")));
  let command = state("command").declare_transition(&active, workflow_command_rule());
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![WorkflowBuilder::new("workflow", &[&command, &active, &terminal]).make_config()],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  let first_request = engine
    .process_log(timed_command_log("first", started_at))
    .workflow_commands_to_start
    .pop()
    .unwrap();
  let first_outcome = engine
    .complete_workflow_command(
      &first_request.completion_token(),
      WorkflowCommandOutcome::Succeeded {
        message: None,
        fields: LogFields::default(),
      },
      started_at,
    )
    .unwrap();
  engine.engine.process_event(
    WorkflowEvent::CommandCompletion {
      log: &first_outcome.log,
      token: &first_outcome.token,
    },
    &TinySet::default(),
    &bd_state::InMemoryStateReader::default(),
    started_at,
  );

  engine.process_log(timed_command_log(
    "before cooldown",
    started_at + 1.seconds(),
  ));
  assert_eq!(
    1,
    engine
      .process_log(timed_command_log(
        "after cooldown",
        started_at + 60.seconds()
      ))
      .workflow_commands_to_start
      .len()
  );
  engine_assert_active_runs!(engine; 0; "command");
}

#[tokio::test]
async fn workflow_replacement_does_not_reuse_a_previous_command_cooldown() {
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_command_rule());
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![WorkflowBuilder::new("workflow", &[&command, &terminal]).make_config()],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  assert_eq!(
    1,
    engine
      .process_log(timed_command_log("first", started_at))
      .workflow_commands_to_start
      .len()
  );

  let mut updated_rule = workflow_command_rule();
  let Some(Rule_type::MatchRunCommand(command_config)) = &mut updated_rule.rule_type else {
    panic!("expected command matcher");
  };
  command_config.minimum_execution_interval =
    Some(protobuf::well_known_types::duration::Duration {
      seconds: 120,
      ..Default::default()
    })
    .into();
  let updated_command = state("command").declare_transition(&terminal, updated_rule);
  engine
    .engine
    .update(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![WorkflowBuilder::new("workflow", &[&updated_command, &terminal]).make_config()],
    ));

  assert_eq!(
    1,
    engine
      .process_log(timed_command_log("updated", started_at + 1.seconds()))
      .workflow_commands_to_start
      .len()
  );
}

#[tokio::test]
async fn restored_cooldown_for_removed_workflow_is_not_reused_when_readded() {
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_command_rule());
  let workflows = vec![WorkflowBuilder::new("workflow", &[&command, &terminal]).make_config()];
  let started_at = datetime!(2026-01-01 00:00 UTC);
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows.clone(),
    ))
    .await;

  assert_eq!(
    1,
    engine
      .process_log(timed_command_log("start", started_at))
      .workflow_commands_to_start
      .len()
  );
  engine.maybe_persist(true).await;
  drop(engine);

  let restored_setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let mut restored_engine = restored_setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![],
    ))
    .await;
  assert!(
    restored_engine
      .engine
      .state
      .command_last_started_at_ns
      .is_empty()
  );
  restored_engine
    .engine
    .update(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ));

  assert_eq!(
    1,
    restored_engine
      .process_log(timed_command_log("re-added", started_at + 1.seconds()))
      .workflow_commands_to_start
      .len()
  );
}

#[tokio::test]
async fn workflow_removal_persists_cooldown_cleanup_when_workflow_is_initial() {
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_command_rule());
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![WorkflowBuilder::new("workflow", &[&command, &terminal]).make_config()],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  let request = engine
    .process_log(timed_command_log("start", started_at))
    .workflow_commands_to_start
    .pop()
    .unwrap();
  let outcome = engine
    .complete_workflow_command(
      &request.completion_token(),
      WorkflowCommandOutcome::Succeeded {
        message: None,
        fields: LogFields::default(),
      },
      started_at,
    )
    .unwrap();
  engine.engine.process_event(
    WorkflowEvent::CommandCompletion {
      log: &outcome.log,
      token: &outcome.token,
    },
    &TinySet::default(),
    &bd_state::InMemoryStateReader::default(),
    started_at,
  );
  engine.maybe_persist(true).await;

  engine
    .engine
    .update(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![],
    ));

  assert!(engine.engine.needs_state_persistence);
  engine.maybe_persist(true).await;
  let workflows_state = setup.make_state_store().load().await.unwrap();
  assert!(workflows_state.command_last_started_at_ns.is_empty());
}

#[tokio::test]
async fn workflow_removal_does_not_clear_slash_prefixed_workflow_cooldown() {
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_command_rule());
  let foo_bar_config = WorkflowBuilder::new("foo/bar", &[&command, &terminal]).make_config();
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![
        WorkflowBuilder::new("foo", &[&command, &terminal]).make_config(),
        foo_bar_config.clone(),
      ],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  let requests = engine
    .process_log(timed_command_log("start", started_at))
    .workflow_commands_to_start;
  assert_eq!(2, requests.len());

  for request in requests {
    let outcome = engine
      .complete_workflow_command(
        &request.completion_token(),
        WorkflowCommandOutcome::Succeeded {
          message: None,
          fields: LogFields::default(),
        },
        started_at,
      )
      .unwrap();
    engine.engine.process_event(
      WorkflowEvent::CommandCompletion {
        log: &outcome.log,
        token: &outcome.token,
      },
      &TinySet::default(),
      &bd_state::InMemoryStateReader::default(),
      started_at,
    );
  }

  engine
    .engine
    .update(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![foo_bar_config],
    ));

  assert_eq!(
    engine
      .process_log(timed_command_log(
        "before cooldown",
        started_at + 1.seconds()
      ))
      .workflow_commands_to_start,
    [] as [WorkflowCommandRequest; 0]
  );
}

#[tokio::test]
async fn recovered_workflow_command_is_cancelled_and_observed() {
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_command_rule());
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));
  let workflows =
    vec![WorkflowBuilder::new("workflow", &[&start, &command, &terminal]).make_config()];

  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows.clone(),
    ))
    .await;

  let started_at = datetime!(2026-01-01 00:00 UTC);
  engine.process_log(timed_command_log("start", started_at));
  let request = engine
    .process_log(timed_command_log("execute", started_at))
    .workflow_commands_to_start
    .pop()
    .unwrap();
  engine.maybe_persist(true).await;

  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;
  let now = started_at + 2.seconds();
  let recovered_logs = engine.engine.fail_recovered_workflow_commands(now);
  assert_eq!(1, recovered_logs.len());
  assert_eq!(LogType::SPAN, recovered_logs[0].log.log_type);
  assert_eq!(log_level::ERROR, recovered_logs[0].log.log_level);
  assert_eq!(recovered_logs[0].token, request.completion_token());
  assert_eq!(
    recovered_logs[0].log.fields.get(LOG_FIELD_NAME_SPAN_ID),
    request.start_log().fields.get(LOG_FIELD_NAME_SPAN_ID)
  );
  assert_eq!(
    recovered_logs[0]
      .log
      .fields
      .get(LOG_FIELD_NAME_DURATION_MS)
      .unwrap()
      .as_str(),
    Some("2000")
  );
  engine.maybe_persist(true).await;

  let empty_buffer_ids = TinySet::default();
  engine.engine.process_event(
    WorkflowEvent::CommandCancelled(&recovered_logs[0].log),
    &empty_buffer_ids,
    &bd_state::InMemoryStateReader::default(),
    now,
  );
  engine_assert_active_runs!(engine; 0; "start");
  assert!(engine.engine.pending_workflow_command_index.is_empty());
  assert!(
    engine
      .engine
      .fail_recovered_workflow_commands(now)
      .is_empty()
  );
  assert!(
    engine
      .engine
      .take_cancelled_workflow_commands(now)
      .is_empty()
  );
}

fn nested_json_string_matcher() -> LogMatcher {
  LogMatcher {
    matcher: Some(Matcher::BaseMatcher(BaseLogMatcher {
      match_type: Some(base_log_matcher::Match_type::TagMatch(
        base_log_matcher::TagMatch {
          tag_key: "payload".to_string(),
          value_match: Some(base_log_matcher::tag_match::Value_match::JsonValueMatch(
            JsonPathValueMatch {
              operator: Operator::OPERATOR_EQUALS.into(),
              match_value: "pro".to_string(),
              key_or_index: vec![
                KeyOrIndex {
                  key_or_index: Some(key_or_index::Key_or_index::Key("user".to_string())),
                  ..Default::default()
                },
                KeyOrIndex {
                  key_or_index: Some(key_or_index::Key_or_index::Key("plan".to_string())),
                  ..Default::default()
                },
              ],
              ..Default::default()
            },
          )),
          ..Default::default()
        },
      )),
      ..Default::default()
    })),
    ..Default::default()
  }
}

#[tokio::test]
async fn debug_mode() {
  let c = state("C");
  let d = state("D");
  let b = state("B")
    .declare_transition_with_actions(
      &c,
      rule!(message_equals("bar")),
      &[make_emit_counter_action(
        "bar_metric",
        metric_value(123),
        vec![],
      )],
    )
    .declare_transition_with_actions(
      &d,
      rule!(message_equals("baz")),
      &[make_emit_counter_action(
        "baz_metric",
        metric_value(123),
        vec![],
      )],
    );
  let a = state("A")
    .declare_transition_with_actions(
      &b,
      rule!(message_equals("foo")),
      &[make_emit_counter_action(
        "foo_metric",
        metric_value(123),
        vec![],
      )],
    )
    .with_timeout(
      &c,
      1.minutes(),
      &[make_emit_counter_action(
        "timeout_metric",
        metric_value(1),
        vec![],
      )],
    );

  let workflows = vec![
    WorkflowBuilder::new("1", &[&a, &b, &c, &d])
      .make_config_with_debug_mode(WorkflowDebugMode::DebugOnly),
  ];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows.clone(),
    ))
    .await;

  let result = workflows_engine.process_log(TestLog::new("foo").with_now(datetime!(
    2023-01-01 00:00:00 UTC
  )));
  assert_workflow_debug_state(
    &result,
    &[(
      "1",
      &[
        (
          DebugStateType::StateId("A", WorkflowDebugTransitionType::Normal(0)),
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:00 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StartOrReset,
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:00 UTC
            )
            .into(),
          },
        ),
      ],
    )],
  );

  let result = workflows_engine.process_log(TestLog::new("bar").with_now(datetime!(
    2023-01-01 00:00:01 UTC
  )));
  assert_workflow_debug_state(
    &result,
    &[(
      "1",
      &[
        (
          DebugStateType::StateId("A", WorkflowDebugTransitionType::Normal(0)),
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:00 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StartOrReset,
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:00 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StateId("B", WorkflowDebugTransitionType::Normal(0)),
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:01 UTC
            )
            .into(),
          },
        ),
      ],
    )],
  );

  // We should not have collected any metrics as we are in debug mode only.
  engine_assert_active_runs!(workflows_engine; 0; "A");
  assert!(
    workflows_engine
      .client_stats
      .take_workflow_debug_data()
      .is_empty()
  );
  assert!(
    setup
      .collector
      .find_counter(&NameType::Global("foo_metric".to_string()), &labels! {})
      .is_none()
  );
  assert!(
    setup
      .collector
      .find_counter(&NameType::Global("bar_metric".to_string()), &labels! {})
      .is_none()
  );

  // Make sure our counts have been persisted correctly if we come up again and still have
  // workflows in debug mode.
  workflows_engine.maybe_persist(false).await;
  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;
  let result = workflows_engine.process_log(TestLog::new("other").with_now(datetime!(
    2023-01-01 00:00:02 UTC
  )));
  assert_workflow_debug_state(
    &result,
    &[(
      "1",
      &[
        (
          DebugStateType::StateId("A", WorkflowDebugTransitionType::Normal(0)),
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:00 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StateId("B", WorkflowDebugTransitionType::Normal(0)),
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:01 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StartOrReset,
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:00 UTC
            )
            .into(),
          },
        ),
      ],
    )],
  );
  // Now timeout
  let result = workflows_engine.process_log(TestLog::new("timeout").with_now(datetime!(
    2023-01-01 00:01:02 UTC
  )));
  assert_workflow_debug_state(
    &result,
    &[(
      "1",
      &[
        (
          DebugStateType::StateId("A", WorkflowDebugTransitionType::Normal(0)),
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:00 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StateId("A", WorkflowDebugTransitionType::Timeout),
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:01:02 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StateId("B", WorkflowDebugTransitionType::Normal(0)),
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:01 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StartOrReset,
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:00 UTC
            )
            .into(),
          },
        ),
      ],
    )],
  );

  // Now update the workflow to mimic being both debugging an deployed. Make sure we both get
  // metrics but also don't lose previous debug counter state.
  workflows_engine.update(WorkflowsEngineConfig::new_with_workflow_configurations(
    vec![
      WorkflowBuilder::new("1", &[&a, &b, &c, &d])
        .make_config_with_debug_mode(WorkflowDebugMode::DebugAndDeployed),
    ],
  ));

  let result = workflows_engine.process_log(TestLog::new("foo").with_now(datetime!(
    2023-01-01 00:01:03 UTC
  )));
  assert_workflow_debug_state(
    &result,
    &[(
      "1",
      &[
        (
          DebugStateType::StateId("A", WorkflowDebugTransitionType::Normal(0)),
          WorkflowTransitionDebugState {
            count: 2,
            last_transition_time: datetime!(
              2023-01-01 00:01:03 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StateId("A", WorkflowDebugTransitionType::Timeout),
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:01:02 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StateId("B", WorkflowDebugTransitionType::Normal(0)),
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:01 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StartOrReset,
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:00 UTC
            )
            .into(),
          },
        ),
      ],
    )],
  );
  let result = workflows_engine.process_log(TestLog::new("baz").with_now(datetime!(
    2023-01-01 00:01:04 UTC
  )));
  assert_workflow_debug_state(
    &result,
    &[(
      "1",
      &[
        (
          DebugStateType::StateId("A", WorkflowDebugTransitionType::Normal(0)),
          WorkflowTransitionDebugState {
            count: 2,
            last_transition_time: datetime!(
              2023-01-01 00:01:03 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StateId("A", WorkflowDebugTransitionType::Timeout),
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:01:02 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StateId("B", WorkflowDebugTransitionType::Normal(0)),
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:01 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StateId("B", WorkflowDebugTransitionType::Normal(1)),
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:01:04 UTC
            )
            .into(),
          },
        ),
        (
          DebugStateType::StartOrReset,
          WorkflowTransitionDebugState {
            count: 1,
            last_transition_time: datetime!(
              2023-01-01 00:00:00 UTC
            )
            .into(),
          },
        ),
      ],
    )],
  );

  assert!(
    !workflows_engine
      .client_stats
      .take_workflow_debug_data()
      .is_empty()
  );
  setup
    .collector
    .assert_workflow_counter_eq(123, "foo_metric", labels! {});
  setup
    .collector
    .assert_workflow_counter_eq(123, "baz_metric", labels! {});
}

#[tokio::test]
async fn json_string_matching_runtime_flag_updates_existing_workflows() {
  let a = state("A");
  let b = state("B");
  let matcher = nested_json_string_matcher();
  let a = a.declare_transition(&b, rule!(matcher.clone()));
  let b = b.declare_transition(&a, rule!(matcher));
  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![WorkflowBuilder::new("1", &[&a, &b]).make_config()],
    ))
    .await;
  let log =
    || TestLog::new("message").with_tags(labels!("payload" => r#"{"user":{"plan":"pro"}}"#));

  workflows_engine.process_log(log());
  engine_assert_active_runs!(workflows_engine; 0; "B");

  setup
    .runtime
    .update_snapshot(make_update(
      vec![(
        JsonPathStringMatchingEnabled::path(),
        ValueKind::Bool(false),
      )],
      "disabled".to_string(),
    ))
    .await
    .unwrap();
  workflows_engine.process_log(log());
  engine_assert_active_runs!(workflows_engine; 0; "A", "B");

  setup
    .runtime
    .update_snapshot(make_update(
      vec![(JsonPathStringMatchingEnabled::path(), ValueKind::Bool(true))],
      "enabled".to_string(),
    ))
    .await
    .unwrap();
  workflows_engine.process_log(log());
  engine_assert_active_runs!(workflows_engine; 0; "A", "A");
}

#[tokio::test]
async fn on_new_session_runs_before_first_log_in_session() {
  let c = state("C");
  let b = state("B").declare_transition_with_actions(
    &c,
    rule!(message_equals("foo")),
    &[make_emit_counter_action(
      "log_metric",
      metric_value(1),
      vec![],
    )],
  );
  let a = state("A").declare_transition_with_actions(
    &b,
    make_on_new_session_rule(),
    &[make_emit_counter_action(
      "session_metric",
      metric_value(1),
      vec![extract_metric_tag("device_id", "device_id")],
    )],
  );

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![WorkflowBuilder::new("1", &[&a, &b, &c]).make_config()],
    ))
    .await;

  workflows_engine.process_log(
    TestLog::new("foo")
      .with_session("session-1")
      .with_tags(labels! { "device_id" => "ios" }),
  );
  setup
    .collector
    .assert_workflow_counter_eq(1, "session_metric", labels! { "device_id" => "ios" });
  setup
    .collector
    .assert_workflow_counter_eq(1, "log_metric", labels! {});

  workflows_engine.process_log(
    TestLog::new("foo")
      .with_session("session-1")
      .with_tags(labels! { "device_id" => "android" }),
  );
  setup
    .collector
    .assert_workflow_counter_eq(1, "session_metric", labels! { "device_id" => "ios" });
  setup
    .collector
    .assert_workflow_counter_eq(1, "log_metric", labels! {});

  workflows_engine.process_log(
    TestLog::new("foo")
      .with_session("session-2")
      .with_tags(labels! { "device_id" => "android" }),
  );
  setup.collector.assert_workflow_counter_eq(
    1,
    "session_metric",
    labels! { "device_id" => "android" },
  );
  setup
    .collector
    .assert_workflow_counter_eq(2, "log_metric", labels! {});
}

#[tokio::test]
async fn engine_initialization_and_update() {
  let b = state("B");
  let a = state("A").declare_transition(&b, rule!(message_equals("foo")));

  let workflows = vec![
    WorkflowBuilder::new("1", &[&a, &b]).make_config(),
    WorkflowBuilder::new("2", &[&a, &b]).make_config(),
  ];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;

  assert_eq!(2, workflows_engine.state.workflows.len());
  setup.collector.assert_counter_eq(
    2,
    "workflows:workflows_total",
    labels! {"operation" => "start"},
  );

  let workflows = vec![
    WorkflowBuilder::new("3", &[&a, &b]).make_config(),
    WorkflowBuilder::new("4", &[&a, &b]).make_config(),
    WorkflowBuilder::new("5", &[&a, &b]).make_config(),
  ];

  workflows_engine.update(WorkflowsEngineConfig::new_with_workflow_configurations(
    workflows,
  ));
  assert_eq!(3, workflows_engine.state.workflows.len());
  setup.collector.assert_counter_eq(
    5,
    "workflows:workflows_total",
    labels! {"operation" => "start"},
  );
  setup.collector.assert_counter_eq(
    2,
    "workflows:workflows_total",
    labels! {"operation" => "stop"},
  );
}

#[tokio::test]
async fn engine_update_after_sdk_update() {
  let b = state("B");
  // The "flush buffers" action doesn't have streaming configuration. This simulates a scenario
  // where an old SDK version receives "flush buffers" action with a streaming configuration field
  // that it doesn't recognize.
  let a = state("A").declare_transition_with_actions(
    &b,
    rule!(message_equals("foo")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      None,
      "action_id",
    )],
  );

  let d = state("D");
  let c = state("C").declare_transition(&d, rule!(message_equals("foo")));

  let cached_config_update = WorkflowsEngineConfig::new(
    WorkflowsConfiguration::new_with_workflow_configurations(vec![
      WorkflowBuilder::new("2", &[&c, &d]).make_config(),
      WorkflowBuilder::new("1", &[&a, &b]).make_config(),
    ]),
    TinySet::from(["trigger_buffer_id".into()]),
    TinySet::from(["continuous_buffer_id".into()]),
  );

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(cached_config_update.clone())
    .await;

  workflows_engine.maybe_persist(false).await;

  // The SDK has been updated and is relaunched.
  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  // The SDK loads cached configuration from the previous run.
  let mut workflows_engine = setup.make_workflows_engine(cached_config_update).await;

  let b = state("B");
  let a = state("A").declare_transition_with_actions(
    &b,
    rule!(message_equals("foo")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      Some((vec!["continuous_buffer_id"], 10)),
      "action_id",
    )],
  );

  // The client receives the same config as last time, but this time it's capable of consuming the
  // streaming configuration portion of the 'flush buffers' action. The engine should replace the
  // old workflow config with its new updated version.
  workflows_engine.update(WorkflowsEngineConfig::new(
    WorkflowsConfiguration::new_with_workflow_configurations(vec![
      WorkflowBuilder::new("1", &[&a, &b]).make_config(),
    ]),
    TinySet::from(["trigger_buffer_id".into()]),
    TinySet::from(["continuous_buffer_id".into()]),
  ));

  assert_eq!(workflows_engine.state.workflows.len(), 1);
  assert_matches!(
    &workflows_engine.configs[0].inner().states()[0].transitions()[0].actions()[0],
    Action::FlushBuffers(flush_buffers)
      if flush_buffers.streaming.is_some()
  );

  setup.collector.assert_counter_eq(
    2,
    "workflows:workflows_total",
    labels! {"operation" => "stop"},
  );
  setup.collector.assert_counter_eq(
    3,
    "workflows:workflows_total",
    labels! {"operation" => "start"},
  );
}

#[tokio::test]
async fn persist_initial_state_timeout() {
  let mut a = state("A");
  let b = state("B");
  let c = state("C");

  a = a
    .declare_transition(&b, rule!(message_equals("foo")))
    .with_timeout(
      &c,
      1.seconds(),
      &[make_emit_counter_action(
        "foo_metric",
        metric_value(1),
        vec![],
      )],
    );

  let workflows = vec![WorkflowBuilder::new("1", &[&a, &b, &c]).make_config()];
  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows.clone(),
    ))
    .await;

  // This should start the timeout. And we should persist it.
  workflows_engine
    .process_log(TestLog::new("something else").with_now(datetime!(2023-01-01 00:00:00 UTC)));
  engine_assert_active_runs!(workflows_engine; 0; "A");
  assert!(workflows_engine.needs_state_persistence);
  workflows_engine.maybe_persist(false).await;
  assert!(!workflows_engine.needs_state_persistence);

  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;
  engine_assert_active_runs!(workflows_engine; 0; "A");

  // The following will not match, will expire the timeout, and then set the timeout on the
  // initial state run.
  workflows_engine
    .process_log(TestLog::new("something else").with_now(datetime!(2023-01-01 00:00:01 UTC)));
  engine_assert_active_runs!(workflows_engine; 0; "A");
  setup
    .collector
    .assert_workflow_counter_eq(1, "foo_metric", labels! {});
}

#[tokio::test]
#[allow(clippy::many_single_char_names)]
async fn persistence_succeeds() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");
  let mut d = state("D");
  let e = state("E");

  a = a.declare_transition(&b, rule!(message_equals("foo")));
  b = b.declare_transition(&c, rule!(message_equals("bar")));
  a = a.declare_transition(&d, rule!(message_equals("foo")));

  d = d.declare_transition(&e, rule!(message_equals("zar")));

  let workflows = vec![
    WorkflowBuilder::new("1", &[&a, &b, &c, &d, &e]).make_config(),
    WorkflowBuilder::new("2", &[&a, &b, &c, &d, &e]).make_config(),
  ];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows.clone(),
    ))
    .await;

  setup.collector.assert_counter_eq(
    0,
    "workflows:state_loads_total",
    labels! {"result" => "success"},
  );
  setup.collector.assert_counter_eq(
    0,
    "workflows:state_loads_total",
    labels! {"result" => "failure"},
  );

  // Create a fork from state A to both B and D by matching "foo" to both transitions.
  // This run has 2 traversals.
  workflows_engine.process_log(TestLog::new("foo"));

  // [(A -> B) AND (A -> D)] (x2)
  setup
    .collector
    .assert_counter_eq(4, "workflows:matched_logs_total", labels! {});
  assert!(workflows_engine.needs_state_persistence);
  workflows_engine.maybe_persist(false).await;

  assert!(!workflows_engine.needs_state_persistence);
  setup.collector.assert_counter_eq(
    1,
    "workflows:state_persistences_total",
    labels! {"result" => "success"},
  );

  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;
  // The new workflow engine has an on-going run with two traversals
  engine_assert_active_run_traversals!(workflows_engine; 0 => 0; "B", "D");
  setup.collector.assert_counter_eq(
    1,
    "workflows:state_loads_total",
    labels! {"result" => "success"},
  );
}

#[tokio::test]
async fn persistence_skipped_if_no_workflow_progress_is_made() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition(&b, rule!(message_equals("foo")));
  b = b.declare_transition(&c, rule!(message_equals("bar")));

  let workflows = vec![WorkflowBuilder::new("1", &[&a, &b, &c]).make_config()];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;

  // No matches, state is not dirty.
  workflows_engine.process_log(TestLog::new("bar"));

  setup
    .collector
    .assert_counter_eq(0, "workflows:matched_logs_total", labels! {});
  assert!(!workflows_engine.needs_state_persistence);

  workflows_engine.maybe_persist(false).await;
  assert!(!workflows_engine.needs_state_persistence);

  // Assert no serialization persistence took place.
  assert!(
    !setup.workflows_state_path().exists(),
    "workflows state snapshot file should not exist"
  );
  setup.collector.assert_counter_eq(
    0,
    "workflows:state_persistences_total",
    labels! {"result" => "success"},
  );
  setup.collector.assert_counter_eq(
    0,
    "workflows:state_loads_total",
    labels! {"result" => "failure"},
  );
}

#[tokio::test]
async fn persistence_skipped_if_workflow_stays_in_an_initial_state() {
  let b = state("B");
  let a = state("A").declare_transition(&b, rule!(message_equals("foo")));

  let workflows = vec![WorkflowBuilder::new("1", &[&a, &b]).make_config()];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;

  // Log is matched but the end state is equal to start state is equal to initial state
  // so no persistence is needed.
  workflows_engine.process_log(TestLog::new("foo"));

  setup
    .collector
    .assert_counter_eq(1, "workflows:matched_logs_total", labels! {});
  assert!(!workflows_engine.needs_state_persistence);
}

#[tokio::test]
async fn persist_workflows_with_at_least_one_non_initial_state_run_only() {
  let mut a = state("A");
  let b = state("B");
  let mut c = state("C");
  let d = state("D");

  a = a.declare_transition(&b, rule!(message_equals("foo"); times 10));
  c = c.declare_transition(&d, rule!(message_equals("bar")));

  let workflows = vec![
    WorkflowBuilder::new("1", &[&a, &b]).make_config(),
    WorkflowBuilder::new("2", &[&c, &d]).make_config(),
  ];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;

  // Workflow "1" matches a log and its run is not initial state anymore, but is still at state A.
  workflows_engine.process_log(TestLog::new("foo"));
  assert!(!workflows_engine.engine.state.workflows[0].is_in_initial_state());
  engine_assert_active_runs!(workflows_engine; 0; "A");
  engine_assert_active_runs!(workflows_engine; 1; "C");

  setup
    .collector
    .assert_counter_eq(1, "workflows:matched_logs_total", labels! {});
  assert!(workflows_engine.needs_state_persistence);
  workflows_engine.maybe_persist(false).await;

  let store = setup.make_state_store();
  let workflows_state = store.load().await.unwrap();

  assert_eq!(1, workflows_state.workflows.len());
  assert_eq!(1, workflows_state.workflows[0].runs().len());
}

#[tokio::test]
async fn needs_persistence_if_workflow_moves_to_an_initial_state() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition(&b, rule!(message_equals("foo")));
  b = b.declare_transition(&c, rule!(message_equals("bar")));

  let workflows = vec![WorkflowBuilder::new("1", &[&a, &b, &c]).make_config()];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;

  // Workflow's run moves to state 'B'.
  workflows_engine.process_log(TestLog::new("foo"));
  engine_assert_active_runs!(workflows_engine; 0; "B");

  setup
    .collector
    .assert_counter_eq(1, "workflows:matched_logs_total", labels! {});
  assert!(workflows_engine.needs_state_persistence);

  // Persist state
  workflows_engine.maybe_persist(false).await;
  assert!(!workflows_engine.needs_state_persistence);

  // Workflow's run moves to its final state 'C' and completes, leaving only the initial state run.
  workflows_engine.process_log(TestLog::new("bar"));
  engine_assert_active_runs!(workflows_engine; 0; "A");
  // Workflow needs persistence as its state changed.
  assert!(workflows_engine.needs_state_persistence);
}

#[tokio::test]
#[allow(clippy::many_single_char_names)]
async fn persistence_is_respected_through_consecutive_workflows() {
  // First workflow
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition(&b, rule!(message_equals("foo")));
  b = b.declare_transition(&c, rule!(message_equals("bar")));

  // Second workflow
  let mut x = state("X");
  let y = state("Y");

  x = x.declare_transition(&y, rule!(message_equals("zoo")));

  let workflows = vec![
    WorkflowBuilder::new("1", &[&a, &b, &c]).make_config(),
    WorkflowBuilder::new("2", &[&x, &y]).make_config(),
  ];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;

  // "foo" makes the first workflow advance from "A" to "B" making its state dirty
  // "foo" doesn't match anything in the second workflow so its state remains clean
  workflows_engine.process_log(TestLog::new("foo"));

  setup
    .collector
    .assert_counter_eq(1, "workflows:matched_logs_total", labels! {});
  assert!(workflows_engine.needs_state_persistence);

  workflows_engine.maybe_persist(false).await;
  assert!(!workflows_engine.needs_state_persistence);
  setup.collector.assert_counter_eq(
    1,
    "workflows:state_persistences_total",
    labels! {"result" => "success"},
  );
}

#[tokio::test]
async fn persistence_performed_if_match_is_found_without_advancing() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition(&b, rule!(message_equals("foo"); times 2));
  b = b.declare_transition(&c, rule!(message_equals("bar")));

  let workflows = vec![WorkflowBuilder::new("1", &[&a, &b, &c]).make_config()];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;

  // Matches, but it doesn't advance the state machine
  workflows_engine.process_log(TestLog::new("foo"));

  engine_assert_active_runs!(workflows_engine; 0; "A");
  setup
    .collector
    .assert_counter_eq(1, "workflows:matched_logs_total", labels! {});
  assert!(workflows_engine.needs_state_persistence);

  workflows_engine.maybe_persist(false).await;
  assert!(!workflows_engine.needs_state_persistence);

  // Assert serialization persistence file exists
  assert!(
    setup.workflows_state_path().exists(),
    "Workflows State Snapshot file should have been created"
  );
}

#[tokio::test]
async fn workflow_matches_after_restart() {
  let mut a = state("A");
  let b = state("B");
  let c = state("C");

  a = a.declare_transition(&b, rule!(message_equals("foo"); times 2));
  let b = b.declare_transition(&c, rule!(message_equals("bar")));

  let workflows = vec![WorkflowBuilder::new("1", &[&a, &b, &c]).make_config()];
  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows.clone(),
    ))
    .await;

  // First match, but do not advance.
  workflows_engine.process_log(TestLog::new("foo"));
  engine_assert_active_runs!(workflows_engine; 0; "A");

  workflows_engine.maybe_persist(false).await;

  // Simulate restart and reload cached state.
  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows.clone(),
    ))
    .await;

  // Second match should advance after reload.
  workflows_engine.process_log(TestLog::new("foo"));
  engine_assert_active_runs!(workflows_engine; 0; "A", "B");

  // Third match should advance to final state, completing the run.
  workflows_engine.process_log(TestLog::new("bar"));
  engine_assert_active_runs!(workflows_engine; 0; "A");
}

#[tokio::test(start_paused = true)]
#[allow(clippy::many_single_char_names)]
async fn persistence_to_disk_is_rate_limited() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");
  let mut d = state("D");
  let e = state("E");

  a = a.declare_transition(&b, rule!(message_equals("foo")));
  b = b.declare_transition(&c, rule!(message_equals("bar")));
  a = a.declare_transition(&d, rule!(message_equals("foo")));
  d = d.declare_transition(&e, rule!(message_equals("zar")));

  let workflows = vec![WorkflowBuilder::new("1", &[&a, &b, &c, &d, &e]).make_config()];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows.clone(),
    ))
    .await;

  // Create a fork from state A to both B and D by matching "foo" to both transitions.
  // This run has 2 traversals.
  workflows_engine.process_log(TestLog::new("foo"));

  workflows_engine.maybe_persist(false).await;

  // We immediately advance the workflow to the next state.
  // * The first traversal of the first run matches this log
  workflows_engine.process_log(TestLog::new("bar"));

  // This persistance should be skipped due to rate limiting.
  workflows_engine.maybe_persist(false).await;

  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let other_workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows.clone(),
    ))
    .await;
  // The other workflow engine has the old run with still two traversals
  engine_assert_active_run_traversals!(other_workflows_engine; 0 => 0; "B", "D");

  // Advance clock to allow rate limiting to kick in.
  let Some(store) = &workflows_engine.state_store else {
    panic!("no state store on engine");
  };
  let elapsed = *store.persistence_write_interval_flag.read() + 50.milliseconds();
  elapsed.advance().await;

  workflows_engine.maybe_persist(false).await;

  // Create a copy from the persisted state.
  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let other_workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;
  // assert that the re-created workflow engine has an on-going run with only 1 traversals.
  engine_assert_active_runs!(other_workflows_engine; 0; "D");
}

#[tokio::test]
async fn runs_in_initial_state_are_not_persisted() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition(&c, rule!(message_equals("foo"); times 10));
  b = b.declare_transition(&c, rule!(message_equals("zar")));

  let workflows = vec![
    WorkflowBuilder::new("1", &[&a, &c]).make_config(),
    WorkflowBuilder::new("2", &[&b, &c]).make_config(),
  ];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows.clone(),
    ))
    .await;

  // * Workflow #1: The only existing run matches log but does not advance as the transition
  //   requires 10 matches.
  // * Workflow #2: a run in an initial state is created.
  workflows_engine.process_log(TestLog::new("foo"));
  engine_assert_active_runs!(workflows_engine; 0; "A");
  engine_assert_active_runs!(workflows_engine; 1; "B");

  // * Workflow #1: An extra run with initial state is created as workflow uses parallel execution
  //   type.
  // * Workflow #2: Log is not matched. Nothing happens.
  workflows_engine.process_log(TestLog::new("bar"));
  engine_assert_active_runs!(workflows_engine; 0; "A", "A");
  engine_assert_active_runs!(workflows_engine; 1; "B");

  // * Workflow #1: The state is persisted. We do not persist second run's state as it is an initial
  //   state.
  // * Workflow #2: The only run is not persisted as it's in an initial state.
  workflows_engine.maybe_persist(false).await;

  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  // We set up a new workflows engine that uses the same underlying workflows
  // state file.
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;

  // The persisted state was loaded.
  // * Workflow #1: The second run was not re-recreated as it was not stored on a disk.
  // * Workflow #2: No runs exists as no runs were stored on disk.
  engine_assert_active_runs!(workflows_engine; 0; "A");
  assert_eq!(workflows_engine.state.workflows[1].runs(), []);

  workflows_engine.process_log(TestLog::new("bar"));
  // * Workflow #1: A new run in an initial state is created as workflow has a parallel execution
  //   type and no runs in initial state.
  // * Workflow #2: A new run in an initial state is created as workflow had not runs.
  engine_assert_active_runs!(workflows_engine; 0; "A", "A");
  engine_assert_active_runs!(workflows_engine; 1; "B");
}

#[tokio::test]
#[allow(clippy::many_single_char_names)]
async fn ignore_persisted_state_if_corrupted() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");
  let mut d = state("D");
  let e = state("E");

  a = a.declare_transition(&b, rule!(message_equals("foo")));
  b = b.declare_transition(&c, rule!(message_equals("bar")));
  a = a.declare_transition(&d, rule!(message_equals("foo")));
  d = d.declare_transition(&e, rule!(message_equals("zar")));

  let workflows = vec![WorkflowBuilder::new("1", &[&a, &b, &c, &d, &e]).make_config()];

  let setup = Setup::new();

  // Create a corrupted workflows snapshot file
  std::fs::write(setup.workflows_state_path(), vec![0, 1, 2, 3]).unwrap();

  // Engine creation should still succeed but with a default state
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows.clone(),
    ))
    .await;
  // The workflow has no runs.
  assert_eq!(workflows_engine.state.workflows[0].runs(), []);

  // Assert corrupted file was deleted
  assert!(
    !setup.workflows_state_path().exists(),
    "Workflows State Snapshot file should not exist"
  );
  setup.collector.assert_counter_eq(
    1,
    "workflows:state_loads_total",
    labels! {"result" => "failure"},
  );

  // Change workflows state
  workflows_engine.process_log(TestLog::new("foo"));

  // No errors should be reported since the file should be overwritten
  workflows_engine.maybe_persist(false).await;

  // Create new engine off the saved state
  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;

  // The new workflow engine has an on-going run with two traversals
  engine_assert_active_run_traversals!(workflows_engine; 0 => 0; "B", "D");
  setup.collector.assert_counter_eq(
    1,
    "workflows:state_loads_total",
    labels! {"result" => "success"},
  );
}

struct TestReporter {}

impl Reporter for TestReporter {
  fn report(
    &self,
    _message: &str,
    _detail: &Option<String>,
    _fields: &HashMap<Cow<'_, str>, Cow<'_, str>>,
  ) {
  }
}

#[tokio::test]
#[allow(clippy::many_single_char_names)]
async fn ignore_persisted_state_if_invalid_dir() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");
  let mut d = state("D");
  let e = state("E");

  // Default reporter panics in tests if unexpected error is found.
  // Register a custom one.
  let reporter = TestReporter {};
  UnexpectedErrorHandler::set_reporter(std::sync::Arc::new(reporter));

  a = a.declare_transition(&b, rule!(message_equals("foo")));
  b = b.declare_transition(&c, rule!(message_equals("bar")));
  a = a.declare_transition(&d, rule!(message_equals("foo")));
  d = d.declare_transition(&e, rule!(message_equals("zar")));

  let workflows = vec![WorkflowBuilder::new("1", &[&a, &b, &c, &d, &e]).make_config()];

  let collector = Collector::default();
  let sdk_directory = PathBuf::from("/invalid/path");

  let stats = bd_client_stats::Stats::new(collector.clone());

  // Engine creation should still succeed but with a default state
  let (tx, _) = tokio::sync::mpsc::channel(1);
  let (mut workflows_engine, _) = WorkflowsEngine::new(
    &collector.scope(""),
    Some(sdk_directory.as_path()),
    Some(&make_runtime()),
    tx,
    stats.clone(),
  );

  workflows_engine
    .start(
      WorkflowsEngineConfig::new_with_workflow_configurations(workflows.clone()),
      false,
    )
    .await;

  // assert that the workflow has no runs.
  assert_eq!(workflows_engine.state.workflows[0].runs(), []);
  collector.assert_counter_eq(
    1,
    "workflows:state_loads_total",
    labels! {"result" => "failure"},
  );

  // Change workflows state
  workflows_engine.process_event(
    WorkflowEvent::Log(&Log {
      log_type: LogType::NORMAL,
      log_level: log_level::DEBUG,
      message: LogMessage::String("foo".to_string()),
      fields: bd_test_helpers::workflow::make_tags(labels! {}),
      matching_fields: LogFields::new(),
      session_id: "foo_session".into(),
      occurred_at: OffsetDateTime::now_utc(),
      command_attachment: None,
      capture_session: None,
    }),
    &TinySet::default(),
    &bd_state::InMemoryStateReader::default(),
    OffsetDateTime::now_utc(),
  );

  // A failed persistence leaves the state dirty so a later attempt can retry.
  workflows_engine.maybe_persist(false).await;
  assert!(workflows_engine.needs_state_persistence);
  collector.assert_counter_eq(
    1,
    "workflows:state_persistences_total",
    labels! {"result" => "failure"},
  );

  // Create new engine using same invalid persistence path
  let collector = Collector::default();
  let (rx, _) = tokio::sync::mpsc::channel(1);
  let (mut workflows_engine, _) = WorkflowsEngine::new(
    &collector.scope(""),
    Some(sdk_directory.as_path()),
    Some(&make_runtime()),
    rx,
    stats,
  );

  workflows_engine
    .start(
      WorkflowsEngineConfig::new_with_workflow_configurations(workflows),
      false,
    )
    .await;

  // assert that the workflow has a valid initial state - no runs.
  assert_eq!(workflows_engine.state.workflows[0].runs(), []);
  collector.assert_counter_eq(
    1,
    "workflows:state_loads_total",
    labels! {"result" => "failure"},
  );
}

#[tokio::test]
async fn engine_processing_log() {
  let mut a = state("A");
  let b = state("B");
  let mut c = state("C");
  let d = state("D");

  a = a.declare_transition_with_actions(
    &b,
    rule!(message_equals("foo")),
    &[make_flush_buffers_action(
      &["foo_buffer_id"],
      None,
      "foo_action_id",
    )],
  );
  c = c.declare_transition_with_actions(
    &d,
    rule!(message_equals("foo")),
    &[make_emit_counter_action(
      "foo_metric",
      metric_value(123),
      vec![],
    )],
  );

  let workflows = vec![
    WorkflowBuilder::new("1", &[&a, &b]).make_config(),
    WorkflowBuilder::new("2", &[&c, &d]).make_config(),
  ];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new(
      WorkflowsConfiguration::new_with_workflow_configurations(workflows),
      TinySet::from(["foo_buffer_id".into()]),
      TinySet::default(),
    ))
    .await;

  // * Two workflows are created in response to a passed workflows config.
  // * One run is created for each of the created workflows.
  // * Each workflow run advances from their initial to final state in response to "foo" log.
  workflows_engine.log_destination_buffer_ids = TinySet::from(["foo_buffer_id".into()]);
  let result = workflows_engine.process_log(TestLog::new("foo"));
  assert_eq!(
    WorkflowsEngineResult {
      log_destination_buffer_ids: Cow::Owned(TinySet::from(["foo_buffer_id".into()])),
      triggered_flush_buffers_action_ids: BTreeSet::from([Cow::Owned(
        FlushBufferId::WorkflowActionId("foo_action_id".into())
      ),]),
      triggered_flushes_buffer_ids: TinySet::from(["foo_buffer_id".into()]),
      is_tracing_active: false,
      workflow_debug_state: vec![],
      has_debug_workflows: false,
      logs_to_inject: TinyMap::default(),
      workflow_commands_to_start: vec![],
    },
    result
  );
  assert_eq!(workflows_engine.state.workflows[0].runs(), []);
  assert_eq!(workflows_engine.state.workflows[1].runs(), []);

  setup
    .collector
    .assert_workflow_counter_eq(123, "foo_metric", labels! {});

  setup.collector.assert_counter_eq(
    2,
    "workflows:workflows_total",
    labels! {"operation" => "start"},
  );
  setup.collector.assert_counter_eq(
    0,
    "workflows:workflows_total",
    labels! {"operation" => "stop"},
  );
  setup
    .collector
    .assert_counter_eq(2, "workflows:matched_logs_total", labels! {});

  // Two new runs are created to ensure that each workflow has one run in an initial state.
  workflows_engine.process_log(TestLog::new("not matching"));
  engine_assert_active_runs!(workflows_engine; 0; "A");
  engine_assert_active_runs!(workflows_engine; 1; "C");
}

#[tokio::test]
async fn parallel_runs_matching_same_log_do_not_dedupe_emit_metric_actions() {
  let a = state("A");
  let mut b = state("B");
  let c = state("C");

  let a = a.declare_transition(&b, rule!(message_equals("start")));
  b = b.declare_transition_with_actions(
    &c,
    rule!(message_equals("hit")),
    &[make_emit_counter_action(
      "parallel_metric",
      metric_value(1),
      vec![],
    )],
  );

  let workflow = WorkflowBuilder::new("1", &[&a, &b, &c])
    .with_parallel_execution(Some(3))
    .make_config();

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![workflow],
    ))
    .await;

  // Build two active runs at state B.
  workflows_engine.process_log(TestLog::new("start"));
  workflows_engine.process_log(TestLog::new("start"));
  engine_assert_active_runs!(workflows_engine; 0; "B", "B");

  // One log matches both runs; emit metric action should run twice.
  workflows_engine.process_log(TestLog::new("hit"));

  setup
    .collector
    .assert_workflow_counter_eq(2, "parallel_metric", labels! {});
}

#[tokio::test]
async fn parallel_metric_count_uses_first_matching_workflow_when_run_counts_are_equal() {
  let make_parallel_metric_workflow = |id: &str, max_active_runs: u32| {
    let a = state("A");
    let mut b = state("B");
    let c = state("C");

    let a = a.declare_transition(&b, rule!(message_equals("start")));
    b = b.declare_transition_with_actions(
      &c,
      rule!(message_equals("hit")),
      &[make_emit_counter_action(
        "parallel_metric",
        metric_value(1),
        vec![],
      )],
    );

    WorkflowBuilder::new(id, &[&a, &b, &c])
      .with_parallel_execution(Some(max_active_runs))
      .make_config()
  };

  let workflows = vec![
    make_parallel_metric_workflow("1", 3),
    make_parallel_metric_workflow("2", 3),
  ];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;

  workflows_engine.process_log(TestLog::new("start"));
  workflows_engine.process_log(TestLog::new("start"));
  workflows_engine.process_log(TestLog::new("start"));

  engine_assert_active_runs!(workflows_engine; 0; "B", "B", "B");
  engine_assert_active_runs!(workflows_engine; 1; "B", "B", "B");

  workflows_engine.process_log(TestLog::new("hit"));

  setup
    .collector
    .assert_workflow_counter_eq(3, "parallel_metric", labels! {});
}

#[tokio::test]
async fn parallel_metric_count_uses_first_matching_workflow_when_run_counts_are_uneven() {
  let make_parallel_metric_workflow = |id: &str, max_active_runs: u32| {
    let a = state("A");
    let mut b = state("B");
    let c = state("C");

    let a = a.declare_transition(&b, rule!(message_equals("start")));
    b = b.declare_transition_with_actions(
      &c,
      rule!(message_equals("hit")),
      &[make_emit_counter_action(
        "parallel_metric",
        metric_value(1),
        vec![],
      )],
    );

    WorkflowBuilder::new(id, &[&a, &b, &c])
      .with_parallel_execution(Some(max_active_runs))
      .make_config()
  };

  let workflows = vec![
    make_parallel_metric_workflow("1", 2),
    make_parallel_metric_workflow("2", 3),
  ];

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;

  workflows_engine.process_log(TestLog::new("start"));
  workflows_engine.process_log(TestLog::new("start"));
  workflows_engine.process_log(TestLog::new("start"));

  engine_assert_active_runs!(workflows_engine; 0; "B", "B");
  engine_assert_active_runs!(workflows_engine; 1; "B", "B", "B");

  workflows_engine.process_log(TestLog::new("hit"));

  setup
    .collector
    .assert_workflow_counter_eq(2, "parallel_metric", labels! {});
}

#[tokio::test]
async fn exclusive_workflow_duration_limit() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition(&b, rule!(message_equals("foo")));
  b = b.declare_transition(&c, rule!(message_equals("zar")));

  let config = WorkflowBuilder::new("1", &[&a, &b, &c])
    .with_log_limit(100)
    .with_duration_limit(1.seconds())
    .make_config();

  let setup = Setup::new();
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![config],
    ))
    .await;

  let now = time::OffsetDateTime::now_utc();

  // * A new run is created.
  // * The newly created run doesn't match a log.
  workflows_engine.process_log(TestLog::new("bar").with_occurred_at(now));
  engine_assert_active_runs!(workflows_engine; 0; "A");

  // * The run matches a log and advances. It leaves its initial state.
  workflows_engine.process_log(TestLog::new("foo").with_occurred_at(now + Duration::from_secs(2)));
  engine_assert_active_runs!(workflows_engine; 0; "B");

  // * A run in an initial state is created and added to the beginning of runs list.
  // * The run is not an initial state and has exceeded the maximum duration.
  // * The run is stopped.
  workflows_engine
    .process_log(TestLog::new("not matching").with_occurred_at(now + Duration::from_secs(4)));
  assert_eq!(workflows_engine.state.workflows[0].runs().len(), 1);
  engine_assert_active_runs!(workflows_engine; 0; "A");

  // * A new run in an initial state is created.
  // * The new run matches a log and advances.
  workflows_engine.process_log(TestLog::new("foo").with_occurred_at(now + Duration::from_secs(4)));
  engine_assert_active_runs!(workflows_engine; 0; "B");
}

#[tokio::test]
async fn duration_expiry_is_persisted() {
  for parallel in [false, true] {
    for tracing in [false, true] {
      let terminal = state("terminal");
      let active = state("active").declare_transition(&terminal, rule!(message_equals("finish")));
      let actions = if tracing {
        vec![make_start_tracing_action()]
      } else {
        vec![]
      };
      let start = state("start").declare_transition_with_actions(
        &active,
        rule!(message_equals("start")),
        &actions,
      );
      let builder = WorkflowBuilder::new("workflow", &[&start, &active, &terminal])
        .with_duration_limit(1.seconds());
      let builder = if parallel {
        builder.with_parallel_execution(Some(3))
      } else {
        builder
      };
      let config = builder.make_config();
      let setup = Setup::new();
      let mut engine = setup
        .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
          vec![config.clone()],
        ))
        .await;
      let started_at = datetime!(2026-01-01 00:00 UTC);

      engine.process_log(TestLog::new("start").with_occurred_at(started_at));
      engine_assert_active_runs!(engine; 0; "active");
      assert_eq!(engine.is_tracing_active(), tracing);
      engine.maybe_persist(true).await;
      assert!(!engine.needs_state_persistence);
      let persisted_state = setup.make_state_store().load().await.unwrap();
      assert_eq!(persisted_state.workflows[0].runs().len(), 1);

      engine.process_log(TestLog::new("not matching").with_occurred_at(started_at + 2.seconds()));
      engine_assert_active_runs!(engine; 0; "start");
      assert!(!engine.is_tracing_active());
      assert!(
        engine.needs_state_persistence,
        "parallel={parallel}, tracing={tracing}"
      );
      setup
        .collector
        .assert_counter_eq(1, "workflows:matched_logs_total", labels! {});
      engine.maybe_persist(true).await;
      assert!(!engine.needs_state_persistence);
      setup.collector.assert_counter_eq(
        2,
        "workflows:state_persistences_total",
        labels! {"result" => "success"},
      );
      drop(engine);

      let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
      let persisted_state = setup.make_state_store().load().await.unwrap();
      assert_eq!(persisted_state.workflows.len(), 0);
      assert_eq!(persisted_state.active_run_tracing_count, 0);
      let mut engine = setup
        .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
          vec![config],
        ))
        .await;
      assert_eq!(engine.state.workflows[0].runs().len(), 0);
      assert!(!engine.is_tracing_active());
      engine.process_log(TestLog::new("not matching").with_occurred_at(started_at + 3.seconds()));
      assert!(!engine.needs_state_persistence);
    }
  }
}

#[tokio::test]
async fn parallel_duration_expiry_preserves_surviving_run() {
  let terminal = state("terminal");
  let older = state("older").declare_transition(&terminal, rule!(message_equals("finish older")));
  let newer = state("newer").declare_transition(&terminal, rule!(message_equals("finish newer")));
  let start = state("start")
    .declare_transition_with_actions(
      &older,
      rule!(message_equals("start older")),
      &[make_start_tracing_action()],
    )
    .declare_transition_with_actions(
      &newer,
      rule!(message_equals("start newer")),
      &[make_start_tracing_action()],
    );
  let config = WorkflowBuilder::new("workflow", &[&start, &older, &newer, &terminal])
    .with_parallel_execution(Some(3))
    .with_duration_limit(3.seconds())
    .make_config();
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![config.clone()],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);

  engine.process_log(TestLog::new("start older").with_occurred_at(started_at));
  engine.process_log(TestLog::new("start newer").with_occurred_at(started_at + 2.seconds()));
  engine_assert_active_runs!(engine; 0; "newer", "older");
  assert_eq!(engine.state.active_run_tracing_count, 2);
  engine.maybe_persist(true).await;
  assert!(!engine.needs_state_persistence);
  let persisted_state = setup.make_state_store().load().await.unwrap();
  assert_eq!(persisted_state.workflows[0].runs().len(), 2);
  assert_eq!(persisted_state.active_run_tracing_count, 2);

  engine.process_log(TestLog::new("not matching").with_occurred_at(started_at + 4.seconds()));
  engine_assert_active_runs!(engine; 0; "start", "newer");
  assert_eq!(engine.state.active_run_tracing_count, 1);
  assert!(engine.needs_state_persistence);
  setup
    .collector
    .assert_counter_eq(2, "workflows:matched_logs_total", labels! {});
  engine.maybe_persist(true).await;
  assert!(!engine.needs_state_persistence);
  setup.collector.assert_counter_eq(
    2,
    "workflows:state_persistences_total",
    labels! {"result" => "success"},
  );
  drop(engine);

  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let persisted_state = setup.make_state_store().load().await.unwrap();
  assert_eq!(persisted_state.workflows[0].runs().len(), 1);
  assert_eq!(persisted_state.active_run_tracing_count, 1);
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![config],
    ))
    .await;
  engine_assert_active_runs!(engine; 0; "newer");
  assert_eq!(engine.state.active_run_tracing_count, 1);
  assert!(engine.is_tracing_active());

  engine.process_log(TestLog::new("finish newer").with_occurred_at(started_at + 4.seconds()));
  engine_assert_active_runs!(engine; 0; "start");
  assert_eq!(engine.state.active_run_tracing_count, 0);
  assert!(!engine.is_tracing_active());
}

#[tokio::test]
async fn duration_expired_command_does_not_consume_its_cooldown() {
  let terminal = state("terminal");
  let command = state("command").declare_transition(&terminal, workflow_command_rule());
  let start = state("start").declare_transition(&command, rule!(message_equals("start")));
  let config = WorkflowBuilder::new("workflow", &[&start, &command, &terminal])
    .with_duration_limit(1.seconds())
    .make_config();
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![config],
    ))
    .await;
  let started_at = datetime!(2026-01-01 00:00 UTC);
  let expired_at = started_at + 2.seconds();

  engine.process_log(timed_command_log("start", started_at));
  assert_eq!(
    engine
      .process_log(timed_command_log("execute", expired_at))
      .workflow_commands_to_start,
    [] as [WorkflowCommandRequest; 0]
  );

  engine.process_log(timed_command_log("start", expired_at));
  assert_eq!(
    1,
    engine
      .process_log(timed_command_log("execute", expired_at))
      .workflow_commands_to_start
      .len()
  );
}

#[tokio::test]
async fn log_without_destination() {
  let mut a = state("A");
  let b = state("B");

  a = a.declare_transition_with_actions(
    &b,
    rule!(message_equals("foo")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      Some((vec!["continuous_buffer_id"], 100_000)),
      "action",
    )],
  );

  let workflows_engine_config = WorkflowsEngineConfig::new(
    WorkflowsConfiguration::new_with_workflow_configurations(vec![
      WorkflowBuilder::new("1", &[&a, &b]).make_config(),
    ]),
    TinySet::from(["trigger_buffer_id".into()]),
    TinySet::from(["continuous_buffer_id".into()]),
  );

  let setup = Setup::new();

  let mut workflows_engine = setup.make_workflows_engine(workflows_engine_config).await;
  workflows_engine.log_destination_buffer_ids = TinySet::default();

  let result = workflows_engine.process_log(TestLog::new("foo"));

  assert_eq!(
    WorkflowsEngineResult {
      log_destination_buffer_ids: Cow::Owned(TinySet::default()),
      triggered_flush_buffers_action_ids: BTreeSet::from([Cow::Owned(
        FlushBufferId::WorkflowActionId("action".into())
      ),]),
      triggered_flushes_buffer_ids: TinySet::from(["trigger_buffer_id".into()]),
      is_tracing_active: false,
      workflow_debug_state: vec![],
      has_debug_workflows: false,
      logs_to_inject: TinyMap::default(),
      workflow_commands_to_start: vec![],
    },
    result
  );
}

#[tokio::test]
#[allow(clippy::many_single_char_names)]
async fn logs_streaming() {
  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let mut d = state("D");
  let mut e = state("E");
  let mut f = state("F");
  let mut g = state("G");
  let h = state("H");

  a = a.declare_transition_with_actions(
    &b,
    rule!(message_equals("immediate_drop")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      None,
      "immediate_drop",
    )],
  );
  b = b.declare_transition_with_actions(
    &c,
    rule!(message_equals("immediate_upload_no_streaming")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      None,
      "immediate_upload_no_streaming",
    )],
  );
  c = c.declare_transition_with_actions(
    &d,
    rule!(message_equals("immediate_upload_streaming")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      Some((vec!["continuous_buffer_id_2"], 10)),
      "immediate_upload_streaming",
    )],
  );
  d = d.declare_transition_with_actions(
    &e,
    rule!(message_equals("relaunch_upload_no_streaming")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      None,
      "relaunch_upload_no_streaming",
    )],
  );
  e = e.declare_transition_with_actions(
    &f,
    rule!(message_equals("relaunch_upload_no_streaming")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      None,
      "relaunch_upload_no_streaming",
    )],
  );
  f = f.declare_transition_with_actions(
    &g,
    rule!(message_equals("relaunch_upload_streaming")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      Some((vec![], 10)),
      "relaunch_upload_streaming",
    )],
  );
  g = g.declare_transition_with_actions(
    &h,
    rule!(message_equals("relaunch_upload_streaming_2")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      Some((vec![], 10)),
      "relaunch_upload_streaming_2",
    )],
  );

  let workflows_engine_config = WorkflowsEngineConfig::new(
    WorkflowsConfiguration::new_with_workflow_configurations(vec![
      WorkflowBuilder::new("1", &[&a, &b, &c, &d, &e, &f, &g, &h]).make_config(),
    ]),
    TinySet::from(["trigger_buffer_id".into()]),
    TinySet::from([
      "continuous_buffer_id_1".into(),
      "continuous_buffer_id_2".into(),
    ]),
  );

  let setup = Setup::new();

  let mut workflows_engine = setup
    .make_workflows_engine(workflows_engine_config.clone())
    .await;
  workflows_engine.log_destination_buffer_ids = TinySet::from(["trigger_buffer_id".into()]);

  // Emit four logs that results in four flushes of the buffer(s).
  // The logs upload intents for the first two buffer flushes are processed soon immediately after
  // they are posted. The intents for the remaining two buffer flushes don't have a chance to be
  // proceeded until the SDK is shutdown and starts again.

  // Set up the mock logs upload intent server so that it accepts two incoming logs upload intents.
  workflows_engine.set_awaiting_logs_upload_intent_decisions(vec![
    IntentDecision::Drop,
    IntentDecision::UploadImmediately,
    IntentDecision::UploadImmediately,
  ]);

  // This should trigger a flush of a buffer.
  let result = workflows_engine.process_log(TestLog::new("immediate_drop"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["trigger_buffer_id".into()]))
  );

  // Allow the engine to perform logs upload intent and process the response to it (upload
  // immediately).
  workflows_engine.run_once_for_test().await;

  assert_eq!(
    vec![log_upload_intent_request::WorkflowActionUpload {
      workflow_action_ids: vec!["immediate_drop".to_string()],
      ..Default::default()
    }],
    workflows_engine.received_logs_upload_intents()
  );

  setup.collector.assert_counter_eq(
    1,
    "workflows:actions:logs_upload_intent_negotiation_initiations_total",
    labels! {},
  );
  setup.collector.assert_counter_eq(
    1,
    "workflows:actions:flush_buffers_action_initiations_total",
    labels! { "result" => "success" },
  );

  // This should trigger a flush of a buffer.
  let result = workflows_engine.process_log(TestLog::new("immediate_upload_no_streaming"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["trigger_buffer_id".into()]))
  );

  // Allow the engine to perform logs upload intent and process the response to it (upload
  // immediately).
  workflows_engine.run_once_for_test().await;

  assert_eq!(
    vec![
      log_upload_intent_request::WorkflowActionUpload {
        workflow_action_ids: vec!["immediate_drop".to_string()],
        ..Default::default()
      },
      log_upload_intent_request::WorkflowActionUpload {
        workflow_action_ids: vec!["immediate_upload_no_streaming".to_string()],
        ..Default::default()
      }
    ],
    workflows_engine.received_logs_upload_intents()
  );
  assert_eq!(
    workflows_engine.flushed_buffers(),
    vec![TinySet::from(["trigger_buffer_id".into()])],
  );

  setup.collector.assert_counter_eq(
    2,
    "workflows:actions:logs_upload_intent_negotiation_initiations_total",
    labels! {},
  );
  setup.collector.assert_counter_eq(
    2,
    "workflows:actions:flush_buffers_action_initiations_total",
    labels! { "result" => "success" },
  );

  // This should trigger a flush of a buffer that's followed by logs streaming to continuous log
  // buffer.
  let result = workflows_engine.process_log(TestLog::new("immediate_upload_streaming"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["trigger_buffer_id".into()]))
  );

  // Allow the engine to perform logs upload intent and process the response to it (upload
  // immediately).
  workflows_engine.run_once_for_test().await;

  assert_eq!(
    vec![
      log_upload_intent_request::WorkflowActionUpload {
        workflow_action_ids: vec!["immediate_drop".to_string()],
        ..Default::default()
      },
      log_upload_intent_request::WorkflowActionUpload {
        workflow_action_ids: vec!["immediate_upload_no_streaming".to_string()],
        ..Default::default()
      },
      log_upload_intent_request::WorkflowActionUpload {
        workflow_action_ids: vec!["immediate_upload_streaming".to_string()],
        ..Default::default()
      }
    ],
    workflows_engine.received_logs_upload_intents()
  );
  assert_eq!(
    workflows_engine.flushed_buffers(),
    vec![
      TinySet::from(["trigger_buffer_id".into()]),
      TinySet::from(["trigger_buffer_id".into()])
    ],
  );

  setup.collector.assert_counter_eq(
    3,
    "workflows:actions:logs_upload_intent_negotiation_initiations_total",
    labels! {},
  );
  setup.collector.assert_counter_eq(
    3,
    "workflows:actions:flush_buffers_action_initiations_total",
    labels! { "result" => "success" },
  );
  setup.collector.assert_counter_eq(
    1,
    "workflows:actions:streaming_buffers_action_initiations_total",
    labels! { "result" => "success" },
  );

  // This should trigger a flush of a buffer.
  let result = workflows_engine.process_log(TestLog::new("relaunch_upload_no_streaming"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["continuous_buffer_id_2".into()]))
  );

  // The resulting flush buffer action should be ignored as the same flush buffer action was
  // triggered above and related logs upload intent is still in-progress.
  let result = workflows_engine.process_log(TestLog::new("relaunch_upload_no_streaming"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["continuous_buffer_id_2".into()]))
  );

  // This should trigger a flush of a buffer that's followed by logs streaming to continuous log
  // buffer.
  // Processing of this log also confirms that log can be processed even as the engine has pending
  // logs upload intent(s).
  let result = workflows_engine.process_log(TestLog::new("relaunch_upload_streaming"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["continuous_buffer_id_2".into()]))
  );

  // Confirm that the state of the workflows engine is as expected prior to engine's shutdown.

  // Two of the triggered flush buffers actions are awaiting corresponding logs upload intents to be
  // processed.
  assert_eq!(workflows_engine.state.pending_flush_actions.len(), 2);

  // One logs streaming action is active.
  assert_eq!(workflows_engine.state.streaming_actions.len(), 1);

  // Make sure that workflows state was persisted to disk.
  assert!(workflows_engine.needs_state_persistence);
  workflows_engine.maybe_persist(false).await;
  assert!(!workflows_engine.needs_state_persistence);

  // Simulate relaunch of the app and a fresh configuration of the SDK.
  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);

  let mut workflows_engine = setup.make_workflows_engine(workflows_engine_config).await;
  workflows_engine.log_destination_buffer_ids = TinySet::from(["trigger_buffer_id".into()]);

  workflows_engine.set_awaiting_logs_upload_intent_decisions(vec![
    IntentDecision::UploadImmediately,
    IntentDecision::UploadImmediately,
  ]);

  let result = workflows_engine.process_log(TestLog::new("test log"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["continuous_buffer_id_2".into()]))
  );

  // Allow the engine to perform logs upload intent and process the response to it (upload
  // immediately).
  workflows_engine.run_once_for_test().await;

  assert_eq!(
    vec![
      log_upload_intent_request::WorkflowActionUpload {
        workflow_action_ids: vec!["relaunch_upload_no_streaming".to_string()],
        ..Default::default()
      },
      log_upload_intent_request::WorkflowActionUpload {
        workflow_action_ids: vec!["relaunch_upload_streaming".to_string()],
        ..Default::default()
      },
    ],
    workflows_engine.received_logs_upload_intents()
  );
  assert_eq!(
    workflows_engine.flushed_buffers(),
    vec![TinySet::from(["trigger_buffer_id".into()])],
  );

  setup.collector.assert_counter_eq(
    0,
    "workflows:actions:streaming_buffers_action_initiations_total",
    labels! { "result" => "success" },
  );

  let result = workflows_engine.process_log(TestLog::new("test log"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["continuous_buffer_id_2".into()]))
  );

  // Allow the engine to perform logs upload intent and process the response to it (upload
  // immediately).
  workflows_engine.run_once_for_test().await;

  assert_eq!(
    vec![
      log_upload_intent_request::WorkflowActionUpload {
        workflow_action_ids: vec!["relaunch_upload_no_streaming".to_string()],
        ..Default::default()
      },
      log_upload_intent_request::WorkflowActionUpload {
        workflow_action_ids: vec!["relaunch_upload_streaming".to_string()],
        ..Default::default()
      },
    ],
    workflows_engine.received_logs_upload_intents()
  );
  assert_eq!(
    workflows_engine.flushed_buffers(),
    vec![
      TinySet::from(["trigger_buffer_id".into()]),
      TinySet::from(["trigger_buffer_id".into()])
    ],
  );

  // This re-triggers `relaunch_upload_streaming` flush and stream logs action but is ignored by the
  // system as the previous action with the same ID is still streaming logs.
  let result = workflows_engine.process_log(TestLog::new("relaunch_upload_streaming"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from([
      "continuous_buffer_id_2".into(),
      "continuous_buffer_id_1".into(),
    ]))
  );

  // No change in below assertions as compared to the previous assertions comparing received logs
  // upload intents and flushed buffers.
  assert_eq!(
    vec![
      log_upload_intent_request::WorkflowActionUpload {
        workflow_action_ids: vec!["relaunch_upload_no_streaming".to_string()],
        ..Default::default()
      },
      log_upload_intent_request::WorkflowActionUpload {
        workflow_action_ids: vec!["relaunch_upload_streaming".to_string()],
        ..Default::default()
      },
    ],
    workflows_engine.received_logs_upload_intents()
  );
  assert_eq!(
    workflows_engine.flushed_buffers(),
    vec![
      TinySet::from(["trigger_buffer_id".into()]),
      TinySet::from(["trigger_buffer_id".into()])
    ],
  );
  workflows_engine.complete_flushes();

  setup.collector.assert_counter_eq(
    1,
    "workflows:actions:streaming_buffers_action_initiations_total",
    labels! { "result" => "success" },
  );

  workflows_engine.session_id = "bar_session".to_string();

  // Streaming is disabled as a log with a new session ID was emitted.
  let result = workflows_engine.process_log(TestLog::new("test log"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["trigger_buffer_id".into()]))
  );

  assert!(workflows_engine.state.pending_flush_actions.is_empty());
  assert_eq!(
    workflows_engine.state.streaming_actions,
    [] as [StreamingBuffersAction; 0]
  );

  // Make sure that workflows state was persisted to disk.
  assert!(workflows_engine.needs_state_persistence);
  workflows_engine.maybe_persist(false).await;
  assert!(!workflows_engine.needs_state_persistence);
}

#[tokio::test]
async fn restored_workflow_streaming_waits_for_durable_flush_completion() {
  let mut a = state("A");
  let b = state("B");

  a = a.declare_transition_with_actions(
    &b,
    rule!(message_equals("start_streaming")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      Some((vec!["continuous_buffer_id"], 1)),
      "workflow_streaming",
    )],
  );

  let workflows_engine_config = WorkflowsEngineConfig::new(
    WorkflowsConfiguration::new_with_workflow_configurations(vec![
      WorkflowBuilder::new("1", &[&a, &b]).make_config(),
    ]),
    TinySet::from(["trigger_buffer_id".into()]),
    TinySet::from(["continuous_buffer_id".into()]),
  );

  let setup = Setup::new();

  let mut workflows_engine = setup
    .make_workflows_engine(workflows_engine_config.clone())
    .await;
  workflows_engine.log_destination_buffer_ids = TinySet::from(["trigger_buffer_id".into()]);
  workflows_engine
    .set_awaiting_logs_upload_intent_decisions(vec![IntentDecision::UploadImmediately]);

  workflows_engine.process_log(TestLog::new("start_streaming"));
  workflows_engine.run_once_for_test().await;
  workflows_engine.maybe_persist(false).await;

  let restored_pending_flush_state = Arc::new(ProcessLocalPendingFlushState::default());
  let flush_id = FlushBufferId::WorkflowActionId("workflow_streaming".into());
  restored_pending_flush_state.mark_pending(flush_id.clone());

  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let mut workflows_engine = setup
    .make_workflows_engine_with_flush_completion_tracker(
      workflows_engine_config,
      restored_pending_flush_state.clone(),
    )
    .await;
  workflows_engine.log_destination_buffer_ids = TinySet::from(["trigger_buffer_id".into()]);

  let result = workflows_engine.process_log(TestLog::new("ordinary log"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["continuous_buffer_id".into()]))
  );
  assert_eq!(1, workflows_engine.state.streaming_actions.len());

  let result = workflows_engine.process_log(TestLog::new("ordinary log"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["continuous_buffer_id".into()]))
  );
  assert_eq!(1, workflows_engine.state.streaming_actions.len());

  restored_pending_flush_state.mark_completed(&flush_id);

  let result = workflows_engine.process_log(TestLog::new("ordinary log"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["trigger_buffer_id".into()]))
  );
  assert_eq!(
    workflows_engine.state.streaming_actions,
    [] as [StreamingBuffersAction; 0]
  );
}

#[tokio::test]
async fn restored_remote_streaming_waits_for_durable_flush_completion() {
  let workflows_engine_config = WorkflowsEngineConfig::new(
    WorkflowsConfiguration::new_with_workflow_configurations(vec![]),
    TinySet::from(["trigger_buffer_id".into()]),
    TinySet::from(["continuous_buffer_id".into()]),
  );

  let setup = Setup::new();

  let mut workflows_engine = setup
    .make_workflows_engine(workflows_engine_config.clone())
    .await;
  workflows_engine.log_destination_buffer_ids = TinySet::from(["trigger_buffer_id".into()]);

  assert!(workflows_engine.start_remote_flush_streaming(
    "remote_streaming".into(),
    BTreeSet::from(["trigger_buffer_id".to_string()]),
    "session-1",
    TriggerUploadStreaming {
      destination_buffer_ids: vec!["continuous_buffer_id".to_string()],
      max_logs_count: Some(1),
    },
  ));
  workflows_engine.maybe_persist(false).await;

  let restored_pending_flush_state = Arc::new(ProcessLocalPendingFlushState::default());
  let flush_id = FlushBufferId::RemoteCommand("remote_streaming".into());
  restored_pending_flush_state.mark_pending(flush_id.clone());

  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let mut workflows_engine = setup
    .make_workflows_engine_with_flush_completion_tracker(
      workflows_engine_config,
      restored_pending_flush_state.clone(),
    )
    .await;
  workflows_engine.log_destination_buffer_ids = TinySet::from(["trigger_buffer_id".into()]);

  let result = workflows_engine.process_log(TestLog::new("ordinary log"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["continuous_buffer_id".into()]))
  );
  assert_eq!(1, workflows_engine.state.streaming_actions.len());

  let result = workflows_engine.process_log(TestLog::new("ordinary log"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["continuous_buffer_id".into()]))
  );
  assert_eq!(1, workflows_engine.state.streaming_actions.len());

  restored_pending_flush_state.mark_completed(&flush_id);

  let result = workflows_engine.process_log(TestLog::new("ordinary log"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["trigger_buffer_id".into()]))
  );
  assert_eq!(
    workflows_engine.state.streaming_actions,
    [] as [StreamingBuffersAction; 0]
  );
}

#[tokio::test]
async fn engine_tracks_new_sessions() {
  let setup = Setup::new();

  let workflows_engine_config = WorkflowsEngineConfig::new(
    WorkflowsConfiguration::new_with_workflow_configurations(vec![]),
    TinySet::from(["trigger_buffer_id".into()]),
    TinySet::from(["continuous_buffer_id".into()]),
  );

  let mut workflows_engine = setup
    .make_workflows_engine(workflows_engine_config.clone())
    .await;

  workflows_engine.process_log(TestLog::new("foo"));
  workflows_engine.process_log(TestLog::new("foo"));
  assert_eq!(workflows_engine.stats.sessions_total.get(), 1);
  assert_eq!(workflows_engine.stats.session_thrashes_total.get(), 0);

  workflows_engine.session_id = "new session ID".to_string();

  workflows_engine.process_log(TestLog::new("foo"));
  workflows_engine.process_log(TestLog::new("foo"));
  assert_eq!(workflows_engine.stats.sessions_total.get(), 2);
  assert_eq!(workflows_engine.stats.session_thrashes_total.get(), 0);

  workflows_engine.session_id = "foo_session".to_string();
  workflows_engine.process_log(TestLog::new("foo"));
  assert_eq!(workflows_engine.stats.sessions_total.get(), 3);
  assert_eq!(workflows_engine.stats.session_thrashes_total.get(), 1);

  workflows_engine.session_id = "new session ID".to_string();
  workflows_engine.process_log(TestLog::new("foo"));
  assert_eq!(workflows_engine.stats.sessions_total.get(), 4);
  assert_eq!(workflows_engine.stats.session_thrashes_total.get(), 2);
}

#[tokio::test]
#[allow(clippy::many_single_char_names)]
async fn engine_does_not_purge_pending_actions_on_session_id_change() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition_with_actions(
    &b,
    rule!(message_equals("foo")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      Some((vec!["continuous_buffer_id"], 10)),
      "eventually_upload",
    )],
  );
  b = b.declare_transition(&c, rule!(message_equals("bar")));

  let setup = Setup::new();

  let workflows_engine_config = WorkflowsEngineConfig::new(
    WorkflowsConfiguration::new_with_workflow_configurations(vec![
      WorkflowBuilder::new("1", &[&a, &b, &c]).make_config(),
    ]),
    TinySet::from(["trigger_buffer_id".into()]),
    TinySet::from(["continuous_buffer_id".into()]),
  );

  let mut workflows_engine = setup
    .make_workflows_engine(workflows_engine_config.clone())
    .await;
  workflows_engine.log_destination_buffer_ids = TinySet::from(["trigger_buffer_id".into()]);

  // Set up no responses so that the actions continue to wait for the server's response.
  workflows_engine.set_awaiting_logs_upload_intent_decisions(vec![]);

  // The log below should trigger a buffer flush.
  let result = workflows_engine.process_log(TestLog::new("foo"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["trigger_buffer_id".into()]))
  );

  // The log below doesn't trigger a buffer flush, but it's emitted with a new session ID, which
  // should trigger a partial cleanup of the engine's state. It's worth noting that 'pending
  // actions' should not be cleared.
  workflows_engine.session_id = "new session ID".to_string();
  let result = workflows_engine.process_log(TestLog::new("not triggering"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["trigger_buffer_id".into()]))
  );

  // Confirm that the pending action was not cleaned up.
  assert_eq!(1, workflows_engine.state.pending_flush_actions.len());

  // Make sure that the engine's state is persisted to disk.
  assert!(workflows_engine.needs_state_persistence);
  workflows_engine.maybe_persist(false).await;
  assert!(!workflows_engine.needs_state_persistence);

  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);

  let mut workflows_engine = setup.make_workflows_engine(workflows_engine_config).await;
  workflows_engine.session_id = "new session ID".to_string();
  workflows_engine.log_destination_buffer_ids = TinySet::from(["trigger_buffer_id".into()]);

  workflows_engine
    .set_awaiting_logs_upload_intent_decisions(vec![IntentDecision::UploadImmediately]);

  workflows_engine.run_once_for_test().await;

  assert_eq!(
    vec![log_upload_intent_request::WorkflowActionUpload {
      workflow_action_ids: vec!["eventually_upload".to_string()],
      ..Default::default()
    },],
    workflows_engine.received_logs_upload_intents()
  );
  assert_eq!(
    workflows_engine.flushed_buffers(),
    vec![TinySet::from(["trigger_buffer_id".into()])],
  );
  workflows_engine.complete_flushes();

  let result = workflows_engine.process_log(TestLog::new("not triggering"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["trigger_buffer_id".into()]))
  );

  setup.collector.assert_counter_eq(
    1,
    "workflows:actions:streaming_buffers_action_initiations_total",
    labels! { "result" => "success" },
  );
  setup.collector.assert_counter_eq(
    1,
    "workflows:actions:streaming_buffers_action_completions_total",
    labels! { "type" => "session_changed" },
  );
}

#[tokio::test]
#[allow(clippy::many_single_char_names)]
async fn engine_continues_to_stream_upload_not_complete() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition_with_actions(
    &b,
    rule!(message_equals("foo")),
    &[make_flush_buffers_action(
      &["trigger_buffer_id"],
      Some((vec!["continuous_buffer_id"], 10)),
      "eventually_upload",
    )],
  );
  b = b.declare_transition(&c, rule!(message_equals("bar")));

  let setup = Setup::new();

  let workflows_engine_config = WorkflowsEngineConfig::new(
    WorkflowsConfiguration::new_with_workflow_configurations(vec![
      WorkflowBuilder::new("1", &[&a, &b, &c]).make_config(),
    ]),
    TinySet::from(["trigger_buffer_id".into()]),
    TinySet::from(["continuous_buffer_id".into()]),
  );

  let mut workflows_engine = setup
    .make_workflows_engine(workflows_engine_config.clone())
    .await;
  workflows_engine.log_destination_buffer_ids = TinySet::from(["trigger_buffer_id".into()]);

  // Allow the intent to go through which should trigger an upload.
  workflows_engine
    .set_awaiting_logs_upload_intent_decisions(vec![IntentDecision::UploadImmediately]);

  // The log below should trigger a buffer flush.
  let result = workflows_engine.process_log(TestLog::new("foo"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["trigger_buffer_id".into()]))
  );

  log::info!("Running the engine for the first time.");
  workflows_engine.run_once_for_test().await;
  log::info!("after Running the engine for the first time.");

  assert_eq!(
    vec![log_upload_intent_request::WorkflowActionUpload {
      workflow_action_ids: vec!["eventually_upload".to_string()],
      ..Default::default()
    },],
    workflows_engine.received_logs_upload_intents()
  );
  assert_eq!(
    workflows_engine.flushed_buffers(),
    vec![TinySet::from(["trigger_buffer_id".into()])],
  );

  // Verify that we have transitioned to streaming.
  let result = workflows_engine.process_log(TestLog::new("streamed"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["continuous_buffer_id".into()]))
  );

  // Change the session. This would typically cause the engine to stop streaming, but we haven't
  // signaled that the upload is complete yet so the streaming action remains active.
  workflows_engine.session_id = "new session ID".to_string();
  let result = workflows_engine.process_log(TestLog::new("streamed"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["continuous_buffer_id".into()]))
  );

  workflows_engine.complete_flushes();

  // Now that the uploads have been completed, we'll be able to stop the streaming actions and
  // start routing logs back to the original buffer.
  let result = workflows_engine.process_log(TestLog::new("not streamed"));
  assert_eq!(
    result.log_destination_buffer_ids,
    Cow::Owned(TinySet::from(["trigger_buffer_id".into()]))
  );

  setup.collector.assert_counter_eq(
    1,
    "workflows:actions:streaming_buffers_action_initiations_total",
    labels! { "result" => "success" },
  );
  setup.collector.assert_counter_eq(
    1,
    "workflows:actions:streaming_buffers_action_completions_total",
    labels! { "type" => "session_changed" },
  );
}

#[tokio::test]
#[allow(clippy::cognitive_complexity)]
#[allow(clippy::many_single_char_names)]
async fn creating_new_runs_after_first_log_processing() {
  let mut a = state("A");
  let b = state("B");
  let mut c = state("C");
  let mut d = state("D");
  let e = state("E");

  a = a.declare_transition(
    &b,
    rule!(
      or(vec![
        message_equals("foo"),
        field_equals("key", "value"),
      ]); times 100),
  );
  c = c.declare_transition(&d, rule!(message_equals("bar")));
  d = d.declare_transition(
    &e,
    rule!(or(vec![
      message_equals("zar"),
      field_equals("key", "value"),
    ])),
  );

  let setup = Setup::new();

  // This test assumes that internally `workflows_engine` iterates
  // over the list of its workflows in order.
  let mut workflows_engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![
        WorkflowBuilder::new("1", &[&c, &d, &e]).make_config(),
        WorkflowBuilder::new("2", &[&a, &b]).make_config(),
      ],
    ))
    .await;
  assert_eq!(workflows_engine.state.workflows[0].runs(), []);
  assert_eq!(workflows_engine.state.workflows[1].runs(), []);

  workflows_engine.process_log(TestLog::new("bar"));
  engine_assert_active_runs!(workflows_engine; 0; "D");
  engine_assert_active_runs!(workflows_engine; 1; "A");

  // * State "A" matches log but does not advance as its transition requires 100 matches.
  workflows_engine.process_log(TestLog::new("foo"));
  engine_assert_active_runs!(workflows_engine; 0; "C", "D");
  engine_assert_active_runs!(workflows_engine; 1; "A");

  // * States "D" (workflow #1) and "A" (workflow #2) match a log with (key => value) tag.
  // * State "D" advances to a final state "E" and the run is completed. The number of traversals
  //   goes from 3 to 2 and we are below traversals count limit.
  // * Before workflows engine starts processing workflow #2 (the one state "A") it checks whether
  //   the workflow needs a new run (in an initial state). It happens that a new run is needed so a
  //   run with initial state "A" is added to workflow #2.
  // * We process workflow #2. Both of its runs are in state "A" and match a log but do not advance
  //   as a transition requires 100 matches.
  workflows_engine
    .process_log(TestLog::new("not matching message").with_tags(labels!("key" => "value")));
  engine_assert_active_runs!(workflows_engine; 0; "C");
  engine_assert_active_runs!(workflows_engine; 1; "A", "A");

  // In exclusive mode we will not make any new runs because both workflows have runs in the
  // initial state. With no matches and no traversals we stay under the limit.
  workflows_engine.process_log(TestLog::new("not matching message"));
  engine_assert_active_runs!(workflows_engine; 0; "C");
  engine_assert_active_runs!(workflows_engine; 1; "A", "A");
}

#[tokio::test]
async fn workflows_state_is_purged_when_session_id_changes() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition(&b, rule!(message_equals("foo"); times 10));
  b = b.declare_transition(&c, rule!(message_equals("bar")));

  let engine_config = WorkflowsEngineConfig::new_with_workflow_configurations(vec![
    WorkflowBuilder::new("1", &[&a, &b, &c]).make_config(),
  ]);

  let setup = Setup::new();
  let mut workflows_engine = setup.make_workflows_engine(engine_config.clone()).await;

  // Session ID is empty on first engine initialization.
  assert_eq!(workflows_engine.state.session_id, "");
  // No traversals as no log has been processed yet.
  assert_eq!(workflows_engine.state.workflows[0].runs(), []);

  workflows_engine.process_log(TestLog::new("foo").with_session("foo_session"));

  // Session ID captured from a process log.
  assert_eq!("foo_session", workflows_engine.state.session_id);
  assert!(workflows_engine.needs_state_persistence);

  workflows_engine.maybe_persist(false).await;
  assert!(!workflows_engine.needs_state_persistence);

  let setup = Setup::new_with_sdk_directory(&setup.sdk_directory);
  let mut workflows_engine = setup.make_workflows_engine(engine_config).await;

  // Read saved session ID from disk.
  assert_eq!("foo_session", workflows_engine.state.session_id);
  // Read saved workflow state from disk.
  engine_assert_active_runs!(workflows_engine; 0; "A");

  // Process a log with a new session ID.
  workflows_engine.process_log(TestLog::new("bar").with_session("bar_session"));

  // Session ID changed.
  assert_eq!("bar_session", workflows_engine.state.session_id);
  engine_assert_active_runs!(workflows_engine; 0; "A");

  assert!(workflows_engine.needs_state_persistence);
  workflows_engine.maybe_persist(false).await;
  assert!(!workflows_engine.needs_state_persistence);

  // State was updated.
  assert_eq!(workflows_engine.state.session_id, "bar_session",);
  assert_eq!(1, workflows_engine.state.workflows.len());
  assert!(workflows_engine.state.pending_flush_actions.is_empty());
  assert_eq!(
    workflows_engine.state.streaming_actions,
    [] as [StreamingBuffersAction; 0]
  );
  // No need to persist state as state file was removed already. The
  // only thing that needs storing is `session_ID` but having no session ID
  // stored on a disk is fine.
  assert!(!workflows_engine.needs_state_persistence);
  // In memory state was cleared.
  assert!(
    workflows_engine
      .state
      .workflows
      .iter()
      .all(Workflow::is_in_initial_state)
  );
}

#[tokio::test]
#[allow(clippy::cognitive_complexity)]
#[allow(clippy::many_single_char_names)]
async fn test_traversals_count_tracking() {
  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let d = state("D");
  let mut e = state("E");
  let f = state("F");

  a = a.declare_transition(&b, rule!(message_equals("foo")));

  // First branch.
  b = b.declare_transition(&c, rule!(message_equals("bar")));
  c = c.declare_transition(&d, rule!(message_equals("car")));

  // Second branch.
  b = b.declare_transition(&e, rule!(message_equals("dar")));
  e = e.declare_transition(&f, rule!(message_equals("far")));

  let workflow = WorkflowBuilder::new("1", &[&a, &b, &c, &d, &e, &f]).make_config();
  let setup = Setup::new();

  let engine_config = WorkflowsEngineConfig::new_with_workflow_configurations(vec![workflow]);
  let mut engine = setup.make_workflows_engine(engine_config.clone()).await;

  engine.process_log(TestLog::new("foo"));
  assert_eq!(1, engine.state.workflows[0].runs().len());
  engine_assert_active_runs!(engine; 0; "B");

  // Log is matched and workflow moves to state "B".
  engine.process_log(TestLog::new("foo"));
  assert_eq!(1, engine.state.workflows[0].runs().len());
  engine_assert_active_runs!(engine; 0; "B");

  // * A new initial state run is created and added to the beginning of runs list.
  // * Log is matched and workflow moves to state "C".
  engine.process_log(TestLog::new("bar"));
  assert_eq!(2, engine.state.workflows[0].runs().len());
  engine_assert_active_runs!(engine; 0; "A", "C");

  // Log is not matched.
  engine.process_log(TestLog::new("dar"));
  assert_eq!(2, engine.state.workflows[0].runs().len());
  engine_assert_active_runs!(engine; 0; "A", "C");

  // Log is matched and workflow is reset to its initial state.
  engine.process_log(TestLog::new("foo"));
  assert_eq!(1, engine.state.workflows[0].runs().len());
  engine_assert_active_runs!(engine; 0; "B");

  // * A new initial state run is created and added to the beginning of runs list.
  // * Log is matched by the run that's not in an initial state and the run advances to state `C`.
  engine.process_log(TestLog::new("bar"));
  assert_eq!(2, engine.state.workflows[0].runs().len());
  engine_assert_active_runs!(engine; 0; "A", "C");

  // Log is matched and the more advanced run moves to final state "D" and completes.
  engine.process_log(TestLog::new("car"));
  engine_assert_active_runs!(engine; 0; "A");

  // Log is not matched.
  engine.process_log(TestLog::new("foo"));
  assert_eq!(1, engine.state.workflows[0].runs().len());
  engine_assert_active_runs!(engine; 0; "B");

  // Log is matched and workflow moves to state "B".
  engine.process_log(TestLog::new("foo"));
  assert_eq!(1, engine.state.workflows[0].runs().len());
  engine_assert_active_runs!(engine; 0; "B");

  // * A new initial state run is created and added to the beginning of runs list.
  // * Log is matched and workflow moves to "E" state.
  engine.process_log(TestLog::new("dar"));
  assert_eq!(2, engine.state.workflows[0].runs().len());
  engine_assert_active_runs!(engine; 0; "A", "E");

  // Log is matched and workflow moves to final state "F" and completes.
  engine.process_log(TestLog::new("far"));
  engine_assert_active_runs!(engine; 0; "A");

  // Log is not matched.
  engine.process_log(TestLog::new("no match"));
  engine_assert_active_runs!(engine; 0; "A");

  // Checks that the traversal count does not change if we get update
  // with the same workflow.
  engine.update(engine_config.clone());
  engine_assert_active_runs!(engine; 0; "A");

  // Check that traversals count goes to 0 if empty update happens.
  engine.update(WorkflowsEngineConfig::new_with_workflow_configurations(
    vec![],
  ));
  assert_eq!(engine.state.workflows, [] as [Workflow; 0]);

  // Check that traversals stay zero at since no log has been processed yet.
  engine.update(engine_config);
  assert_eq!(engine.state.workflows[0].runs(), []);

  // A traversal is created to process an incoming log that's not matched.
  engine.process_log(TestLog::new("no match"));
  engine_assert_active_runs!(engine; 0; "A");
}

#[tokio::test]
#[allow(clippy::cognitive_complexity)]
async fn test_exclusive_workflow_state_reset() {
  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let d = state("D");

  a = a.declare_transition(&b, rule!(message_equals("foo")));
  b = b.declare_transition(&c, rule!(message_equals("bar")));
  c = c.declare_transition(&d, rule!(message_equals("dar")));

  let workflow = WorkflowBuilder::new("1", &[&a, &b, &c, &d]).make_config();
  let setup = Setup::new();

  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![workflow],
    ))
    .await;

  // The log matches the transition coming out of the currently active node and workflow moves to
  // state `B`.
  engine.process_log(TestLog::new("foo"));
  engine_assert_active_runs!(engine; 0; "B");

  // * A new initial state run is created and added to the beginning of runs list so that the
  //   workflow has a run that's in an initial state.
  // * The log matches the transition coming out of the currently active node and workflow moves to
  //   state `C`.
  engine.process_log(TestLog::new("bar"));
  engine_assert_active_runs!(engine; 0; "A", "C");

  // The log is not matched by any of the runs.
  engine.process_log(TestLog::new("not matching"));
  engine_assert_active_runs!(engine; 0;  "A", "C");

  // * The log is not matched by the run that's not in an initial state.
  // * The log is matched by the run that's in an initial state. That causes the state advancement
  //   of the run and the removal of the other run.
  engine.process_log(TestLog::new("foo"));
  engine_assert_active_runs!(engine; 0; "B");
}

#[tokio::test]
#[allow(clippy::many_single_char_names)]
#[allow(clippy::cognitive_complexity)]
async fn test_exclusive_workflow_potential_fork() {
  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let mut d = state("D");
  let e = state("E");

  a = a.declare_transition(&b, rule!(message_equals("foo")));
  b = b.declare_transition(&c, rule!(message_equals("bar")));
  c = c.declare_transition(&d, rule!(message_equals("foo")));
  d = d.declare_transition(&e, rule!(message_equals("zar")));

  let workflow = WorkflowBuilder::new("1", &[&a, &b, &c, &d, &e]).make_config();
  let setup = Setup::new();

  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![workflow],
    ))
    .await;

  // The log matches and workflow moves to state B.
  engine.process_log(TestLog::new("foo"));
  engine_assert_active_runs!(engine; 0; "B");

  // * A new run is created and added to the beginning of runs list so that the workflow has a run
  //   that's in an initial state.
  // * The log matches and workflow moves to state C.
  engine.process_log(TestLog::new("bar"));
  engine_assert_active_runs!(engine; 0; "A", "C");

  // The log matches transition from state `C` to `D` and at the same it matches the transition from
  // an initial state `A` to `B`. In this case, the workflow advances using `C` to `D` transition.
  engine.process_log(TestLog::new("foo"));
  engine_assert_active_runs!(engine; 0; "A", "D");
}

#[tokio::test]
async fn export_browser_histogram_fixture() {
  use bd_proto::protos::workflow::workflow as workflow_proto;
  use protobuf::Message as _;
  use serde_json::json;

  let terminal = state("terminal");
  let start = state("start").declare_transition_with_actions(
    &terminal,
    rule!(message_equals("sample")),
    &[make_emit_histogram_action(
      "sample_duration_ms",
      extract_metric_value("duration_ms"),
      vec![metric_tag("source", "web")],
    )],
  );
  let proto = WorkflowBuilder::new("native-histogram", &[&start, &terminal]).build();
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![Config::new(proto.clone(), WorkflowDebugMode::None).unwrap()],
    ))
    .await;
  engine.process_log(TestLog::new("ignore"));
  engine.process_log(TestLog::new("sample").with_tags(labels! { "duration_ms" => "2.5" }));
  setup.collector.assert_workflow_histogram_observed(
    2.5,
    "sample_duration_ms",
    labels! { "source" => "web" },
  );

  if let Ok(path) = std::env::var("BROWSER_HISTOGRAM_FIXTURE_OUT") {
    let wire = workflow_proto::WorkflowsConfiguration {
      workflows: vec![proto],
      ..Default::default()
    };
    std::fs::write(
      path,
      serde_json::to_vec_pretty(&json!({
        "source": "bd-workflows/src/engine_test.rs::export_browser_histogram_fixture",
        "workflowBytesBase64": base64::engine::general_purpose::STANDARD.encode(wire.write_to_bytes().unwrap()),
        "steps": [
          {"message":"ignore", "fields":{}, "actions":[]},
          {"message":"sample", "fields":{"duration_ms":"2.5"}, "actions":["histogram:sample_duration_ms:2.5"]},
        ],
      }))
      .unwrap(),
    )
    .unwrap();
  }
}

fn sankey_workflow_proto() -> bd_proto::protos::workflow::workflow::Workflow {
  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let d = state("D");

  let b_clone = b.clone();

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("foo")),
    &[sankey_value!(fixed "sankey" => "first_extracted", counts_toward_limit false)],
  );
  b = b.declare_transition_with_extractions(
    &c,
    rule!(message_equals("bar")),
    &[sankey_value!(extract_field "sankey" => "field_to_extract_key", counts_toward_limit false)],
  );
  b = b.declare_transition_with_extractions(
    &b_clone,
    rule!(message_equals("bar_loop")),
    &[sankey_value!(fixed "sankey" => "loop", counts_toward_limit true)],
  );
  c = c.declare_transition_with_actions(
    &d,
    rule!(message_equals("dar")),
    &[make_emit_sankey_action(
      "sankey",
      2,
      vec![
        extract_metric_tag("field_to_extract_from", "extracted_field"),
        metric_tag("fixed_field", "fixed_value"),
      ],
    )],
  );

  WorkflowBuilder::new("1", &[&a, &b, &c, &d]).build()
}

fn sankey_workflow() -> crate::config::Config {
  Config::new(sankey_workflow_proto(), WorkflowDebugMode::None).unwrap()
}

#[tokio::test]
async fn export_browser_sankey_fixture() {
  use bd_proto::protos::workflow::workflow as workflow_proto;
  use protobuf::Message as _;
  use serde_json::json;

  let proto = sankey_workflow_proto();
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![Config::new(proto.clone(), WorkflowDebugMode::None).unwrap()],
    ))
    .await;
  engine
    .hooks
    .lock()
    .awaiting_sankey_upload_intent_decisions
    .push(Some(IntentDecision::UploadImmediately));
  let steps = [
    ("foo", None),
    ("bar_loop", None),
    ("bar_loop", None),
    ("bar_loop", None),
    (
      "bar",
      Some(("field_to_extract_key", "field_to_extract_value")),
    ),
    ("dar", Some(("field_to_extract_from", "extracted_value"))),
  ];
  for (message, tag) in steps {
    let log = match tag {
      Some((key, value)) => TestLog::new(message).with_tags(labels! { key => value }),
      None => TestLog::new(message),
    };
    engine.process_log(log);
  }
  1.milliseconds().sleep().await;
  let upload = engine.hooks.lock().sankey_uploads[0].clone();
  let nodes: Vec<_> = upload
    .nodes
    .iter()
    .map(|node| node.extracted_value.clone())
    .collect();
  assert_eq!(upload.id, "sankey");
  assert_eq!(
    nodes,
    ["first_extracted", "loop", "loop", "field_to_extract_value"]
  );

  if let Ok(path) = std::env::var("BROWSER_SANKEY_FIXTURE_OUT") {
    let wire = workflow_proto::WorkflowsConfiguration {
      workflows: vec![proto],
      ..Default::default()
    };
    std::fs::write(
      path,
      serde_json::to_vec_pretty(&json!({
        "source": "bd-workflows/src/engine_test.rs::export_browser_sankey_fixture",
        "workflowBytesBase64": base64::engine::general_purpose::STANDARD.encode(wire.write_to_bytes().unwrap()),
        "steps": [
          {"message":"foo", "fields":{}},
          {"message":"bar_loop", "fields":{}},
          {"message":"bar_loop", "fields":{}},
          {"message":"bar_loop", "fields":{}},
          {"message":"bar", "fields":{"field_to_extract_key":"field_to_extract_value"}},
          {"message":"dar", "fields":{"field_to_extract_from":"extracted_value"}},
        ],
        "sankey": {"id":upload.id, "pathId":upload.path_id, "nodes":nodes},
      }))
      .unwrap(),
    )
    .unwrap();
  }
}

#[allow(clippy::many_single_char_names)]
#[tokio::test]
async fn generate_log_multiple() {
  let setup = Setup::new();

  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let mut d = state("D");
  let mut e = state("E");
  let f = state("F");
  let g = state("G");

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("foo")),
    &[make_save_timestamp_extraction("timestamp1")],
  );

  b = b.declare_transition_with_extractions(
    &c,
    rule!(message_equals("bar")),
    &[make_save_timestamp_extraction("timestamp2")],
  );

  c = c.declare_transition_with_all(
    &d,
    rule!(message_equals("baz")),
    &[make_generate_log_action_proto(
      "message1",
      &[(
        "duration",
        TestFieldType::Subtract(
          TestFieldRef::SavedTimestampId("timestamp2"),
          TestFieldRef::SavedTimestampId("timestamp1"),
        ),
      )],
      "id1",
      LogType::NORMAL,
    )],
    &[make_save_timestamp_extraction("timestamp3")],
  );

  c = c.declare_transition_with_all(
    &e,
    rule!(message_equals("baz")),
    &[make_generate_log_action_proto(
      "message2",
      &[(
        "duration",
        TestFieldType::Subtract(
          TestFieldRef::SavedTimestampId("timestamp3"),
          TestFieldRef::SavedTimestampId("timestamp1"),
        ),
      )],
      "id2",
      LogType::NORMAL,
    )],
    &[make_save_timestamp_extraction("timestamp3")],
  );

  d = d.declare_transition_with_actions(
    &f,
    rule!(field_equals("_generate_log_id", "id1")),
    &[make_emit_counter_action(
      "foo_metric",
      extract_metric_value("duration"),
      vec![],
    )],
  );

  e = e.declare_transition_with_actions(
    &g,
    rule!(field_equals("_generate_log_id", "id2")),
    &[make_emit_counter_action(
      "bar_metric",
      extract_metric_value("duration"),
      vec![],
    )],
  );

  let workflow = WorkflowBuilder::new("1", &[&a, &b, &c, &d, &e, &f, &g]).make_config();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![workflow],
    ))
    .await;
  let result =
    engine.process_log(TestLog::new("foo").with_occurred_at(datetime!(2023-01-01 00:00:00 UTC)));
  assert!(result.logs_to_inject.is_empty());
  let result =
    engine.process_log(TestLog::new("bar").with_occurred_at(datetime!(2023-01-01 00:00:01 UTC)));
  assert!(result.logs_to_inject.is_empty());
  let result =
    engine.process_log(TestLog::new("baz").with_occurred_at(datetime!(2023-01-01 00:00:02 UTC)));
  assert_eq!(
    result.logs_to_inject.into_values().collect_vec(),
    vec![
      Log {
        log_level: log_level::DEBUG,
        log_type: LogType::NORMAL,
        message: "message1".into(),
        fields: [("duration".into(), "1000".into(),),].into(),
        matching_fields: [("_generate_log_id".into(), "id1".into(),)].into(),
        session_id: String::new().into(),
        occurred_at: OffsetDateTime::UNIX_EPOCH,
        command_attachment: None,
        capture_session: None,
      },
      Log {
        log_level: log_level::DEBUG,
        log_type: LogType::NORMAL,
        message: "message2".into(),
        fields: [("duration".into(), "2000".into(),),].into(),
        matching_fields: [("_generate_log_id".into(), "id2".into(),)].into(),
        session_id: String::new().into(),
        occurred_at: OffsetDateTime::UNIX_EPOCH,
        command_attachment: None,
        capture_session: None,
      }
    ]
  );

  // Simulate pushing both logs back through the engine.
  engine.process_log(
    TestLog::new("message1")
      .with_tags(labels! {"duration" => "1", "_generate_log_id" => "id1"})
      .with_occurred_at(datetime!(2023-01-01 00:00:03 UTC)),
  );
  setup
    .collector
    .assert_workflow_counter_eq(1, "foo_metric", labels! {});
  engine.process_log(
    TestLog::new("message2")
      .with_tags(labels! {"duration" => "2", "_generate_log_id" => "id2"})
      .with_occurred_at(datetime!(2023-01-01 00:00:03 UTC)),
  );
  setup
    .collector
    .assert_workflow_counter_eq(2, "bar_metric", labels! {});
}

#[tokio::test]
async fn generate_log_action() {
  let setup = Setup::new();

  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("foo")),
    &[
      make_save_field_extraction("id1", "field1"),
      make_save_timestamp_extraction("timestamp1"),
    ],
  );

  b = b.declare_transition_with_all(
    &c,
    rule!(message_equals("bar")),
    &[make_generate_log_action_proto(
      "message",
      &[
        (
          "duration",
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
      LogType::NORMAL,
    )],
    &[make_save_timestamp_extraction("timestamp2")],
  );

  let workflow = WorkflowBuilder::new("1", &[&a, &b, &c]).make_config();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![workflow],
    ))
    .await;
  let result = engine.process_log(
    TestLog::new("foo")
      .with_tags(labels! { "field1" => "value1" })
      .with_occurred_at(datetime!(2023-01-01 00:00:00 UTC)),
  );
  assert!(result.logs_to_inject.is_empty());
  let result = engine
    .process_log(TestLog::new("bar").with_occurred_at(datetime!(2023-01-01 00:00:00.003 UTC)));
  assert_eq!(
    result.logs_to_inject.into_values().collect_vec(),
    vec![Log {
      log_level: log_level::DEBUG,
      log_type: LogType::NORMAL,
      message: "message".into(),
      fields: [
        ("duration".into(), "3".into(),),
        ("other".into(), "value1".into(),)
      ]
      .into(),
      matching_fields: [("_generate_log_id".into(), "id".into(),)].into(),
      session_id: String::new().into(),
      occurred_at: OffsetDateTime::UNIX_EPOCH,
      command_attachment: None,
      capture_session: None,
    }]
  );
}

#[tokio::test]
async fn sankey_action() {
  let setup = Setup::new();

  let workflow = sankey_workflow();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![workflow],
    ))
    .await;

  // Emit Sankey that's rejected for the upload by the server.

  engine
    .hooks
    .lock()
    .awaiting_sankey_upload_intent_decisions
    .push(Some(IntentDecision::Drop));

  engine.process_log(TestLog::new("foo"));
  engine.process_log(TestLog::new("bar"));
  engine.process_log(TestLog::new("dar"));

  1.milliseconds().sleep().await;

  assert_eq!(
    engine.hooks.lock().sankey_uploads,
    [] as [SankeyPathUploadRequest; 0]
  );
  assert_eq!(1, engine.hooks.lock().received_sankey_upload_intents.len());

  setup.collector.assert_workflow_counter_eq(
    1,
    "sankey",
    labels! {
      "_path_id" => "8b7712a10b290c2f0a386eef5a2d2b744305df42b0d4692e1c41911c98062afe",
      "fixed_field" => "fixed_value",
    },
  );

  // Emit Sankey that's accepted for the upload by the server.

  engine
    .hooks
    .lock()
    .awaiting_sankey_upload_intent_decisions
    .push(Some(IntentDecision::UploadImmediately));

  engine.process_log(TestLog::new("foo"));
  engine.process_log(TestLog::new("bar_loop"));
  engine.process_log(TestLog::new("bar_loop"));
  engine.process_log(TestLog::new("bar_loop"));
  engine.process_log(
    TestLog::new("bar").with_tags(labels! { "field_to_extract_key" => "field_to_extract_value" }),
  );
  engine.process_log(
    TestLog::new("dar").with_tags(labels! { "field_to_extract_from" => "extracted_value" }),
  );

  1.milliseconds().sleep().await;

  assert_eq!(1, engine.hooks.lock().sankey_uploads.len());
  assert_eq!(2, engine.hooks.lock().received_sankey_upload_intents.len());

  let mut first_upload = engine.hooks.lock().sankey_uploads[0].clone();

  // Confirm upload uuid is present and remove it from further comparisons.
  assert_ne!(first_upload.upload_uuid, "");
  first_upload.upload_uuid = String::new();

  assert_eq!(
    SankeyPathUploadRequest {
      id: "sankey".to_string(),
      path_id: "8fdd001f37bfc8125d8f4704543fd6f3c089593d1b3c277f9eaa927c899f9aaa".to_string(),
      nodes: vec![
        Node {
          extracted_value: "first_extracted".to_string(),
          ..Default::default()
        },
        Node {
          extracted_value: "loop".to_string(),
          ..Default::default()
        },
        Node {
          extracted_value: "loop".to_string(),
          ..Default::default()
        },
        Node {
          extracted_value: "field_to_extract_value".to_string(),
          ..Default::default()
        },
      ],
      ..Default::default()
    },
    first_upload
  );

  setup.collector.assert_workflow_counter_eq(
    1,
    "sankey",
    labels! {
      "_path_id" => "8fdd001f37bfc8125d8f4704543fd6f3c089593d1b3c277f9eaa927c899f9aaa",
      "fixed_field" => "fixed_value",
      "extracted_field" => "extracted_value",
    },
  );

  // Emit exactly the same sankey path again. This time the Sankey path should not be uploaded as it
  // was uploaded already previously.

  engine.process_log(TestLog::new("foo"));
  engine.process_log(TestLog::new("bar_loop"));
  engine.process_log(TestLog::new("bar_loop"));
  engine.process_log(TestLog::new("bar_loop"));
  engine.process_log(
    TestLog::new("bar").with_tags(labels! { "field_to_extract_key" => "field_to_extract_value" }),
  );
  engine.process_log(
    TestLog::new("dar").with_tags(labels! { "field_to_extract_from" => "extracted_value" }),
  );

  1.milliseconds().sleep().await;

  assert_eq!(1, engine.hooks.lock().sankey_uploads.len());
  assert_eq!(2, engine.hooks.lock().received_sankey_upload_intents.len());

  setup.collector.assert_workflow_counter_eq(
    2,
    "sankey",
    labels! {
      "_path_id" => "8fdd001f37bfc8125d8f4704543fd6f3c089593d1b3c277f9eaa927c899f9aaa",
      "fixed_field" => "fixed_value",
      "extracted_field" => "extracted_value",
    },
  );
}

#[tokio::test]
async fn sankey_action_drops_paths_with_empty_nodes() {
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![sankey_workflow()],
    ))
    .await;

  engine
    .hooks
    .lock()
    .awaiting_sankey_upload_intent_decisions
    .push(Some(IntentDecision::UploadImmediately));

  engine.process_log(TestLog::new("foo"));
  engine.process_log(TestLog::new("bar").with_tags(labels! { "field_to_extract_key" => "" }));
  engine.process_log(TestLog::new("dar"));

  1.milliseconds().sleep().await;

  assert_eq!(
    engine.hooks.lock().sankey_uploads,
    [] as [SankeyPathUploadRequest; 0]
  );
  assert_eq!(
    engine.hooks.lock().received_sankey_upload_intents,
    [] as [SankeyIntentRequest; 0]
  );
}

#[tokio::test]
async fn sankey_action_persistence() {
  let setup = Setup::new();

  let workflow = sankey_workflow();

  {
    let mut engine = setup
      .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
        vec![workflow.clone()],
      ))
      .await;

    // Emit a Sankey path but don't accept it.

    engine
      .hooks
      .lock()
      .awaiting_sankey_upload_intent_decisions
      .push(None);

    engine.process_log(TestLog::new("foo"));
    engine.process_log(TestLog::new("bar"));
    engine.process_log(TestLog::new("dar"));

    1.milliseconds().sleep().await;

    engine.maybe_persist(false).await;
  }

  // After shutting down the engine, we only expect to see a response from the server if the Sankey
  // path upload was persisted to disk.

  let engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![workflow],
    ))
    .await;

  engine
    .hooks
    .lock()
    .awaiting_sankey_upload_intent_decisions
    .push(Some(IntentDecision::UploadImmediately));

  10.milliseconds().sleep().await;

  assert_eq!(1, engine.hooks.lock().sankey_uploads.len());
  assert_eq!(1, engine.hooks.lock().received_sankey_upload_intents.len());
}

#[tokio::test]
async fn sankey_action_persistence_limit() {
  let setup = Setup::new();

  let workflow = sankey_workflow();

  {
    let mut engine = setup
      .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
        vec![workflow.clone()],
      ))
      .await;

    // Emit 20 Sankey paths that we don't immediately accept.
    for i in 0 .. 20 {
      engine
        .hooks
        .lock()
        .awaiting_sankey_upload_intent_decisions
        .push(None);

      engine.process_log(TestLog::new("foo"));
      engine.process_log(
        TestLog::new("bar").with_tags(labels! { "field_to_extract_key" => format!("value_{}", i) }),
      );
      engine.process_log(TestLog::new("dar"));
    }

    1.milliseconds().sleep().await;

    engine.maybe_persist(false).await;
  }

  let engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      vec![workflow],
    ))
    .await;

  // We only see 10 Sankey paths uploaded as we limit the number of enqueued Sankey paths to 10.
  for _ in 0 .. 10 {
    engine
      .hooks
      .lock()
      .awaiting_sankey_upload_intent_decisions
      .push(Some(IntentDecision::UploadImmediately));
  }

  10.milliseconds().sleep().await;

  assert_eq!(10, engine.hooks.lock().sankey_uploads.len());
  assert_eq!(10, engine.hooks.lock().received_sankey_upload_intents.len());
}

#[tokio::test]
async fn start_tracing_stacks_across_workflows() {
  let b1 = state("B1");
  let c1 = state("C1");
  let b1 = b1.declare_transition(&c1, rule!(message_equals("stop-1")));
  let a1 = state("A1").declare_transition_with_actions(
    &b1,
    rule!(message_equals("start-1")),
    &[make_start_tracing_action()],
  );

  let b2 = state("B2");
  let c2 = state("C2");
  let b2 = b2.declare_transition(&c2, rule!(message_equals("stop-2")));
  let a2 = state("A2").declare_transition_with_actions(
    &b2,
    rule!(message_equals("start-2")),
    &[make_start_tracing_action()],
  );

  let workflows = vec![
    WorkflowBuilder::new("wf-1", &[&a1, &b1, &c1]).make_config(),
    WorkflowBuilder::new("wf-2", &[&a2, &b2, &c2]).make_config(),
  ];

  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new_with_workflow_configurations(
      workflows,
    ))
    .await;

  assert!(!engine.engine.is_tracing_active());

  let result = engine.process_log(TestLog::new("start-1"));
  assert!(result.is_tracing_active);
  assert!(engine.engine.is_tracing_active());

  let result = engine.process_log(TestLog::new("start-2"));
  assert!(result.is_tracing_active);

  let result = engine.process_log(TestLog::new("stop-1"));
  assert!(result.is_tracing_active);

  let result = engine.process_log(TestLog::new("stop-2"));
  assert!(!result.is_tracing_active);
  assert!(!engine.engine.is_tracing_active());
}

#[tokio::test]
async fn start_tracing_carries_into_streaming_until_streaming_ends() {
  let b = state("B");
  let a = state("A").declare_transition_with_actions(
    &b,
    rule!(message_equals("trigger-tracing-streaming")),
    &[
      make_start_tracing_action(),
      make_flush_buffers_action(
        &["trigger_buffer_id"],
        Some((vec!["continuous_buffer_id"], 1)),
        "trace_stream_action",
      ),
    ],
  );

  let workflow = WorkflowBuilder::new("wf", &[&a, &b]).make_config();
  let setup = Setup::new();
  let mut engine = setup
    .make_workflows_engine(WorkflowsEngineConfig::new(
      WorkflowsConfiguration::new_with_workflow_configurations(vec![workflow]),
      TinySet::from(["trigger_buffer_id".into()]),
      TinySet::from(["continuous_buffer_id".into()]),
    ))
    .await;
  engine.log_destination_buffer_ids = TinySet::from(["trigger_buffer_id".into()]);

  engine.set_awaiting_logs_upload_intent_decisions(vec![IntentDecision::UploadImmediately]);

  let result = engine.process_log(TestLog::new("trigger-tracing-streaming"));
  assert!(result.is_tracing_active);

  // Approve the flush action and start streaming.
  engine.run_once_for_test().await;

  // Mark the initial flush as completed so streaming termination criteria can be evaluated.
  let flush = engine
    .hooks
    .lock()
    .flushed_buffers
    .pop()
    .expect("expected a pending flush to complete");
  engine.mark_flush_completed(&flush.flush_id);

  // First log is still streamed (termination is checked before incrementing streamed count).
  let result = engine.process_log(TestLog::new("non-matching"));
  assert!(result.is_tracing_active);

  // Next event terminates streaming and tracing lease ends.
  let result = engine.process_log(TestLog::new("non-matching-2"));
  assert!(!result.is_tracing_active);
  assert!(!engine.engine.is_tracing_active());
}
