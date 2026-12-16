// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

//! A deterministic sequence runs as a native test even when fixture export is disabled.
//! Each step expects no actions by default. Use `observe()` for generated sequences whose
//! invariants are asserted across steps by the caller.

use super::AnnotatedWorkflow;
use crate::config::{Config, ValueIncrement, WorkflowDebugMode};
use crate::fixture;
use crate::test::TestLog;
use crate::workflow::{Run, TriggeredAction, WorkflowResult, WorkflowResultStats};
use bd_log_primitives::{Log, LogLevel, log_level};
use bd_proto::protos::logging::payload::LogType;
use bd_proto::protos::state::scope::StateScope;
use bd_proto::protos::workflow::workflow::Workflow;
use bd_state::{Scope, StateChange, string_value};
use pretty_assertions::assert_eq;
use protobuf::Enum as _;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use time::OffsetDateTime;
use time::ext::NumericalDuration;
use time::macros::datetime;

const START: OffsetDateTime = datetime!(2023-01-01 00:00 UTC);

//
// Step
//

pub(super) struct Step<'a> {
  log: TestLog,
  roll: u32,
  expected: Option<&'a [&'a str]>,
  input: Input<'a>,
}

enum Input<'a> {
  Log,
  FeatureFlag(&'a str, Option<&'a str>),
  Injected(&'a str),
}

pub(super) fn log<'a>(message: &str, ms: i64) -> Step<'a> {
  let now = START + ms.milliseconds();
  Step {
    log: TestLog::new(message).with_occurred_at(now).with_now(now),
    roll: 0,
    expected: Some(&[]),
    input: Input::Log,
  }
}

impl<'a> Step<'a> {
  pub fn expect(mut self, actions: &'a [&'a str]) -> Self {
    self.expected = Some(actions);
    self
  }

  pub fn observe(mut self) -> Self {
    self.expected = None;
    self
  }

  pub fn field(mut self, key: &str, value: &str) -> Self {
    self.log.tags.insert(key.into(), value.into());
    self
  }

  pub fn occurred(mut self, ms: i64) -> Self {
    self.log.occurred_at = START + ms.milliseconds();
    self
  }

  pub fn roll(mut self, roll: u32) -> Self {
    self.roll = roll;
    self
  }

  pub fn session(mut self, id: &str) -> Self {
    self.log = self.log.with_session(id);
    self
  }

  pub fn tags(mut self, level: LogLevel, ty: LogType) -> Self {
    self.log = self.log.with_log_level(level).with_log_type(ty);
    self
  }

  pub fn injected(mut self, id: &'a str) -> Self {
    self.input = Input::Injected(id);
    self
  }

  pub fn flag(mut self, key: &'a str, value: Option<&'a str>) -> Self {
    self.input = Input::FeatureFlag(key, value);
    self
  }
}

//
// Observation
//

pub(super) struct Observation {
  pub message: String,
  pub actions: Vec<String>,
  pub runs: Vec<Vec<String>>,
  pub stats: WorkflowResultStats,
  pub tracing_active: bool,
  pub generated_logs: Vec<Value>,
}

pub(super) fn run_case<'a>(
  proto: Workflow,
  steps: impl IntoIterator<Item = Step<'a>>,
) -> Vec<Observation> {
  run_case_with_kind("workflow", proto, steps)
}

pub(super) fn run_case_with_kind<'a>(
  kind: &str,
  proto: Workflow,
  steps: impl IntoIterator<Item = Step<'a>>,
) -> Vec<Observation> {
  let mut workflow =
    AnnotatedWorkflow::new(Config::new(proto.clone(), WorkflowDebugMode::None).unwrap());
  let mut session = None;
  let mut flags = BTreeMap::new();
  let mut pending = BTreeMap::<String, Log>::new();
  let mut events = Vec::new();
  let mut observations = Vec::new();
  for (index, step) in steps.into_iter().enumerate() {
    let log = step.log;
    let now = log.now;
    let message = log.message.clone();
    let mut event = json!({
      "message": message,
      "fields": log.tags,
      "nowMs": now.unix_timestamp_nanos() / 1_000_000,
      "occurredAtMs": log.occurred_at.unix_timestamp_nanos() / 1_000_000,
      "sampledRoll": step.roll,
      "level": match log.log_level {
        log_level::TRACE => "trace",
        log_level::DEBUG => "debug",
        log_level::INFO => "info",
        log_level::WARNING => "warning",
        log_level::ERROR => "error",
        log_level::CRITICAL => "critical",
        _ => panic!("unsupported fixture log level"),
      },
      "logType": log.log_type.value(),
    });
    let mut actions = Vec::new();
    if let Some(id) = &log.session {
      event["sessionId"] = json!(id);
      if session.as_ref() != Some(id) {
        workflow.workflow.remove_all_runs();
        let start = workflow.process_session_start(log.clone());
        actions.extend(action_names(&start));
        assert!(start.logs_to_inject.is_empty());
        session = Some(id.clone());
      }
    }
    let result = match step.input {
      Input::Log => workflow.process_log_with_roll(log, step.roll),
      Input::FeatureFlag(key, value) => {
        event["stateChange"] =
          json!({"scope":StateScope::FEATURE_FLAG.value(), "key":key, "value":value});
        let change = match (flags.remove(key), value) {
          (None, Some(next)) => {
            StateChange::inserted(Scope::FeatureFlagExposure, key, string_value(next), now)
          },
          (Some(old), Some(next)) => StateChange::updated(
            Scope::FeatureFlagExposure,
            key,
            string_value(old),
            string_value(next),
            now,
          ),
          (Some(old), None) => {
            StateChange::removed(Scope::FeatureFlagExposure, key, string_value(old), now)
          },
          (None, None) => panic!("cannot remove absent flag {key}"),
        };
        if let Some(next) = value {
          flags.insert(key, next);
        }
        workflow.process_state_change(&change)
      },
      Input::Injected(id) => {
        // Reinject the real output with its matching-only identity, as the logger does.
        let mut injected = pending
          .remove(id)
          .expect("previous step generated this log");
        assert_eq!(injected.message.as_str(), Some(message.as_str()));
        injected.occurred_at = log.occurred_at;
        injected.session_id = log.session.unwrap_or_else(|| "foo".into()).into();
        event["generatedLogId"] = json!(id);
        event["fields"] = json!(log_fields(&injected));
        event["logType"] = json!(injected.log_type.value());
        workflow.process_injected_log(&injected, now)
      },
    };
    actions.extend(action_names(&result));
    if let Some(expected) = step.expected {
      assert_eq!(actions, expected, "step {index}: {message}");
    }
    let generated_logs = generated_logs(&result);
    pending = result
      .logs_to_inject
      .into_iter()
      .map(|(id, log)| (id.to_owned(), log))
      .collect();
    let stats = result.stats;
    let runs: Vec<_> = (0 .. workflow.runs().len())
      .map(|i| workflow.traversals_state_list(i))
      .collect();
    let tracing_active = workflow.runs().iter().any(Run::tracing_active);
    let saved_fields: Vec<Vec<BTreeMap<_, _>>> = workflow
      .runs()
      .iter()
      .map(|run| {
        run
          .traversals
          .iter()
          .map(|t| t.extractions.fields.iter().collect())
          .collect()
      })
      .collect();
    event["actions"] = json!(actions);
    event["runs"] = json!(runs);
    event["savedFields"] = json!(saved_fields);
    event["tracingActive"] = json!(tracing_active);
    event["generatedLogs"] = json!(generated_logs);
    events.push(event);
    observations.push(Observation {
      message,
      actions,
      runs,
      stats,
      tracing_active,
      generated_logs,
    });
  }
  assert_ne!(events, [] as [Value; 0]);
  let id = proto.id.clone();
  fixture::export_workflow(
    &id,
    kind,
    json!({
      "workflowBytesBase64": fixture::encode(vec![proto]),
      "events": events,
    }),
  );
  observations
}

fn log_fields(log: &Log) -> BTreeMap<&str, Option<&str>> {
  log
    .fields
    .iter()
    .map(|(key, value)| (key.as_ref(), value.as_str()))
    .collect()
}

fn action_names(result: &WorkflowResult<'_>) -> Vec<String> {
  result
    .triggered_actions
    .iter()
    .map(|action| match action {
      TriggeredAction::EmitMetric(metric) | TriggeredAction::EmitMetricParallelRun(metric) => {
        let ValueIncrement::Fixed(value) = &metric.increment else {
          panic!("fixture only supports fixed metrics");
        };
        format!("metric:{}:{value}", metric.id)
      },
      TriggeredAction::StartTracing => "startTracing".to_string(),
      _ => panic!("unexpected fixture action"),
    })
    .collect()
}

fn generated_logs(result: &WorkflowResult<'_>) -> Vec<Value> {
  result
    .logs_to_inject
    .iter()
    .map(|(id, log)| {
      json!({
        "id": id,
        "message": log.message.as_str(),
        "logType": log.log_type.value(),
        "fields": log_fields(log),
      })
    })
    .collect()
}
