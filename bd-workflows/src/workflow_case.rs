// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

//! A deterministic sequence runs as a native test even when fixture export is disabled.
//! Steps expect no actions by default. Use `observe()` when the caller checks the raw
//! native result or an invariant across steps.

use super::AnnotatedWorkflow;
use crate::config::{Config, Predicate, ValueIncrement, WorkflowDebugMode};
use crate::fixture;
use crate::test::TestLog;
use crate::workflow::{Run, TriggeredAction, WorkflowEvent, WorkflowResult, WorkflowResultStats};
use bd_log_matcher::matcher::MatchContext;
use bd_log_primitives::{FieldsRef, Log, LogFields, LogLevel, log_level};
use bd_proto::protos::logging::payload::LogType;
use bd_proto::protos::state::scope::StateScope;
use bd_proto::protos::workflow::workflow::Workflow;
use bd_state::{InMemoryStateReader, Scope, StateChange, StateReader, string_value};
use pretty_assertions::assert_eq;
use protobuf::Enum as _;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::ops::Deref;
use time::OffsetDateTime;
use time::ext::NumericalDuration;
use time::macros::datetime;

const START: OffsetDateTime = datetime!(2023-01-01 00:00 UTC);
const DEFAULT_SESSION: &str = "conformance";

//
// Step
//

pub struct Step<'a> {
  log: TestLog,
  roll: u32,
  expected: Option<&'a [&'a str]>,
  input: Input<'a>,
  session_check: Option<fn(&AnnotatedWorkflow, &WorkflowResult<'_>)>,
}

enum Input<'a> {
  Log,
  FeatureFlag(&'a str, Option<&'a str>),
  Injected(&'a str),
}

pub fn log<'a>(message: &str, ms: i64) -> Step<'a> {
  log_at(message, START + ms.milliseconds())
}

pub fn log_at<'a>(message: &str, now: OffsetDateTime) -> Step<'a> {
  Step {
    log: TestLog::new(message).with_occurred_at(now).with_now(now),
    roll: 0,
    expected: Some(&[]),
    input: Input::Log,
    session_check: None,
  }
}

impl<'a> Step<'a> {
  fn event(&self) -> Value {
    let log = &self.log;
    json!({
      "message": log.message,
      "fields": log.tags,
      "nowMs": log.now.unix_timestamp_nanos() / 1_000_000,
      "occurredAtMs": log.occurred_at.unix_timestamp_nanos() / 1_000_000,
      "sampledRoll": self.roll,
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
    })
  }

  /// Check the actions used for replay, before native engine metric aggregation.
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

  // Check native state between the session transition and the first ordinary log.
  pub fn check_session_start(mut self, check: fn(&AnnotatedWorkflow, &WorkflowResult<'_>)) -> Self {
    self.session_check = Some(check);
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
  let mut case = WorkflowCase::new(proto);
  let mut observations = Vec::new();
  for step in steps {
    let message = step.log.message.clone();
    let result = case.run(step);
    observations.push(Observation {
      message,
      actions: result.actions,
      stats: result.native.stats,
      generated_logs: result.generated_logs,
      runs: result.runs,
      tracing_active: result.tracing_active,
    });
  }
  case.export(kind);
  observations
}

// Only the full engine knows when a streaming flush has finished and where it routed a log.
#[derive(Default)]
pub struct EngineEffects {
  pub buffer_ids: Vec<String>,
  pub streamed: bool,
  pub tracing_active: Option<bool>,
}

struct StepResult<'a> {
  native: WorkflowResult<'a>,
  actions: Vec<String>,
  runs: Vec<Vec<String>>,
  tracing_active: bool,
  generated_logs: Vec<Value>,
}

/// The incremental form of `run_case`. Keep native assertions on the original result and
/// workflow between steps, and export the same execution after the last assertion.
pub struct WorkflowCase {
  proto: Workflow,
  native: AnnotatedWorkflow,
  session: Option<String>,
  pending_session_start: bool,
  plain_streaming_started: bool,
  flags: BTreeMap<String, String>,
  pending: BTreeMap<String, Log>,
  events: Vec<Value>,
}

impl Deref for WorkflowCase {
  type Target = AnnotatedWorkflow;
  fn deref(&self) -> &Self::Target {
    &self.native
  }
}

impl WorkflowCase {
  pub fn new(proto: Workflow) -> Self {
    Self {
      native: AnnotatedWorkflow::new(Config::new(proto.clone(), WorkflowDebugMode::None).unwrap()),
      proto,
      session: None,
      pending_session_start: false,
      plain_streaming_started: false,
      flags: BTreeMap::new(),
      pending: BTreeMap::new(),
      events: Vec::new(),
    }
  }

  pub fn step(&mut self, step: Step<'_>) -> WorkflowResult<'_> {
    self.run(step).native
  }

  fn run(&mut self, step: Step<'_>) -> StepResult<'_> {
    assert!(
      !self.plain_streaming_started,
      "use engine.step to replay events after a streaming capture"
    );
    self
      .advance(step, |_, _, _| ((), EngineEffects::default()))
      .0
  }

  fn update_flag(&mut self, key: &str, value: Option<&str>, now: OffsetDateTime) -> StateChange {
    let change = match (self.flags.remove(key), value) {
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
      self.flags.insert(key.to_owned(), next.to_owned());
    }
    change
  }

  // Full-engine tests feed the exact same event to the engine (including the original
  // persistence, collector and buffer assertions). The workflow supplies pre-aggregation
  // actions, which are no longer available on the engine result.
  pub fn step_with_engine<T>(
    &mut self,
    step: Step<'_>,
    process: impl FnOnce(WorkflowEvent<'_>, &dyn StateReader, OffsetDateTime) -> (T, EngineEffects),
  ) -> T {
    self.advance(step, process).1
  }

  fn advance<T>(
    &mut self,
    step: Step<'_>,
    process: impl FnOnce(WorkflowEvent<'_>, &dyn StateReader, OffsetDateTime) -> (T, EngineEffects),
  ) -> (StepResult<'_>, T) {
    let index = self.events.len();
    let mut event = step.event();
    let mut log = step.log;
    let now = log.now;
    let message = log.message.clone();
    let explicit_session = log.session.take();
    let session_id = explicit_session
      .as_deref()
      .or(self.session.as_deref())
      .unwrap_or(DEFAULT_SESSION)
      .to_owned();
    if explicit_session.is_some() || session_id != DEFAULT_SESSION {
      event["sessionId"] = json!(session_id);
    }
    if self.session.as_ref() != Some(&session_id) {
      self.native.workflow.remove_all_runs();
      self.session = Some(session_id.clone());
      // Mirror replay's session start for workflows with an entry rule. Sending an
      // empty session start would consume the first log's StartOrReset debug marker.
      self.pending_session_start = self.native.config.inner().states()[0]
        .transitions()
        .iter()
        .any(|transition| matches!(transition.rule(), Predicate::OnNewSession));
    }
    let concrete_log;
    let change;
    let fields;
    let matching_fields = LogFields::new();
    let input = match step.input {
      Input::Log => {
        log.session = Some(session_id);
        concrete_log = log.into_log();
        WorkflowEvent::Log(&concrete_log)
      },
      Input::FeatureFlag(key, value) => {
        event["stateChange"] =
          json!({"scope":StateScope::FEATURE_FLAG.value(), "key":key, "value":value});
        change = self.update_flag(key, value, now);
        fields = bd_test_helpers::workflow::make_tags(log.tags);
        WorkflowEvent::StateChange(
          &change,
          FieldsRef::new(&fields, &matching_fields),
          &session_id,
        )
      },
      Input::Injected(id) => {
        // Reinject the real output with its matching-only identity, as the logger does.
        let mut injected = self
          .pending
          .remove(id)
          .expect("previous step generated this log");
        assert_eq!(injected.message.as_str(), Some(message.as_str()));
        injected.occurred_at = log.occurred_at;
        injected.session_id = session_id.into();
        event["generatedLogId"] = json!(id);
        event["fields"] = json!(log_fields(&injected));
        event["logType"] = json!(injected.log_type.value());
        concrete_log = injected;
        WorkflowEvent::Log(&concrete_log)
      },
    };
    let mut reader = InMemoryStateReader::new();
    for (key, value) in &self.flags {
      reader.insert(Scope::FeatureFlagExposure, key, string_value(value));
    }
    let native = &mut self.native;
    let mut actions = Vec::new();
    let mut starts_streaming = false;
    if let WorkflowEvent::Log(first) = input
      && self.pending_session_start
    {
      self.pending_session_start = false;
      let start = native.workflow.process_event(
        &native.config,
        WorkflowEvent::SessionStart(first),
        &reader,
        now,
        0,
        MatchContext::default(),
        &mut native.command_last_started_at_ns,
      );
      if let Some(check) = step.session_check {
        check(native, &start);
      }
      actions.extend(action_names(&start));
      starts_streaming = has_streaming_capture(&start);
      assert!(start.logs_to_inject.is_empty());
    } else {
      assert!(
        step.session_check.is_none(),
        "expected a new session on step {index}"
      );
    }
    let (output, engine) = process(input, &reader, now);
    if engine.streamed {
      actions.push("stream".to_owned());
    }
    if !engine.buffer_ids.is_empty() {
      event["bufferIds"] = json!(engine.buffer_ids);
    }
    let result = native.workflow.process_event(
      &native.config,
      input,
      &reader,
      now,
      step.roll,
      MatchContext::default(),
      &mut native.command_last_started_at_ns,
    );
    actions.extend(action_names(&result));
    self.plain_streaming_started =
      engine.tracing_active.is_none() && (starts_streaming || has_streaming_capture(&result));
    if let Some(expected) = step.expected {
      assert_eq!(actions, expected, "step {index}: {message}");
    }
    let runs: Vec<_> = (0 .. native.runs().len())
      .map(|i| native.traversals_state_list(i))
      .collect();
    // On the terminating event the run has gone away, but its streaming flush holds the lease.
    let tracing_active = engine.tracing_active.unwrap_or_else(|| {
      native.runs().iter().any(Run::tracing_active)
        || !result.tracing_carryover_flush_action_ids.is_empty()
    });
    let saved_fields: Vec<Vec<BTreeMap<_, _>>> = native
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
    let generated_logs = generated_logs(&result);
    // Keep a copy for the next step while returning the original logs for native assertions.
    self.pending = result
      .logs_to_inject
      .iter()
      .map(|(id, log)| {
        (
          (*id).to_owned(),
          Log {
            log_level: log.log_level,
            log_type: log.log_type,
            message: log.message.clone(),
            fields: log.fields.clone(),
            matching_fields: log.matching_fields.clone(),
            command_attachment: log.command_attachment.clone(),
            session_id: log.session_id.clone(),
            occurred_at: log.occurred_at,
            capture_session: log.capture_session,
          },
        )
      })
      .collect();
    event["generatedLogs"] = json!(generated_logs);
    self.events.push(event);
    (
      StepResult {
        native: result,
        actions,
        generated_logs,
        tracing_active,
        runs,
      },
      output,
    )
  }

  pub fn finish(self) {
    self.export("workflow");
  }

  fn export(self, kind: &str) {
    let id = self.proto.id.clone();
    fixture::export_workflow(&id, kind, self.payload());
  }

  pub async fn finish_engine(self) {
    let id = self.proto.id.clone();
    fixture::export_engine(&id, "workflow", self.payload()).await;
  }

  fn payload(self) -> Value {
    assert_ne!(self.events, [] as [Value; 0]);
    json!({
      "workflowBytesBase64": fixture::encode(vec![self.proto]),
      "events": self.events,
    })
  }
}

fn log_fields(log: &Log) -> BTreeMap<&str, Option<&str>> {
  log
    .fields
    .iter()
    .map(|(key, value)| (key.as_ref(), value.as_str()))
    .collect()
}

fn has_streaming_capture(result: &WorkflowResult<'_>) -> bool {
  result.triggered_actions.iter().any(
    |action| matches!(action, TriggeredAction::FlushBuffers(flush) if flush.streaming.is_some()),
  )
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
      TriggeredAction::FlushBuffers(_) => "capture".to_owned(),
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
