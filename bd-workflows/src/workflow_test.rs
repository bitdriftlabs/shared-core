// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#[path = "./workflow_case.rs"]
mod workflow_case;

use self::workflow_case::{Step, log, run_case, run_case_with_kind};
use crate::config::{
  ActionEmitMetric,
  ActionFlushBuffers,
  Config,
  FlushBufferId,
  ValueIncrement,
  WorkflowDebugMode,
};
use crate::engine::{make_is_set_match, make_state_change_rule};
use crate::test::{MakeConfig, TestLog};
use crate::workflow::{
  CommandCancellationReason,
  CommandOutcome,
  CommandSpan,
  PendingCommand,
  Run,
  SankeyPath,
  TriggeredAction,
  Workflow,
  WorkflowEvent,
  WorkflowResult,
  WorkflowResultStats,
  command_details,
};
use bd_log_matcher::builder::{
  and,
  field_double_equals,
  field_equals,
  log_level_equals,
  log_type_equals,
  message_equals,
  message_regex_matches,
  not,
  or,
};
use bd_log_matcher::matcher::MatchContext;
use bd_log_primitives::tiny_set::{TinyMap, TinySet};
use bd_log_primitives::{
  COMMAND_OUTCOME_MESSAGE,
  COMMAND_START_MESSAGE,
  DataValue,
  FieldsRef,
  LOG_FIELD_NAME_COMMAND_CANCELLATION_REASON,
  LOG_FIELD_NAME_COMMAND_DETAILS,
  LOG_FIELD_NAME_COMMAND_MESSAGE,
  LOG_FIELD_NAME_DURATION_MS,
  LOG_FIELD_NAME_RESULT,
  LOG_FIELD_NAME_SPAN_ID,
  LOG_FIELD_NAME_SPAN_NAME,
  LOG_FIELD_NAME_SPAN_TYPE,
  Log,
  LogBinaryData,
  LogFields,
  LogMapData,
  LogMessage,
  SPAN_RESULT_CANCELED,
  SPAN_RESULT_FAILURE,
  SPAN_RESULT_SUCCESS,
  SPAN_TYPE_END,
  SPAN_TYPE_START,
  log_level,
};
use bd_proto::protos::log_matcher::log_matcher::LogMatcher;
use bd_proto::protos::log_matcher::log_matcher::log_matcher::{
  BaseLogMatcher,
  Matcher,
  base_log_matcher,
};
use bd_proto::protos::logging::payload::data::Data_type;
use bd_proto::protos::logging::payload::{ArrayData, BinaryData, Data, LogType, MapData};
use bd_proto::protos::state::scope::StateScope;
use bd_proto::protos::value_matcher::value_matcher::double_value_match::Double_value_match_type;
use bd_proto::protos::value_matcher::value_matcher::int_value_match::Int_value_match_type;
use bd_proto::protos::value_matcher::value_matcher::json_path_value_match::{
  KeyOrIndex,
  key_or_index,
};
use bd_proto::protos::value_matcher::value_matcher::{
  DoubleValueMatch,
  IntValueMatch,
  JsonPathValueMatch,
  Operator,
  SemVerValueMatch,
};
use bd_proto::protos::workflow::workflow as workflow_proto;
use bd_proto::protos::workflow::workflow::workflow::action::Action_type;
use bd_proto::protos::workflow::workflow::workflow::{Rule, transition_extension};
use bd_proto::protos::workflow::workflow_command::{
  WellKnownCommandType,
  WorkflowCommandSelector,
  workflow_command_selector,
};
use bd_proto_util::serialization::{
  ProtoMessageDeserialize,
  ProtoMessageSerialize,
  TimestampMicros,
};
use bd_state::{InMemoryStateReader, Scope, StateChange, string_value};
use bd_stats_common::{MetricType, labels};
use bd_test_helpers::workflow::macros::rule;
use bd_test_helpers::workflow::{
  TestFieldRef,
  TestFieldType,
  WorkflowBuilder,
  make_emit_counter_action,
  make_emit_sankey_action,
  make_flush_buffers_action,
  make_generate_log_action_proto,
  make_on_new_session_rule,
  make_sankey_extraction,
  make_sankey_value_field_extracted,
  make_save_field_extraction,
  make_save_field_extraction_with_regex,
  make_save_message_extraction,
  make_save_message_extraction_with_regex,
  make_save_timestamp_extraction,
  make_start_tracing_action,
  make_state_change_rule as make_fixture_state_change_rule,
  metric_value,
  state,
};
use bd_workflow_stats::workflow::{WorkflowDebugStateKey, WorkflowDebugTransitionType};
use pretty_assertions::assert_eq;
use protobuf::MessageField;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Cursor;
use std::vec;
use time::OffsetDateTime;
use time::ext::NumericalDuration;
use time::macros::datetime;
use transition_extension::sankey_diagram_value_extraction::Value_type;

#[ctor::ctor(unsafe)]
fn test_global_init() {
  bd_test_helpers_core::test_global_init();
}

fn generated_steps<'a>(messages: &[&'a str], prefix: &[&'a str], count: usize) -> Vec<Step<'a>> {
  let mut seed = 0x1bad_f00d_u64;
  (0 .. count)
    .map(|index| {
      // Fixed LCG sequence gives the browser test varied transitions without flaky random input.
      seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
      let selected =
        usize::try_from((seed >> 32) % u64::try_from(messages.len()).unwrap()).unwrap();
      let message = prefix.get(index).copied().unwrap_or(messages[selected]);
      let now_ms = i64::try_from(index).unwrap() * 17;
      let occurred_ms = if index % 11 == 0 {
        now_ms - 250
      } else {
        now_ms
      };
      log(message, now_ms).occurred(occurred_ms).observe()
    })
    .collect()
}

#[test]
fn counted_workflow() {
  let a = state("A");
  let b = state("B");
  let c = state("C");
  let a = a.declare_transition_with_actions(
    &b,
    rule!(message_equals("foo"); times 2),
    &[make_emit_counter_action("hits", metric_value(1), vec![])],
  );
  let b = b.declare_transition_with_actions(
    &c,
    rule!(message_equals("bar")),
    &[make_emit_counter_action("done", metric_value(1), vec![])],
  );
  let proto = WorkflowBuilder::new("native-counted", &[&a, &b, &c]).build();
  run_case(
    proto,
    [
      log("foo", 0),
      log("foo", 100).expect(&["metric:hits:1"]),
      log("bar", 200).expect(&["metric:done:1"]),
    ],
  );
}

#[test]
fn boolean_log_matcher_workflow() {
  // The three branches also exercise a missing field and a negated field match.
  let matcher = and(vec![
    or(vec![message_equals("go"), field_equals("user", "admin")]),
    not(field_equals("user", "blocked")),
  ]);
  let a = state("A");
  let b = state("B");
  let a = a.declare_transition_with_actions(
    &b,
    rule!(matcher),
    &[make_emit_counter_action(
      "boolean-hit",
      metric_value(1),
      vec![],
    )],
  );
  let b = b.declare_transition(&a, rule!(message_equals("reset")));
  let proto = WorkflowBuilder::new("native-boolean-log", &[&a, &b]).build();
  run_case(
    proto,
    [
      log("go", 0).expect(&["metric:boolean-hit:1"]),
      log("reset", 100),
      log("noise", 200)
        .field("user", "admin")
        .expect(&["metric:boolean-hit:1"]),
      log("reset", 300),
      log("go", 400).field("user", "blocked"),
      log("noise", 500).field("user", "alice"),
      log("go", 600)
        .field("user", "alice")
        .expect(&["metric:boolean-hit:1"]),
    ],
  );
}

#[test]
fn special_log_tag_workflow() {
  let a = state("A").declare_transition_with_actions(
    &state("B"),
    rule!(or(vec![
      log_level_equals(2),
      log_type_equals(LogType::RESOURCE)
    ])),
    &[make_emit_counter_action(
      "special-tag",
      metric_value(1),
      vec![],
    )],
  );
  let b = state("B");
  let proto = WorkflowBuilder::new("native-special-log-tags", &[&a, &b])
    .with_parallel_execution(Some(4))
    .build();
  run_case(
    proto,
    [
      log("debug-normal", 0),
      log("info-normal", 100)
        .tags(log_level::INFO, LogType::NORMAL)
        .expect(&["metric:special-tag:1"]),
      log("debug-resource", 200)
        .tags(log_level::DEBUG, LogType::RESOURCE)
        .expect(&["metric:special-tag:1"]),
      log("warning-normal", 300).tags(log_level::WARNING, LogType::NORMAL),
      log("info-resource", 400)
        .tags(log_level::INFO, LogType::RESOURCE)
        .expect(&["metric:special-tag:1"]),
      log("debug-span", 500).tags(log_level::DEBUG, LogType::SPAN),
    ],
  );
}

#[test]
fn timeout_workflow() {
  let a = state("A");
  let b = state("B");
  let c = state("C");
  let a = a.declare_transition(&b, rule!(message_equals("foo")));
  let b = b.with_timeout(
    &c,
    1.seconds(),
    &[make_emit_counter_action("expired", metric_value(1), vec![])],
  );
  let proto = WorkflowBuilder::new("native-timeout", &[&a, &b, &c]).build();
  run_case(
    proto,
    [
      log("foo", 0),
      log("noise", 1000).expect(&["metric:expired:1"]),
    ],
  );
}

#[test]
fn zero_state_timeout_fires_on_next_log() {
  let a = state("A");
  let b = state("B");
  let c = state("C");
  let a = a.declare_transition(&b, rule!(message_equals("enter")));
  let b = b.with_timeout(
    &c,
    0.milliseconds(),
    &[make_emit_counter_action(
      "immediate",
      metric_value(1),
      vec![],
    )],
  );
  let proto = WorkflowBuilder::new("native-zero-timeout", &[&a, &b, &c]).build();
  let steps = run_case(
    proto,
    [
      log("enter", 0),
      log("next", 1).expect(&["metric:immediate:1"]),
      log("next", 2),
      log("enter", 3),
      log("next", 4).expect(&["metric:immediate:1"]),
    ],
  );
  assert_eq!(steps[0].runs, [["B"]]);
  assert!(steps[1].stats.processed_timeout);
  assert_eq!(steps[1].runs, [["A"]]);
}

#[test]
fn duration_limit_workflow() {
  let c = state("C");
  let b = state("B").declare_transition_with_actions(
    &c,
    rule!(message_equals("finish")),
    &[make_emit_counter_action(
      "completed",
      metric_value(1),
      vec![],
    )],
  );
  let a = state("A").declare_transition(&b, rule!(message_equals("start")));
  let proto = WorkflowBuilder::new("native-duration-limit", &[&a, &b, &c])
    .with_duration_limit(1.seconds())
    .build();
  run_case(
    proto,
    [
      log("start", 0),
      log("finish", 1000).expect(&["metric:completed:1"]),
      log("start", 2000),
      log("finish", 3001),
      log("start", 4000),
      log("finish", 4500).expect(&["metric:completed:1"]),
    ],
  );
}

#[test]
fn matched_log_limit_workflow() {
  let c = state("C");
  let b = state("B").declare_transition_with_actions(
    &c,
    rule!(message_equals("finish")),
    &[make_emit_counter_action(
      "finished",
      metric_value(1),
      vec![],
    )],
  );
  let a = state("A").declare_transition_with_actions(
    &b,
    rule!(message_equals("start")),
    &[make_emit_counter_action("started", metric_value(1), vec![])],
  );
  let proto = WorkflowBuilder::new("native-matched-log-limit", &[&a, &b, &c])
    .with_log_limit(1)
    .build();
  run_case(
    proto,
    [
      log("start", 0).expect(&["metric:started:1"]),
      log("finish", 100),
      log("start", 200).expect(&["metric:started:1"]),
      log("finish", 300),
    ],
  );
}

#[test]
fn parallel_workflow() {
  let a = state("A");
  let b = state("B");
  let c = state("C");
  let a = a.declare_transition(&b, rule!(message_equals("start")));
  let b = b.declare_transition_with_actions(
    &c,
    rule!(message_equals("hit")),
    &[make_emit_counter_action("hits", metric_value(1), vec![])],
  );
  let proto = WorkflowBuilder::new("native-parallel", &[&a, &b, &c])
    .with_parallel_execution(Some(3))
    .build();
  run_case(
    proto,
    [
      log("start", 0),
      log("start", 100),
      log("hit", 200).expect(&["metric:hits:1", "metric:hits:1"]),
    ],
  );
}

#[test]
fn long_parallel_count_workflow() {
  let a = state("A");
  let b = state("B");
  let c = state("C");
  let a = a.declare_transition(&b, rule!(message_equals("start")));
  let b = b.declare_transition_with_actions(
    &c,
    rule!(message_equals("hit"); times 2),
    &[make_emit_counter_action(
      "completed",
      metric_value(1),
      vec![],
    )],
  );
  let proto = WorkflowBuilder::new("native-long-parallel-count", &[&a, &b, &c])
    .with_parallel_execution(Some(3))
    .build();
  let events = generated_steps(
    &["start", "hit", "noise"],
    &["start", "start", "hit", "hit"],
    128,
  );
  let output = run_case(proto, events);
  let mut observed_parallel_completion = false;
  for event in output {
    let message = event.message.as_str();
    let actions = event.actions;
    assert!(actions.len() <= 3);
    observed_parallel_completion |= actions.len() > 1;
    for action in actions {
      assert_eq!(message, "hit");
      assert_eq!(action, "metric:completed:1");
    }
  }
  assert!(observed_parallel_completion);
}

#[test]
fn sampled_workflow() {
  // The injected roll is shared by the native workflow's matchers for one incoming log.
  let sampled = LogMatcher {
    matcher: Some(Matcher::BaseMatcher(BaseLogMatcher {
      match_type: Some(base_log_matcher::Match_type::SampledMatch(
        base_log_matcher::SampledMatch {
          sample_rate: 500_000,
          ..Default::default()
        },
      )),
      ..Default::default()
    })),
    ..Default::default()
  };
  let a = state("A").declare_transition_with_actions(
    &state("B"),
    rule!(sampled),
    &[make_emit_counter_action("sampled", metric_value(1), vec![])],
  );
  let b = state("B");
  let proto = WorkflowBuilder::new("native-sampled", &[&a, &b])
    .with_parallel_execution(Some(4))
    .build();
  run_case(
    proto,
    [
      log("first", 0).roll(500_000),
      log("second", 100)
        .roll(499_999)
        .expect(&["metric:sampled:1"]),
      log("third", 200).roll(0).expect(&["metric:sampled:1"]),
      log("fourth", 300).roll(999_999),
      log("fifth", 400)
        .roll(499_999)
        .expect(&["metric:sampled:1"]),
    ],
  );
}

#[test]
fn numeric_field_workflow() {
  let a = state("A").declare_transition_with_actions(
    &state("B"),
    rule!(field_double_equals("user", 1.5)),
    &[make_emit_counter_action("numeric", metric_value(1), vec![])],
  );
  let b = state("B");
  let proto = WorkflowBuilder::new("native-numeric-field", &[&a, &b])
    .with_parallel_execution(Some(4))
    .build();
  run_case(
    proto,
    [
      log("exact", 0)
        .field("user", "1.5")
        .expect(&["metric:numeric:1"]),
      log("decimal", 100)
        .field("user", "1.50")
        .expect(&["metric:numeric:1"]),
      log("leading-space", 200).field("user", " 1.5"),
      log("plus", 300)
        .field("user", "+1.5")
        .expect(&["metric:numeric:1"]),
      log("exponent", 400)
        .field("user", "1.5e0")
        .expect(&["metric:numeric:1"]),
      log("hex", 500).field("user", "0x1.8"),
      log("nan", 600).field("user", "NaN"),
      log("unset", 700),
    ],
  );
}

#[test]
fn int_field_workflow() {
  // Native parses string fields as f64 before the saturating i32 cast. Keep zero and boundary
  // behavior in separate configurations so each event's action identifies the comparison.
  for (name, expected, cases) in [
    (
      "zero",
      0,
      vec![
        log("zero", 0)
          .field("user", "0")
          .expect(&["metric:int-zero:1"]),
        log("positive-fraction", 100)
          .field("user", "0.9")
          .expect(&["metric:int-zero:1"]),
        log("negative-fraction", 200)
          .field("user", "-0.9")
          .expect(&["metric:int-zero:1"]),
        log("nan", 300)
          .field("user", "NaN")
          .expect(&["metric:int-zero:1"]),
        log("nonzero", 400).field("user", "1.1"),
        log("whitespace", 500).field("user", " 0"),
        log("missing", 600),
      ],
    ),
    (
      "max",
      i32::MAX,
      vec![
        log("exact", 0)
          .field("user", "2147483647")
          .expect(&["metric:int-max:1"]),
        log("overflow", 100)
          .field("user", "2147483648")
          .expect(&["metric:int-max:1"]),
        log("huge", 200)
          .field("user", "1e100")
          .expect(&["metric:int-max:1"]),
        log("infinite", 300)
          .field("user", "inf")
          .expect(&["metric:int-max:1"]),
        log("below", 400).field("user", "2147483646"),
        log("invalid", 500).field("user", "0x7fffffff"),
      ],
    ),
  ] {
    let matcher = LogMatcher {
      matcher: Some(Matcher::BaseMatcher(BaseLogMatcher {
        match_type: Some(base_log_matcher::Match_type::TagMatch(
          base_log_matcher::TagMatch {
            tag_key: "user".to_string(),
            value_match: Some(base_log_matcher::tag_match::Value_match::IntValueMatch(
              IntValueMatch {
                operator: Operator::OPERATOR_EQUALS.into(),
                int_value_match_type: Some(Int_value_match_type::MatchValue(expected)),
                ..Default::default()
              },
            )),
            ..Default::default()
          },
        )),
        ..Default::default()
      })),
      ..Default::default()
    };
    let metric = format!("int-{name}");
    let a = state("A").declare_transition_with_actions(
      &state("B"),
      rule!(matcher),
      &[make_emit_counter_action(&metric, metric_value(1), vec![])],
    );
    let b = state("B");
    let proto = WorkflowBuilder::new(&format!("native-int-{name}"), &[&a, &b])
      .with_parallel_execution(Some(4))
      .build();
    run_case(proto, cases);
  }
}

#[test]
fn version_field_workflow() {
  // Native version ordering compares mixed numeric/text segments rather than standard semver.
  let matcher = LogMatcher {
    matcher: Some(Matcher::BaseMatcher(BaseLogMatcher {
      match_type: Some(base_log_matcher::Match_type::TagMatch(
        base_log_matcher::TagMatch {
          tag_key: "user".to_string(),
          value_match: Some(base_log_matcher::tag_match::Value_match::SemVerValueMatch(
            SemVerValueMatch {
              operator: Operator::OPERATOR_LESS_THAN_OR_EQUAL.into(),
              match_value: "1.5.foo.0".to_string(),
              ..Default::default()
            },
          )),
          ..Default::default()
        },
      )),
      ..Default::default()
    })),
    ..Default::default()
  };
  let a = state("A").declare_transition_with_actions(
    &state("B"),
    rule!(matcher),
    &[make_emit_counter_action("version", metric_value(1), vec![])],
  );
  let b = state("B");
  let proto = WorkflowBuilder::new("native-version-field", &[&a, &b])
    .with_parallel_execution(Some(4))
    .build();
  run_case(
    proto,
    [
      log("greater-text", 0).field("user", "1.5.fox"),
      log("less-text", 100)
        .field("user", "1.5.fo")
        .expect(&["metric:version:1"]),
      log("zero-padded", 200)
        .field("user", "1.05.fo")
        .expect(&["metric:version:1"]),
      log("extra-zero", 300)
        .field("user", "1.5.fo.0")
        .expect(&["metric:version:1"]),
      log("mixed", 400)
        .field("user", "1.5.1.0")
        .expect(&["metric:version:1"]),
      log("later-major", 500).field("user", "2.0"),
      log("unset", 600),
    ],
  );
}

#[test]
fn json_path_workflow() {
  let matcher = LogMatcher {
    matcher: Some(Matcher::BaseMatcher(BaseLogMatcher {
      match_type: Some(base_log_matcher::Match_type::TagMatch(
        base_log_matcher::TagMatch {
          tag_key: "user".to_string(),
          value_match: Some(base_log_matcher::tag_match::Value_match::JsonValueMatch(
            JsonPathValueMatch {
              operator: Operator::OPERATOR_EQUALS.into(),
              match_value: "value".to_string(),
              key_or_index: vec![
                KeyOrIndex {
                  key_or_index: Some(key_or_index::Key_or_index::Key("items".to_string())),
                  ..Default::default()
                },
                KeyOrIndex {
                  key_or_index: Some(key_or_index::Key_or_index::Index(0)),
                  ..Default::default()
                },
                KeyOrIndex {
                  key_or_index: Some(key_or_index::Key_or_index::Key("inner".to_string())),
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
  };
  let a = state("A").declare_transition_with_actions(
    &state("B"),
    rule!(matcher),
    &[make_emit_counter_action(
      "json_path",
      metric_value(1),
      vec![],
    )],
  );
  let b = state("B");
  let proto = WorkflowBuilder::new("native-json-path", &[&a, &b])
    .with_parallel_execution(Some(4))
    .build();
  run_case(
    proto,
    [
      log("match", 0)
        .field("user", r#"{"items":[{"inner":"value"}]}"#)
        .expect(&["metric:json_path:1"]),
      log("other", 100).field("user", r#"{"items":[{"inner":"other"}]}"#),
      log("empty", 200).field("user", r#"{"items":[]}"#),
      log("duplicate", 300)
        .field(
          "user",
          r#"{"items":[{"inner":"value"}],"items":[{"inner":"other"}]}"#,
        )
        .expect(&["metric:json_path:1"]),
      log("extra", 400)
        .field("user", r#"{"items":[{"inner":"value"}],"extra":null}"#)
        .expect(&["metric:json_path:1"]),
      log("unset", 500),
    ],
  );
}

#[test]
fn regex_workflow() {
  // Inline flags are valid in Rust. Clients without that syntax can test rejection and
  // still replay the same inputs using the portable equivalent.
  for (id, kind, pattern) in [
    (
      "native-regex",
      "inline-regex-flags",
      r"(?i)^err(or)?[0-9]{2}$",
    ),
    (
      "portable-regex",
      "workflow",
      r"^[Ee][Rr][Rr]([Oo][Rr])?[0-9]{2}$",
    ),
  ] {
    let a = state("A").declare_transition_with_actions(
      &state("B"),
      rule!(message_regex_matches(pattern)),
      &[make_emit_counter_action("regex", metric_value(1), vec![])],
    );
    let b = state("B");
    let proto = WorkflowBuilder::new(id, &[&a, &b])
      .with_parallel_execution(Some(4))
      .build();
    run_case_with_kind(
      kind,
      proto,
      [
        log("err12", 0).expect(&["metric:regex:1"]),
        log("ERROR34", 100).expect(&["metric:regex:1"]),
        log("error5", 200),
        log("error56", 300).expect(&["metric:regex:1"]),
        log("xxerror78", 400),
        log("error99\n", 500),
      ],
    );
  }
}

#[test]
fn default_string_value_workflow() {
  use bd_proto::protos::value_matcher::value_matcher::StringValueMatch;

  // The oneof was added after the original value field. Native treats its absence as "".
  let matcher = LogMatcher {
    matcher: Some(Matcher::BaseMatcher(BaseLogMatcher {
      match_type: Some(base_log_matcher::Match_type::MessageMatch(
        base_log_matcher::MessageMatch {
          string_value_match: MessageField::some(StringValueMatch {
            operator: Operator::OPERATOR_EQUALS.into(),
            ..Default::default()
          }),
          ..Default::default()
        },
      )),
      ..Default::default()
    })),
    ..Default::default()
  };
  let a = state("A").declare_transition_with_actions(
    &state("B"),
    rule!(matcher),
    &[make_emit_counter_action("empty", metric_value(1), vec![])],
  );
  let b = state("B");
  let proto = WorkflowBuilder::new("native-default-string-value", &[&a, &b])
    .with_parallel_execution(Some(4))
    .build();
  run_case(
    proto,
    [
      log("nonempty", 0),
      log("", 100).expect(&["metric:empty:1"]),
      log("", 200).expect(&["metric:empty:1"]),
    ],
  );
}

#[test]
fn new_session_workflow() {
  let c = state("C");
  let b = state("B").declare_transition_with_actions(
    &c,
    rule!(message_equals("foo")),
    &[make_emit_counter_action("log", metric_value(1), vec![])],
  );
  let a = state("A").declare_transition_with_actions(
    &b,
    make_on_new_session_rule(),
    &[make_emit_counter_action("session", metric_value(1), vec![])],
  );
  let proto = WorkflowBuilder::new("native-new-session", &[&a, &b, &c]).build();
  run_case(
    proto,
    [
      log("foo", 0)
        .session("session-1")
        .expect(&["metric:session:1", "metric:log:1"]),
      log("foo", 100).session("session-1"),
      log("foo", 200)
        .session("session-2")
        .expect(&["metric:session:1", "metric:log:1"]),
      log("other", 300).session("session-2"),
    ],
  );
}

#[test]
fn state_change_workflow() {
  let b = state("B");
  let a = state("A").declare_transition_with_actions(
    &b,
    make_fixture_state_change_rule(StateScope::FEATURE_FLAG, "plan", Some("enabled")),
    &[make_emit_counter_action("enabled", metric_value(1), vec![])],
  );
  let proto = WorkflowBuilder::new("native-state-change", &[&a, &b])
    .with_parallel_execution(Some(4))
    .build();
  run_case(
    proto,
    [
      log("ready", 0).session("conformance"),
      log("state-change", 100).flag("plan", Some("disabled")),
      log("state-change", 200)
        .flag("plan", Some("enabled"))
        .expect(&["metric:enabled:1"]),
      log("state-change", 300).flag("plan", Some("disabled")),
      log("state-change", 400)
        .flag("plan", Some("enabled"))
        .expect(&["metric:enabled:1"]),
      log("state-change", 500).flag("plan", None),
    ],
  );
}

#[test]
fn generated_log_workflow() {
  let c = state("C");
  let b = state("B").declare_transition_with_all(
    &c,
    rule!(message_equals("finish")),
    &[make_generate_log_action_proto(
      "derived",
      &[
        (
          "saved",
          TestFieldType::Single(TestFieldRef::SavedFieldId("amount")),
        ),
        (
          "duration",
          TestFieldType::Subtract(
            TestFieldRef::SavedTimestampId("end"),
            TestFieldRef::SavedTimestampId("start"),
          ),
        ),
        (
          "current",
          TestFieldType::Single(TestFieldRef::FieldFromCurrentLog("amount")),
        ),
        (
          "missing",
          TestFieldType::Single(TestFieldRef::FieldFromCurrentLog("missing")),
        ),
      ],
      "derived-id",
      LogType::NORMAL,
    )],
    &[make_save_timestamp_extraction("end")],
  );
  let a = state("A").declare_transition_with_all(
    &b,
    rule!(message_equals("start")),
    &[],
    &[
      make_save_field_extraction("amount", "amount"),
      make_save_timestamp_extraction("start"),
    ],
  );
  let proto = WorkflowBuilder::new("native-generated-log", &[&a, &b, &c]).build();
  let steps = run_case(
    proto,
    [
      log("start", 0).field("amount", "10"),
      log("finish", 3).field("amount", "7"),
      log("finish", 6).field("amount", "7"),
    ],
  );
  assert_eq!(steps[0].generated_logs, [] as [Value; 0]);
  assert_eq!(steps[1].generated_logs.len(), 1);
  assert_eq!(steps[2].generated_logs, [] as [Value; 0]);
  let fields = &steps[1].generated_logs[0]["fields"];
  assert_eq!(fields["duration"], "3");
  assert_eq!(fields["saved"], "10");
  assert_eq!(fields["current"], "7");
  assert!(fields["missing"].is_null());
}

#[test]
fn generated_log_chain_workflow() {
  let d = state("D");
  let c = state("C").declare_transition_with_actions(
    &d,
    rule!(field_equals("_generate_log_id", "second-id")),
    &[make_emit_counter_action("chained", metric_value(1), vec![])],
  );
  let b = state("B").declare_transition_with_actions(
    &c,
    rule!(field_equals("_generate_log_id", "derived-id")),
    &[make_generate_log_action_proto(
      "derived-again",
      &[],
      "second-id",
      LogType::NORMAL,
    )],
  );
  let a = state("A").declare_transition_with_actions(
    &b,
    rule!(message_equals("trigger")),
    &[make_generate_log_action_proto(
      "derived",
      &[],
      "derived-id",
      LogType::NORMAL,
    )],
  );
  let proto = WorkflowBuilder::new("native-generated-chain", &[&a, &b, &c, &d]).build();
  let steps = run_case(
    proto,
    [
      log("trigger", 0),
      log("derived", 1).injected("derived-id"),
      log("derived-again", 2)
        .injected("second-id")
        .expect(&["metric:chained:1"]),
      log("derived-again", 3),
    ],
  );
  assert_eq!(steps[0].generated_logs.len(), 1);
  assert_eq!(steps[1].generated_logs.len(), 1);
  assert_eq!(steps[2].generated_logs, [] as [Value; 0]);
}

#[test]
fn tracing_workflow() {
  let c = state("C");
  let b = state("B").declare_transition(&c, rule!(message_equals("finish")));
  let a = state("A").declare_transition_with_actions(
    &b,
    rule!(message_equals("start")),
    &[make_start_tracing_action()],
  );
  let proto = WorkflowBuilder::new("native-tracing", &[&a, &b, &c]).build();
  run_case(
    proto,
    [
      log("start", 0).expect(&["startTracing"]),
      log("unrelated", 100),
      log("finish", 200),
      log("start", 300).expect(&["startTracing"]),
    ],
  );
}

#[test]
fn separate_clock_workflow() {
  let a = state("A");
  let b = state("B");
  let c = state("C");
  let a = a.declare_transition(&b, rule!(message_equals("start")));
  let b = b.with_timeout(
    &c,
    1.seconds(),
    &[make_emit_counter_action("expired", metric_value(1), vec![])],
  );
  let proto = WorkflowBuilder::new("native-separate-clock", &[&a, &b, &c]).build();
  run_case(
    proto,
    [
      log("start", 10_000).occurred(100),
      log("noise", 10_999).occurred(50_000),
      log("noise", 11_000)
        .occurred(200)
        .expect(&["metric:expired:1"]),
    ],
  );
}

fn branch_loop(id: &str) -> workflow_proto::Workflow {
  let a = state("A");
  let b = state("B");
  let c = state("C");
  let a = a.declare_transition(&b, rule!(message_equals("start")));
  let b = b.declare_transition_with_actions(
    &a,
    rule!(message_equals("repeat")),
    &[make_emit_counter_action(
      "repeated",
      metric_value(1),
      vec![],
    )],
  );
  let b = b.declare_transition_with_actions(
    &c,
    rule!(message_equals("finish")),
    &[make_emit_counter_action(
      "finished",
      metric_value(1),
      vec![],
    )],
  );
  WorkflowBuilder::new(id, &[&a, &b, &c]).build()
}

#[test]
fn branch_loop_workflow() {
  let proto = branch_loop("native-branch-loop");
  run_case(
    proto,
    [
      log("start", 0),
      log("repeat", 100).expect(&["metric:repeated:1"]),
      log("finish", 200),
      log("start", 300),
      log("finish", 400).expect(&["metric:finished:1"]),
    ],
  );
}

#[test]
fn long_branch_loop_workflow() {
  let proto = branch_loop("native-long-branch-loop");
  let events = generated_steps(&["start", "repeat", "finish", "noise"], &[], 128);
  // Check invariants across the generated sequence independently of the exported actions.
  let output = run_case(proto, events);
  let mut seen = BTreeSet::new();
  for event in output {
    let message = event.message.as_str();
    let actions = event.actions;
    assert!(actions.len() <= 1);
    for action in actions {
      let expected = match message {
        "repeat" => "metric:repeated:1",
        "finish" => "metric:finished:1",
        _ => panic!("unexpected action for {message}"),
      };
      assert_eq!(action, expected);
      seen.insert(expected);
    }
  }
  assert_eq!(
    seen,
    BTreeSet::from(["metric:repeated:1", "metric:finished:1"])
  );
}

#[test]
fn exclusive_reset_workflow() {
  let a = state("A");
  let b = state("B");
  let c = state("C");
  let a = a.declare_transition_with_actions(
    &b,
    rule!(message_equals("start")),
    &[make_emit_counter_action("started", metric_value(1), vec![])],
  );
  let b = b.declare_transition_with_actions(
    &c,
    rule!(message_equals("finish")),
    &[make_emit_counter_action(
      "finished",
      metric_value(1),
      vec![],
    )],
  );
  let proto = WorkflowBuilder::new("native-exclusive-reset", &[&a, &b, &c]).build();
  run_case(
    proto,
    [
      log("start", 0).expect(&["metric:started:1"]),
      log("start", 100).expect(&["metric:started:1"]),
      log("finish", 200).expect(&["metric:finished:1"]),
    ],
  );
}

#[test]
fn saved_run_signature_workflow() {
  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let d = state("D");
  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("start")),
    &[make_save_field_extraction("saved_user", "user")],
  );
  b = b.declare_transition(&c, rule!(message_equals("finish")));
  c = c.declare_transition_with_actions(
    &d,
    rule!(message_equals("done")),
    &[make_emit_counter_action(
      "completed",
      metric_value(1),
      vec![],
    )],
  );
  let proto = WorkflowBuilder::new("native-saved-signature", &[&a, &b, &c, &d])
    .with_parallel_execution(Some(3))
    .build();
  run_case(
    proto,
    [
      log("start", 0).field("user", "u1"),
      log("noop", 100),
      log("finish", 200),
      log("start", 300).field("user", "u2"),
      log("noop", 400),
      log("finish", 500),
      log("start", 600).field("user", "u3"),
      log("start", 700).field("user", "u1"),
      log("done", 800).expect(&["metric:completed:1"]),
    ],
  );
}

#[test]
fn saved_value_match_workflow() {
  use bd_proto::protos::log_matcher::log_matcher::LogMatcher;
  use bd_proto::protos::log_matcher::log_matcher::log_matcher::{
    BaseLogMatcher,
    Matcher,
    base_log_matcher,
  };
  use bd_proto::protos::value_matcher::value_matcher::string_value_match::String_value_match_type;
  use bd_proto::protos::value_matcher::value_matcher::{Operator, StringValueMatch};

  let saved_matcher = LogMatcher {
    matcher: Some(Matcher::BaseMatcher(BaseLogMatcher {
      match_type: Some(base_log_matcher::Match_type::MessageMatch(
        base_log_matcher::MessageMatch {
          string_value_match: MessageField::some(StringValueMatch {
            operator: Operator::OPERATOR_EQUALS.into(),
            string_value_match_type: Some(String_value_match_type::SaveFieldId(
              "saved_user".to_string(),
            )),
            ..Default::default()
          }),
          ..Default::default()
        },
      )),
      ..Default::default()
    })),
    ..Default::default()
  };
  let a = state("A").declare_transition_with_extractions(
    &state("B"),
    rule!(message_equals("uid=u123")),
    &[make_save_message_extraction_with_regex(
      "saved_user",
      Some(r"uid=(u\d+)"),
    )],
  );
  let c = state("C");
  let b = state("B").declare_transition_with_actions(
    &c,
    rule!(saved_matcher),
    &[make_emit_counter_action(
      "saved_hit",
      metric_value(1),
      vec![],
    )],
  );
  let proto = WorkflowBuilder::new("native-saved-value-match", &[&a, &b, &c]).build();
  run_case(
    proto,
    [
      log("uid=u123", 0),
      log("u999", 100),
      log("u123", 200).expect(&["metric:saved_hit:1"]),
    ],
  );
}

#[test]
fn saved_int_match_workflow() {
  let saved_matcher = LogMatcher {
    matcher: Some(Matcher::BaseMatcher(BaseLogMatcher {
      match_type: Some(base_log_matcher::Match_type::TagMatch(
        base_log_matcher::TagMatch {
          tag_key: "user".to_string(),
          value_match: Some(base_log_matcher::tag_match::Value_match::IntValueMatch(
            IntValueMatch {
              operator: Operator::OPERATOR_EQUALS.into(),
              int_value_match_type: Some(Int_value_match_type::SaveFieldId("expected".to_string())),
              ..Default::default()
            },
          )),
          ..Default::default()
        },
      )),
      ..Default::default()
    })),
    ..Default::default()
  };
  let a = state("A").declare_transition_with_extractions(
    &state("B"),
    rule!(message_equals("start")),
    &[make_save_field_extraction("expected", "user")],
  );
  let c = state("C");
  let b = state("B").declare_transition_with_actions(
    &c,
    rule!(saved_matcher),
    &[make_emit_counter_action(
      "saved-int-hit",
      metric_value(1),
      vec![],
    )],
  );
  let proto = WorkflowBuilder::new("native-saved-int-match", &[&a, &b, &c]).build();
  run_case(
    proto,
    [
      log("start", 0).field("user", "7"),
      log("check", 100)
        .field("user", "7.9")
        .expect(&["metric:saved-int-hit:1"]),
      log("start", 200).field("user", "7.9"),
      log("check", 300).field("user", "7"),
      log("start", 400).field("user", "13"),
      log("check", 500)
        .field("user", "13.0")
        .expect(&["metric:saved-int-hit:1"]),
      log("start", 600).field("user", "0"),
      log("check", 700)
        .field("user", "NaN")
        .expect(&["metric:saved-int-hit:1"]),
    ],
  );
}

#[test]
fn saved_double_match_workflow() {
  let saved_matcher = LogMatcher {
    matcher: Some(Matcher::BaseMatcher(BaseLogMatcher {
      match_type: Some(base_log_matcher::Match_type::TagMatch(
        base_log_matcher::TagMatch {
          tag_key: "user".to_string(),
          value_match: Some(base_log_matcher::tag_match::Value_match::DoubleValueMatch(
            DoubleValueMatch {
              operator: Operator::OPERATOR_EQUALS.into(),
              double_value_match_type: Some(Double_value_match_type::SaveFieldId(
                "expected".to_string(),
              )),
              ..Default::default()
            },
          )),
          ..Default::default()
        },
      )),
      ..Default::default()
    })),
    ..Default::default()
  };
  let a = state("A").declare_transition_with_extractions(
    &state("B"),
    rule!(message_equals("start")),
    &[make_save_field_extraction("expected", "user")],
  );
  let c = state("C");
  let b = state("B").declare_transition_with_actions(
    &c,
    rule!(saved_matcher),
    &[make_emit_counter_action(
      "saved-double-hit",
      metric_value(1),
      vec![],
    )],
  );
  let proto = WorkflowBuilder::new("native-saved-double-match", &[&a, &b, &c]).build();
  run_case(
    proto,
    [
      log("start", 0).field("user", "13"),
      log("check", 100)
        .field("user", "13.0")
        .expect(&["metric:saved-double-hit:1"]),
      log("start", 200).field("user", "bad"),
      log("check", 300).field("user", "13"),
      log("start", 400).field("user", "NaN"),
      log("check", 500)
        .field("user", "NaN")
        .expect(&["metric:saved-double-hit:1"]),
      log("start", 600).field("user", "+Inf"),
      log("check", 700).field("user", "Inf"),
      log("start", 800).field("user", "1.5"),
      log("check", 900).field("user", "1.5000000000000002"),
    ],
  );
}

#[test]
fn command_details_encode_selectors_and_escape_strings() {
  let text = (0 ..= 127).map(char::from).collect::<String>()
    + "\u{e9}\u{2028}\u{2029}\u{1f680}\",\"injected\":true";
  let selector = WorkflowCommandSelector {
    command_selector: Some(
      workflow_command_selector::Command_selector::RegisteredCommand(
        workflow_command_selector::RegisteredCommand {
          registered_command_id: text.clone(),
          ..Default::default()
        },
      ),
    ),
    arguments: HashMap::from([(
      text.clone(),
      Data {
        data_type: Some(Data_type::StringData(text.clone())),
        ..Default::default()
      },
    )]),
    ..Default::default()
  };
  assert_eq!(
    serde_json::from_str::<Value>(&command_details(Some(&selector))).unwrap(),
    json!({"key": text, "args": {text.clone(): text}})
  );
  assert_eq!(command_details(None), r#"{"key":null,"args":{}}"#);
  for (command, key) in [
    (WellKnownCommandType::TAKE_SCREENSHOT, "take_screenshot"),
    (
      WellKnownCommandType::DUMP_DEVICE_BUFFER,
      "dump_device_buffer",
    ),
    (
      WellKnownCommandType::STACK_SAMPLING_TRACE,
      "stack_sampling_trace",
    ),
    (
      WellKnownCommandType::HEAP_PROFILE_TRACE,
      "heap_profile_trace",
    ),
    (WellKnownCommandType::SYSTEM_TRACE, "system_trace"),
    (WellKnownCommandType::MEMORY_DUMP, "memory_dump"),
    (WellKnownCommandType::TYPE_UNSPECIFIED, "unknown_builtin_0"),
  ] {
    let selector = WorkflowCommandSelector {
      command_selector: Some(workflow_command_selector::Command_selector::BuiltinCommand(
        workflow_command_selector::BuiltinCommand {
          type_: command.into(),
          ..Default::default()
        },
      )),
      ..Default::default()
    };
    assert_eq!(
      serde_json::from_str::<Value>(&command_details(Some(&selector))).unwrap(),
      json!({"key": key, "args": {}})
    );
  }
}

fn sankey_body_workflow(body_rule: Rule) -> AnnotatedWorkflow {
  let finished = state("finished");
  let mut body = state("body");
  let start = state("start").declare_transition_with_extractions(
    &body,
    rule!(message_equals("start")),
    &[make_sankey_extraction(
      "sankey",
      false,
      Value_type::Fixed("start".into()),
    )],
  );
  body = body.clone().declare_transition_with_extractions(
    &body,
    body_rule,
    &[make_sankey_extraction(
      "sankey",
      true,
      Value_type::LogBodyExtracted(true),
    )],
  );
  body = body.declare_transition_with_all(
    &finished,
    rule!(message_equals("finish")),
    &[make_emit_sankey_action("sankey", 2, vec![])],
    &[
      make_sankey_extraction("sankey", false, make_sankey_value_field_extracted("field")),
      make_sankey_extraction("sankey", false, Value_type::Fixed("end".into())),
    ],
  );
  AnnotatedWorkflow::new(WorkflowBuilder::new("sankey", &[&start, &body, &finished]).make_config())
}

fn finish_sankey_body_workflow(workflow: &mut AnnotatedWorkflow) -> SankeyPath {
  let result =
    workflow.process_log(TestLog::new("finish").with_tags(labels! { "field" => "field-value" }));
  let [TriggeredAction::SankeyDiagram(action)] = result.triggered_actions.as_slice() else {
    panic!("expected a completed Sankey path");
  };
  action.path.clone()
}

#[test]
fn sankey_body_values_are_exact_trimmed_and_persisted() {
  let mut workflow = sankey_body_workflow(rule!(field_equals("kind", "body")));
  workflow.process_log(TestLog::new("start"));
  for message in ["discarded", "  caf\u{e9}\n", "  caf\u{e9}\n"] {
    workflow.process_log(TestLog::new(message).with_tags(labels! { "kind" => "body" }));
  }

  let serialized = workflow.workflow.serialize_message_to_bytes().unwrap();
  workflow.workflow = Workflow::deserialize_message_from_bytes(&serialized).unwrap();
  let path = finish_sankey_body_workflow(&mut workflow);
  assert_eq!(
    path.nodes,
    [
      "start",
      "  caf\u{e9}\n",
      "  caf\u{e9}\n",
      "field-value",
      "end"
    ]
  );
  assert!(path.is_trimmed);

  let mut same_path = sankey_body_workflow(rule!(field_equals("kind", "body")));
  same_path.process_log(TestLog::new("start"));
  for _ in 0 .. 2 {
    same_path.process_log(TestLog::new("  caf\u{e9}\n").with_tags(labels! { "kind" => "body" }));
  }
  assert_eq!(
    finish_sankey_body_workflow(&mut same_path).path_id,
    path.path_id
  );
}

#[test]
fn sankey_body_skips_non_string_messages_but_preserves_empty_strings() {
  for message in [
    DataValue::Bytes(LogBinaryData::new(b"binary".to_vec())),
    DataValue::Boolean(true),
    DataValue::Map(LogMapData::default()),
    DataValue::String(String::new()),
  ] {
    let is_string = message.as_str().is_some();
    let mut workflow = sankey_body_workflow(rule!(field_equals("kind", "body")));
    workflow.process_log(TestLog::new("start"));
    let log = Log {
      message,
      fields: [("kind".into(), "body".into())].into(),
      matching_fields: LogFields::default(),
      log_type: LogType::NORMAL,
      log_level: log_level::DEBUG,
      session_id: "session".into(),
      occurred_at: datetime!(2026-01-01 00:00 UTC),
      command_attachment: None,
      capture_session: None,
    };
    workflow.workflow.process_event(
      &workflow.config,
      WorkflowEvent::Log(&log),
      &InMemoryStateReader::default(),
      log.occurred_at,
      0,
      MatchContext::default(),
      &mut workflow.command_last_started_at_ns,
    );
    let path = finish_sankey_body_workflow(&mut workflow);
    let expected = if is_string {
      vec!["start", "", "field-value", "end"]
    } else {
      vec!["start", "field-value", "end"]
    };
    assert_eq!(path.nodes, expected);
    assert!(!path.is_trimmed);
  }
}

#[test]
fn sankey_body_skips_state_changes_without_skipping_field_or_fixed_values() {
  let finished = state("finished");
  let initial = state("initial").declare_transition_with_all(
    &finished,
    make_state_change_rule(Scope::FeatureFlagExposure, "key", make_is_set_match()),
    &[make_emit_sankey_action("sankey", 2, vec![])],
    &[
      make_sankey_extraction("sankey", true, Value_type::LogBodyExtracted(true)),
      make_sankey_extraction("sankey", false, Value_type::Fixed("state-fixed".into())),
      make_sankey_extraction(
        "sankey",
        false,
        make_sankey_value_field_extracted("state-field"),
      ),
    ],
  );
  let mut workflow =
    AnnotatedWorkflow::new(WorkflowBuilder::new("sankey", &[&initial, &finished]).make_config());
  let state_change = StateChange::inserted(
    Scope::FeatureFlagExposure,
    "key",
    string_value("value"),
    datetime!(2026-01-01 00:00 UTC),
  );
  let fields = [("state-field".into(), "state-value".into())].into();
  let matching_fields = LogFields::default();
  let result = workflow.workflow.process_event(
    &workflow.config,
    WorkflowEvent::StateChange(
      &state_change,
      FieldsRef::new(&fields, &matching_fields),
      "session",
    ),
    &InMemoryStateReader::default(),
    state_change.timestamp,
    0,
    MatchContext::default(),
    &mut workflow.command_last_started_at_ns,
  );
  let [TriggeredAction::SankeyDiagram(action)] = result.triggered_actions.as_slice() else {
    panic!("expected a completed Sankey path");
  };
  assert_eq!(action.path.nodes, ["state-fixed", "state-value"]);
}

#[test]
fn command_details_encode_values_and_sort_nested_maps() {
  let values = vec![
    (Data_type::StringData(String::new()), json!("")),
    (Data_type::IntData(u64::MAX), json!(u64::MAX)),
    (Data_type::SintData(i64::MIN), json!(i64::MIN)),
    (Data_type::SintData(i64::MAX), json!(i64::MAX)),
    (Data_type::BoolData(true), json!(true)),
    (Data_type::BoolData(false), json!(false)),
    (Data_type::DoubleData(f64::NAN), json!("NaN")),
    (Data_type::DoubleData(f64::INFINITY), json!("Infinity")),
    (Data_type::DoubleData(f64::NEG_INFINITY), json!("-Infinity")),
    (
      Data_type::BinaryData(BinaryData::default()),
      json!({"base64": ""}),
    ),
    (
      Data_type::BinaryData(BinaryData {
        payload: vec![0],
        ..Default::default()
      }),
      json!({"base64": "AA=="}),
    ),
    (
      Data_type::BinaryData(BinaryData {
        payload: vec![0, 1],
        ..Default::default()
      }),
      json!({"base64": "AAE="}),
    ),
    (
      Data_type::BinaryData(BinaryData {
        payload: vec![0, 1, 2],
        ..Default::default()
      }),
      json!({"base64": "AAEC"}),
    ),
    (
      Data_type::BinaryData(BinaryData {
        payload: vec![0, 1, 2, 255],
        ..Default::default()
      }),
      json!({"base64": "AAEC/w=="}),
    ),
  ];
  for (value, expected) in values {
    let selector = WorkflowCommandSelector {
      arguments: HashMap::from([(
        "value".to_string(),
        Data {
          data_type: Some(value),
          ..Default::default()
        },
      )]),
      ..Default::default()
    };
    assert_eq!(
      serde_json::from_str::<Value>(&command_details(Some(&selector))).unwrap(),
      json!({"key": null, "args": {"value": expected}})
    );
  }
  let entries = HashMap::from([
    ("z".to_string(), Data::default()),
    (
      "a".to_string(),
      Data {
        data_type: Some(Data_type::ArrayData(ArrayData {
          items: vec![Data::default()],
          ..Default::default()
        })),
        ..Default::default()
      },
    ),
  ]);
  let selector = WorkflowCommandSelector {
    arguments: HashMap::from([(
      "nested".to_string(),
      Data {
        data_type: Some(Data_type::MapData(MapData {
          entries: entries.clone(),
          ..Default::default()
        })),
        ..Default::default()
      },
    )]),
    ..Default::default()
  };
  let encoded = command_details(Some(&selector));
  assert_eq!(
    encoded,
    r#"{"key":null,"args":{"nested":{"a":[null],"z":null}}}"#
  );
  let mut reordered = selector;
  let Some(Data_type::MapData(map)) = reordered
    .arguments
    .get_mut("nested")
    .unwrap()
    .data_type
    .as_mut()
  else {
    panic!("expected map");
  };
  map.entries = entries
    .into_iter()
    .collect::<Vec<_>>()
    .into_iter()
    .rev()
    .collect();
  assert_eq!(command_details(Some(&reordered)), encoded);
}

#[test]
fn command_details_encode_finite_float_boundaries() {
  for value in [
    0.0,
    -0.0,
    1.5,
    f64::MIN,
    f64::MAX,
    f64::MIN_POSITIVE,
    f64::from_bits(1),
    1e-100,
    1e100,
  ] {
    let selector = WorkflowCommandSelector {
      arguments: HashMap::from([(
        "value".to_string(),
        Data {
          data_type: Some(Data_type::DoubleData(value)),
          ..Default::default()
        },
      )]),
      ..Default::default()
    };
    let encoded = command_details(Some(&selector));
    let decoded: Value = serde_json::from_str(&encoded).unwrap();
    let number = decoded["args"]["value"].as_f64().unwrap();
    assert_eq!(number.to_bits(), value.to_bits(), "{encoded}");
  }
}

#[test]
fn command_span_preserves_outcome_and_owns_reserved_fields() {
  let started_at = datetime!(2026-01-01 00:00 UTC);
  let span = CommandSpan {
    id: "invocation".into(),
    started_at: Some(started_at),
    command_details: Some(r#"{"key":"original","args":{}}"#.into()),
  };
  let start = span.start_log("session".into(), started_at);
  assert_eq!(start.log_type, LogType::SPAN);
  assert_eq!(start.message.as_str(), Some(COMMAND_START_MESSAGE));
  assert_eq!(
    start.fields.get(LOG_FIELD_NAME_SPAN_TYPE).unwrap().as_str(),
    Some(SPAN_TYPE_START)
  );
  assert!(!start.fields.contains_key(LOG_FIELD_NAME_DURATION_MS));
  assert!(!start.fields.contains_key(LOG_FIELD_NAME_RESULT));
  assert!(
    !start
      .fields
      .contains_key(LOG_FIELD_NAME_COMMAND_CANCELLATION_REASON)
  );
  assert!(start.command_attachment.is_none());

  let end = CommandOutcome {
    succeeded: false,
    message: Some("handler failed".into()),
    fields: [
      ("count".into(), DataValue::U64(7)),
      (LOG_FIELD_NAME_SPAN_ID.into(), "spoofed".into()),
      (LOG_FIELD_NAME_COMMAND_DETAILS.into(), "spoofed".into()),
      (LOG_FIELD_NAME_SPAN_NAME.into(), "spoofed".into()),
      (LOG_FIELD_NAME_SPAN_TYPE.into(), SPAN_TYPE_START.into()),
      ("_span_extra".into(), "spoofed".into()),
      (LOG_FIELD_NAME_DURATION_MS.into(), "999".into()),
      (LOG_FIELD_NAME_RESULT.into(), "spoofed".into()),
      (
        LOG_FIELD_NAME_COMMAND_CANCELLATION_REASON.into(),
        "spoofed".into(),
      ),
    ]
    .into(),
    attachment: None,
  }
  .into_log("session".into(), started_at + 125.milliseconds(), &span);
  assert_eq!(end.log_type, LogType::SPAN);
  assert_eq!(end.log_level, log_level::ERROR);
  assert_eq!(end.message.as_str(), Some(COMMAND_OUTCOME_MESSAGE));
  assert_eq!(end.session_id, start.session_id);
  for key in [
    LOG_FIELD_NAME_SPAN_ID,
    LOG_FIELD_NAME_SPAN_NAME,
    LOG_FIELD_NAME_COMMAND_DETAILS,
  ] {
    assert_eq!(end.fields.get(key), start.fields.get(key));
  }
  assert_eq!(
    start
      .fields
      .get(LOG_FIELD_NAME_COMMAND_DETAILS)
      .unwrap()
      .as_str(),
    span.command_details.as_deref()
  );
  assert_eq!(
    end.fields.get(LOG_FIELD_NAME_SPAN_TYPE).unwrap().as_str(),
    Some(SPAN_TYPE_END)
  );
  assert_eq!(
    end.fields.get(LOG_FIELD_NAME_DURATION_MS).unwrap().as_str(),
    Some("125")
  );
  assert_eq!(
    end.fields.get(LOG_FIELD_NAME_RESULT).unwrap().as_str(),
    Some(SPAN_RESULT_FAILURE)
  );
  assert_eq!(
    end
      .fields
      .get(LOG_FIELD_NAME_COMMAND_MESSAGE)
      .unwrap()
      .as_str(),
    Some("handler failed")
  );
  assert_eq!(end.fields.get("count"), Some(&DataValue::U64(7)));
  assert!(!end.fields.contains_key("_span_extra"));
  assert!(
    !end
      .fields
      .contains_key(LOG_FIELD_NAME_COMMAND_CANCELLATION_REASON)
  );
}

#[test]
fn command_cancellation_reasons_preserve_span_identity_and_emit_canceled_result() {
  let started_at = datetime!(2026-01-01 00:00 UTC);
  for (reason, value, message) in [
    (
      CommandCancellationReason::SessionChanged,
      "session_changed",
      "Command cancelled: session changed",
    ),
    (
      CommandCancellationReason::WorkflowReset,
      "workflow_reset",
      "Command cancelled: workflow reset",
    ),
    (
      CommandCancellationReason::SdkRestart,
      "sdk_restart",
      "Command cancelled: SDK restart",
    ),
  ] {
    let span = CommandSpan {
      id: "original-invocation".into(),
      started_at: Some(started_at),
      command_details: Some(r#"{"key":"original","args":{}}"#.into()),
    };
    let log = reason.into_log("original-session".into(), started_at + 1.seconds(), &span);
    assert_eq!(reason.as_str(), value);
    assert_eq!(reason.message(), message);
    assert_eq!(log.log_type, LogType::SPAN);
    assert_eq!(log.log_level, log_level::ERROR);
    assert_eq!(log.message.as_str(), Some(COMMAND_OUTCOME_MESSAGE));
    assert_eq!(log.session_id.as_ref(), "original-session");
    for (field, expected) in [
      (LOG_FIELD_NAME_SPAN_ID, "original-invocation"),
      (LOG_FIELD_NAME_SPAN_TYPE, SPAN_TYPE_END),
      (LOG_FIELD_NAME_DURATION_MS, "1000"),
      (LOG_FIELD_NAME_RESULT, SPAN_RESULT_CANCELED),
      (LOG_FIELD_NAME_COMMAND_CANCELLATION_REASON, value),
      (LOG_FIELD_NAME_COMMAND_MESSAGE, message),
      (
        LOG_FIELD_NAME_COMMAND_DETAILS,
        span.command_details.as_deref().unwrap(),
      ),
    ] {
      assert_eq!(log.fields.get(field).unwrap().as_str(), Some(expected));
    }
    assert!(log.command_attachment.is_none());
  }
}

#[test]
fn ordinary_command_outcomes_cannot_spoof_cancellation() {
  let now = datetime!(2026-01-01 00:00 UTC);
  let span = CommandSpan {
    id: "invocation".into(),
    started_at: Some(now),
    command_details: None,
  };
  for succeeded in [false, true] {
    let log = CommandOutcome {
      succeeded,
      message: None,
      fields: [
        (
          LOG_FIELD_NAME_COMMAND_CANCELLATION_REASON.into(),
          "session_changed".into(),
        ),
        (LOG_FIELD_NAME_RESULT.into(), SPAN_RESULT_CANCELED.into()),
        (LOG_FIELD_NAME_COMMAND_DETAILS.into(), "spoofed".into()),
      ]
      .into(),
      attachment: None,
    }
    .into_log("session".into(), now, &span);
    assert!(!log.fields.contains_key(LOG_FIELD_NAME_COMMAND_DETAILS));
    assert!(
      !log
        .fields
        .contains_key(LOG_FIELD_NAME_COMMAND_CANCELLATION_REASON)
    );
    assert_eq!(
      log.fields.get(LOG_FIELD_NAME_RESULT).unwrap().as_str(),
      Some(
        if succeeded {
          SPAN_RESULT_SUCCESS
        } else {
          SPAN_RESULT_FAILURE
        }
      )
    );
  }
}

#[test]
fn command_span_handles_backward_clock_and_legacy_pending_state() {
  let started_at = datetime!(2026-01-01 00:00 UTC);
  let span = CommandSpan {
    id: "invocation".into(),
    started_at: Some(started_at),
    command_details: None,
  };
  assert_eq!(
    span
      .fields(SPAN_TYPE_END, started_at - 1.seconds())
      .get(LOG_FIELD_NAME_DURATION_MS)
      .unwrap()
      .as_str(),
    Some("0"),
  );
  let old_pending = PendingCommand {
    completion_token: "old-invocation".into(),
    transition_index: 1,
    completion_received: false,
    started_at: None,
    command_details: None,
  };
  let recovered =
    PendingCommand::deserialize_message_from_bytes(b"\x0a\x0eold-invocation\x10\x01").unwrap();
  assert_eq!(recovered, old_pending);
  assert!(
    !CommandSpan {
      id: recovered.completion_token,
      started_at: recovered.started_at.map(|timestamp| timestamp.0),
      command_details: recovered.command_details,
    }
    .fields(SPAN_TYPE_END, started_at)
    .contains_key(LOG_FIELD_NAME_DURATION_MS)
  );

  let pending = PendingCommand {
    started_at: Some(TimestampMicros(started_at)),
    command_details: Some(r#"{"key":"original","args":{"input":7}}"#.into()),
    ..old_pending
  };
  let bytes = pending.serialize_message_to_bytes().unwrap();
  assert_eq!(
    PendingCommand::deserialize_message_from_bytes(&bytes).unwrap(),
    pending
  );
}

#[test]
fn traversal_matched_logs_counts_persisted() {
  let start = state("start");
  let b = state("b");
  let c = state("c");
  let done = state("done");
  let start = start.declare_transition(&b, rule!(message_equals("A")));
  let b = b.declare_transition(&c, rule!(message_equals("B")));
  let c = c.declare_transition(&done, rule!(message_equals("C")));

  let config = WorkflowBuilder::new("workflow-serialization", &[&start, &b, &c, &done]).build();
  let config = Config::new(config, WorkflowDebugMode::None).unwrap();

  let now = datetime!(2026-02-03 05:00:00 UTC);

  let traversal = crate::workflow::Traversal::new(
    &config,
    2,
    crate::workflow::TraversalExtractions::default(),
    now,
    false,
  )
  .expect("state has transitions");

  assert_eq!(1, traversal.matched_logs_counts.len());
  assert_eq!(0, traversal.matched_logs_counts[0]);

  let run = Run {
    traversals: vec![traversal],
    matched_logs_count: 0,
    first_progress_occurred_at: None,
    tracing_active: false,
  };

  let workflow = Workflow::new_from_parts(
    config.inner().id().to_string(),
    vec![run.clone()],
    None,
    false,
  );

  let mut bytes = workflow
    .serialize_message_to_bytes()
    .expect("serialize workflow");
  let mut reader = Cursor::new(&mut bytes);
  let decoded =
    Workflow::deserialize_message_from_reader(&mut reader).expect("deserialize workflow");

  let decoded_run = decoded.runs().first().expect("run present");
  let decoded_traversal = decoded_run.traversals().first().expect("traversal present");

  assert_eq!(
    run.traversals[0].matched_logs_counts,
    decoded_traversal.matched_logs_counts
  );
}

//
// AnnotatedWorkflow
//

// A convenience wrapper that's supposed to reduce the amount of
// boilerplate code needed to tests workflows. Combines configuration and
// state of a given workflow into one entity for easier passing to method/macro
// calls.
pub struct AnnotatedWorkflow {
  pub config: Config,
  pub workflow: Workflow,
  pub command_last_started_at_ns: HashMap<String, i64>,
}

impl AnnotatedWorkflow {
  pub fn new(config: Config) -> Self {
    Self {
      workflow: Workflow::new(config.inner().id().to_string(), true),
      config,
      command_last_started_at_ns: HashMap::new(),
    }
  }

  pub fn runs(&self) -> &[Run] {
    self.workflow.runs()
  }

  pub fn is_in_initial_state(&self) -> bool {
    self.workflow.is_in_initial_state()
  }

  pub fn runs_state_list(&self) -> Vec<String> {
    self.workflow.runs_states(&self.config)
  }

  pub fn traversals_state_list(&self, run_index: usize) -> Vec<String> {
    self.workflow.traversals_states(&self.config, run_index)
  }

  fn process_log(&mut self, log: TestLog) -> WorkflowResult<'_> {
    self.process_log_with_roll(log, 0)
  }

  fn process_log_with_roll(&mut self, log: TestLog, sampled_roll: u32) -> WorkflowResult<'_> {
    self.workflow.process_event(
      &self.config,
      WorkflowEvent::Log(&bd_log_primitives::Log {
        log_type: log.log_type,
        log_level: log.log_level,
        message: LogMessage::String(log.message),
        session_id: log.session.unwrap_or_else(|| "foo".to_string()).into(),
        occurred_at: log.occurred_at,
        fields: bd_test_helpers::workflow::make_tags(log.tags),
        matching_fields: LogFields::new(),
        command_attachment: None,
        capture_session: None,
      }),
      &bd_state::InMemoryStateReader::default(),
      log.now,
      sampled_roll,
      bd_log_matcher::matcher::MatchContext::default(),
      &mut self.command_last_started_at_ns,
    )
  }

  fn process_injected_log(&mut self, log: &Log, now: OffsetDateTime) -> WorkflowResult<'_> {
    self.workflow.process_event(
      &self.config,
      WorkflowEvent::Log(log),
      &InMemoryStateReader::default(),
      now,
      0,
      MatchContext::default(),
      &mut self.command_last_started_at_ns,
    )
  }

  fn process_session_start(&mut self, log: TestLog) -> WorkflowResult<'_> {
    self.workflow.process_event(
      &self.config,
      WorkflowEvent::SessionStart(&bd_log_primitives::Log {
        log_type: log.log_type,
        log_level: log.log_level,
        message: LogMessage::String(log.message),
        session_id: log.session.unwrap_or_else(|| "foo".to_string()).into(),
        occurred_at: log.occurred_at,
        fields: bd_test_helpers::workflow::make_tags(log.tags),
        matching_fields: LogFields::new(),
        command_attachment: None,
        capture_session: None,
      }),
      &bd_state::InMemoryStateReader::default(),
      log.now,
      0,
      bd_log_matcher::matcher::MatchContext::default(),
      &mut self.command_last_started_at_ns,
    )
  }

  fn process_state_change(&mut self, change: &StateChange) -> WorkflowResult<'_> {
    let fields = LogFields::new();
    self.workflow.process_event(
      &self.config,
      WorkflowEvent::StateChange(
        change,
        bd_log_primitives::FieldsRef::new(&fields, &fields),
        "conformance",
      ),
      &bd_state::InMemoryStateReader::default(),
      change.timestamp,
      0,
      bd_log_matcher::matcher::MatchContext::default(),
      &mut self.command_last_started_at_ns,
    )
  }
}

/// Asserts that the states of workflow' runs are equal to expected
/// list of states.
/// The macro assumes that each run has only one traversals.
/// For macros that don't meet this condition `assert_active_run_traversals`
/// macro should be used instead.
#[macro_export]
macro_rules! assert_active_runs {
    ($workflow_annotated:expr; $($state_id:expr),+) => {
      let expected_states = [$($state_id,)+];

      pretty_assertions::assert_eq!(
        expected_states.len(),
        $workflow_annotated.workflow.runs().len(),
        "workflow runs' states list ({:?}) and expected states list ({:?}) have different lengths",
        $workflow_annotated.runs_state_list(),
        expected_states
      );

      for (index, id) in expected_states.iter().enumerate() {
        let expected_state_index = $workflow_annotated.config.inner().states().iter()
          .position(|state| state.id() == *id);
        assert!(
          expected_state_index.is_some(),
          "failed to find state with \"{}\" ID", *id
        );
        pretty_assertions::assert_eq!(
          1,
          $workflow_annotated.workflow.runs()[index].traversals.len(),
          "run has more than 1 traversal, use `assert_active_run_traversals` macro instead"
        );
        pretty_assertions::assert_eq!(
          expected_state_index.unwrap(),
          $workflow_annotated.workflow.runs()[index].traversals[0].state_index,
          "workflow runs' states list ({:?}) doesn't match expected states list ({:?}) length",
          $workflow_annotated.runs_state_list(),
          expected_states
        );
      }

      for run in &$workflow_annotated.workflow.runs {
        pretty_assertions::assert_eq!(1, run.traversals.len());
      }
    };
  }

/// Asserts that the states of given workflow run's traversals are equal
/// to expected list of states.
#[macro_export]
macro_rules! assert_active_run_traversals {
    ($annotated_workflow:expr; $run_index:expr; $($state_id:expr),+) => {
      #[allow(unused_comparisons)]
      let run_exists = $annotated_workflow.workflow.runs.len() >= $run_index;
      assert!(
        run_exists,
        "run with index ({}) doesn't exist, workflow has only {} runs: {:?}",
        $run_index,
        $annotated_workflow.workflow.runs().len(),
        $annotated_workflow.runs_state_list()
      );

      let expected_states = [$($state_id,)+];
      pretty_assertions::assert_eq!(
        expected_states.len(),
        $annotated_workflow.workflow.runs()[$run_index].traversals.len(),
        "workflow run traversals' states list ({:?}) \
         and expected states list ({:?}) have different lengths",
        $annotated_workflow.traversals_state_list($run_index),
        expected_states
      );

      for (index, id) in expected_states.iter().enumerate() {
        let expected_state_index = $annotated_workflow.config.inner().states().iter()
        .position(|state| state.id() == *id);
        assert!(
          expected_state_index.is_some(),
          "failed to find state with \"{}\" ID", *id
        );
        pretty_assertions::assert_eq!(
          expected_state_index.unwrap(),
          $annotated_workflow.workflow.runs()[$run_index].traversals[index].state_index,
          "workflow runs traversals' states list ({:?}) doesn't match expected states list ({:?})",
          $annotated_workflow.traversals_state_list($run_index),
          expected_states
        );
      }
    };
  }

#[test]
fn one_state_workflow() {
  let a = state("A");

  let config = WorkflowBuilder::new("1", &[&a]).build();
  assert_eq!(
    Config::new(config, WorkflowDebugMode::None)
      .err()
      .unwrap()
      .to_string(),
    "invalid workflow configuration: initial state must have at least one transition"
  );
}

#[test]
fn run_command_action_is_rejected() {
  let command_selector = WorkflowCommandSelector {
    command_selector: Some(
      workflow_command_selector::Command_selector::RegisteredCommand(
        workflow_command_selector::RegisteredCommand {
          registered_command_id: "eb795954-2383-41f9-b8ff-03e32c0d84d4".to_string(),
          ..Default::default()
        },
      ),
    ),
    ..Default::default()
  };

  let mut run_command = workflow_proto::workflow::action::ActionRunCommand::new();
  run_command.command_selector = MessageField::some(command_selector);

  let b = state("B");
  let a = state("A").declare_transition_with_actions(
    &b,
    rule!(message_equals("foo")),
    &[Action_type::ActionRunCommand(run_command)],
  );
  let config = WorkflowBuilder::new("1", &[&a, &b]).build();

  assert_eq!(
    "workflow run command actions are not supported",
    Config::new(config, WorkflowDebugMode::None)
      .unwrap_err()
      .to_string()
  );
}

#[test]
fn unknown_state_reference_workflow() {
  let mut a = state("A");
  let b = state("B");

  a = a.declare_transition_with_actions(
    &b,
    rule!(message_equals("foo")),
    &[make_flush_buffers_action(&["foo_buffer_id"], None, "foo")],
  );

  let config = WorkflowBuilder::new("1", &[&a]).build();
  assert_eq!(
    Config::new(config, WorkflowDebugMode::None)
      .err()
      .unwrap()
      .to_string(),
    "invalid workflow state configuration: reference to an unexisting state"
  );
}

#[test]
fn timeout_no_parallel_match() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition_with_actions(
    &b,
    rule!(message_equals("foo")),
    &[make_emit_counter_action(
      "foo_metric",
      metric_value(1),
      vec![],
    )],
  );
  b = b.with_timeout(
    &c,
    1.seconds(),
    &[make_emit_counter_action(
      "timeout_metric",
      metric_value(1),
      vec![],
    )],
  );

  let config = WorkflowBuilder::new("1", &[&a, &b, &c]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  // Advance to the timeout.
  let result = workflow.process_log(TestLog::new("foo").with_now(datetime!(2023-01-01 00:00 UTC)));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::EmitMetric(&ActionEmitMetric {
        id: "foo_metric".to_string(),
        tags: BTreeMap::new(),
        multi_tag: None,
        increment: ValueIncrement::Fixed(1),
        metric_type: MetricType::Counter,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: true,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(0)
        ),
        WorkflowDebugStateKey::StartOrReset
      ],
    }
  );
  assert_active_runs!(workflow; "B");

  // Some other random log should timeout and leave the initial state run.
  let result =
    workflow.process_log(TestLog::new("bar").with_now(datetime!(2023-01-01 00:00:01 UTC)));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::EmitMetric(&ActionEmitMetric {
        id: "timeout_metric".to_string(),
        tags: BTreeMap::new(),
        multi_tag: None,
        increment: ValueIncrement::Fixed(1),
        metric_type: MetricType::Counter,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 0,
        processed_timeout: true,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "B".to_string(),
        WorkflowDebugTransitionType::Timeout
      )],
    }
  );
  assert_active_runs!(workflow; "A");

  // Start the timeout again.
  let result =
    workflow.process_log(TestLog::new("foo").with_now(datetime!(2023-01-01 00:00:02 UTC)));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::EmitMetric(&ActionEmitMetric {
        id: "foo_metric".to_string(),
        tags: BTreeMap::new(),
        multi_tag: None,
        increment: ValueIncrement::Fixed(1),
        metric_type: MetricType::Counter,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: true,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "A".to_string(),
        WorkflowDebugTransitionType::Normal(0)
      )],
    }
  );
  assert_active_runs!(workflow; "B");

  // Reset the workflow which will advance the initial state run and remove the other run.
  let result =
    workflow.process_log(TestLog::new("foo").with_now(datetime!(2023-01-01 00:00:02 UTC)));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::EmitMetric(&ActionEmitMetric {
        id: "foo_metric".to_string(),
        tags: BTreeMap::new(),
        multi_tag: None,
        increment: ValueIncrement::Fixed(1),
        metric_type: MetricType::Counter,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: true,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "A".to_string(),
        WorkflowDebugTransitionType::Normal(0)
      )],
    }
  );
  assert_active_runs!(workflow; "B");
}

#[test]
fn parallel_execution_resets_oldest_run_when_max_active_runs_reached() {
  let a = state("A");
  let mut b = state("B");
  let c = state("C");

  let a = a.declare_transition(&b, rule!(message_equals("start")));
  b = b.declare_transition(&c, rule!(message_equals("finish")));

  let config = WorkflowBuilder::new("1", &[&a, &b, &c])
    .with_parallel_execution(Some(3))
    .make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  workflow.process_log(TestLog::new("start"));
  assert_active_runs!(workflow; "B");

  workflow.process_log(TestLog::new("start"));
  assert_active_runs!(workflow; "B", "B");

  workflow.process_log(TestLog::new("start"));
  assert_active_runs!(workflow; "B", "B", "B");

  // Max active runs is reached and there is no initial run, so the oldest run is reset
  // and replaced by a fresh initial run.
  workflow.process_log(TestLog::new("noop"));
  assert_active_runs!(workflow; "A", "B", "B");
}

#[test]
fn parallel_execution_replaces_existing_run_with_same_save_field_signature() {
  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let d = state("D");

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("start")),
    &[make_save_field_extraction("saved_user", "user")],
  );
  b = b.declare_transition(&c, rule!(message_equals("finish")));
  c = c.declare_transition(&d, rule!(message_equals("done")));

  let config = WorkflowBuilder::new("1", &[&a, &b, &c, &d])
    .with_parallel_execution(Some(3))
    .make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  // Create the initial active run with signature user=u1.
  workflow.process_log(TestLog::new("start").with_tags(labels! { "user" => "u1" }));
  assert_active_runs!(workflow; "B");

  // Create an initial run, then advance the existing run so we can verify replacement resets it.
  workflow.process_log(TestLog::new("noop"));
  assert_active_runs!(workflow; "A", "B");

  workflow.process_log(TestLog::new("finish"));
  assert_active_runs!(workflow; "A", "C");

  // Matching the same SaveField signature should replace the existing run instead of creating
  // another independent run.
  workflow.process_log(TestLog::new("start").with_tags(labels! { "user" => "u1" }));
  assert_active_runs!(workflow; "B");
}

#[test]
fn parallel_execution_keeps_distinct_runs_for_different_save_field_signatures() {
  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let d = state("D");

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("start")),
    &[make_save_field_extraction("saved_user", "user")],
  );
  b = b.declare_transition(&c, rule!(message_equals("finish")));
  c = c.declare_transition(&d, rule!(message_equals("done")));

  let config = WorkflowBuilder::new("1", &[&a, &b, &c, &d])
    .with_parallel_execution(Some(3))
    .make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  workflow.process_log(TestLog::new("start").with_tags(labels! { "user" => "u1" }));
  workflow.process_log(TestLog::new("noop"));
  workflow.process_log(TestLog::new("finish"));
  assert_active_runs!(workflow; "A", "C");

  // Different SaveField signatures should remain distinct parallel runs.
  workflow.process_log(TestLog::new("start").with_tags(labels! { "user" => "u2" }));
  assert_active_runs!(workflow; "B", "C");
}

#[test]
fn parallel_execution_replaces_matching_run_at_capacity_without_evicting_other_run() {
  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let d = state("D");

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("start")),
    &[make_save_field_extraction("saved_user", "user")],
  );
  b = b.declare_transition(&c, rule!(message_equals("finish")));
  c = c.declare_transition(&d, rule!(message_equals("done")));

  let config = WorkflowBuilder::new("1", &[&a, &b, &c, &d])
    .with_parallel_execution(Some(3))
    .make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  // Build a run with signature user=u1 and move it to C.
  workflow.process_log(TestLog::new("start").with_tags(labels! { "user" => "u1" }));
  workflow.process_log(TestLog::new("noop"));
  workflow.process_log(TestLog::new("finish"));
  assert_active_runs!(workflow; "A", "C");

  // Build a second run with signature user=u2 and move it to C.
  workflow.process_log(TestLog::new("start").with_tags(labels! { "user" => "u2" }));
  assert_active_runs!(workflow; "B", "C");

  workflow.process_log(TestLog::new("noop"));
  assert_active_runs!(workflow; "A", "B", "C");

  workflow.process_log(TestLog::new("finish"));
  assert_active_runs!(workflow; "A", "C", "C");

  // Move the initial run to B so we are at max capacity with no initial run.
  workflow.process_log(TestLog::new("start").with_tags(labels! { "user" => "u3" }));
  assert_active_runs!(workflow; "B", "C", "C");

  // At capacity and without an initial run, seeing user=u1 again should replace only the
  // matching run (u1) back to B while preserving the other run (u2) in C.
  workflow.process_log(TestLog::new("start").with_tags(labels! { "user" => "u1" }));
  assert_active_runs!(workflow; "B", "C", "B");
}

#[test]
fn parallel_execution_does_not_replace_without_initial_run_progress() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("start")),
    &[make_save_field_extraction("saved_user", "user")],
  );
  b = b.declare_transition(&c, rule!(message_equals("finish")));

  let config = WorkflowBuilder::new("1", &[&a, &b, &c])
    .with_parallel_execution(Some(3))
    .make_config();

  let now = datetime!(2026-01-01 00:00:00 UTC);
  let mut initial_traversal = crate::workflow::Traversal::new(
    &config,
    0,
    crate::workflow::TraversalExtractions::default(),
    now,
    false,
  )
  .unwrap();
  initial_traversal
    .extractions
    .fields
    .insert("saved_user".to_string(), "u1".to_string());

  let mut active_traversal = crate::workflow::Traversal::new(
    &config,
    1,
    crate::workflow::TraversalExtractions::default(),
    now,
    false,
  )
  .unwrap();
  active_traversal
    .extractions
    .fields
    .insert("saved_user".to_string(), "u1".to_string());

  let initial_run = Run {
    traversals: vec![initial_traversal],
    matched_logs_count: 0,
    first_progress_occurred_at: None,
    tracing_active: false,
  };
  let active_run = Run {
    traversals: vec![active_traversal],
    matched_logs_count: 0,
    first_progress_occurred_at: None,
    tracing_active: false,
  };

  let workflow = Workflow::new_from_parts(
    config.inner().id().to_string(),
    vec![initial_run, active_run],
    None,
    false,
  );
  let mut workflow = AnnotatedWorkflow {
    config,
    workflow,
    command_last_started_at_ns: HashMap::new(),
  };

  // The initial run does not match this event and should not replace the active run, even if the
  // SaveField maps happen to normalize to the same values.
  workflow.process_log(TestLog::new("noop"));
  assert_active_runs!(workflow; "A", "B");
}

#[test]
fn parallel_execution_uses_default_for_zero_max_active_runs() {
  let a = state("A");
  let b = state("B");
  let a = a.declare_transition(&b, rule!(message_equals("foo")));

  let config = WorkflowBuilder::new("1", &[&a, &b])
    .with_parallel_execution(Some(0))
    .build();

  let config = Config::new(config, WorkflowDebugMode::None).unwrap();

  assert_eq!(
    config.inner().execution(),
    crate::config::Execution::Parallel {
      max_active_runs: 10,
    }
  );
}

#[test]
fn save_field_extracts_from_message_body() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("start")),
    &[make_save_message_extraction("saved_message")],
  );
  b = b.declare_transition(&c, rule!(message_equals("finish")));

  let config = WorkflowBuilder::new("1", &[&a, &b, &c]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  workflow.process_log(TestLog::new("start"));
  assert_active_runs!(workflow; "B");
  assert_eq!(
    workflow.workflow.runs()[0].traversals[0]
      .extractions
      .fields
      .get("saved_message")
      .unwrap(),
    "start"
  );
}

#[test]
fn save_field_extracts_regex_capture_from_message_body() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("uid=u123")),
    &[make_save_message_extraction_with_regex(
      "saved_user",
      Some(r"uid=(u\d+)"),
    )],
  );
  b = b.declare_transition(&c, rule!(message_equals("finish")));

  let config = WorkflowBuilder::new("1", &[&a, &b, &c]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  workflow.process_log(TestLog::new("uid=u123"));
  assert_active_runs!(workflow; "B");
  assert_eq!(
    workflow.workflow.runs()[0].traversals[0]
      .extractions
      .fields
      .get("saved_user")
      .unwrap(),
    "u123"
  );
}

#[test]
fn save_field_regex_capture_no_match_does_not_save_value() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("start")),
    &[make_save_field_extraction_with_regex(
      "saved_user",
      "user",
      Some(r"^id-(\d+)$"),
    )],
  );
  b = b.declare_transition(&c, rule!(message_equals("finish")));

  let config = WorkflowBuilder::new("1", &[&a, &b, &c]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  workflow.process_log(TestLog::new("start").with_tags(labels! { "user" => "u123" }));
  assert_active_runs!(workflow; "B");
  assert!(
    workflow.workflow.runs()[0].traversals[0]
      .extractions
      .fields
      .get("saved_user")
      .is_none()
  );
}

#[test]
fn save_field_with_invalid_regex_capture_is_rejected() {
  let mut a = state("A");
  let b = state("B");

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("start")),
    &[make_save_message_extraction_with_regex(
      "saved_message",
      Some("("),
    )],
  );

  let config = WorkflowBuilder::new("1", &[&a, &b]).build();
  let error = Config::new(config, WorkflowDebugMode::None)
    .err()
    .unwrap()
    .to_string();
  assert!(error.starts_with("invalid transition configuration: invalid regex capture"));
}

#[test]
fn save_field_with_multiple_regex_capture_groups_is_rejected() {
  let mut a = state("A");
  let b = state("B");

  a = a.declare_transition_with_extractions(
    &b,
    rule!(message_equals("start")),
    &[make_save_message_extraction_with_regex(
      "saved_message",
      Some(r"(foo)-(bar)"),
    )],
  );

  let config = WorkflowBuilder::new("1", &[&a, &b]).build();
  assert_eq!(
    Config::new(config, WorkflowDebugMode::None)
      .err()
      .unwrap()
      .to_string(),
    "invalid transition configuration: regex capture must contain exactly one capture group"
  );
}

#[test]
fn metric_multi_tag_with_invalid_regex_is_rejected() {
  let mut a = state("A");
  let b = state("B");

  a = a.declare_transition_with_actions(
    &b,
    rule!(message_equals("start")),
    &[
      workflow_proto::workflow::action::Action_type::ActionEmitMetric(
        workflow_proto::workflow::action::ActionEmitMetric {
          id: "metric".to_string(),
          tags: vec![],
          multi_tag: protobuf::MessageField::some(workflow_proto::MultiTag {
            scope: bd_proto::protos::state::scope::StateScope::FEATURE_FLAG.into(),
            key_tag_name: "experiment".to_string(),
            value_tag_name: "variant".to_string(),
            key_regex: Some("(".to_string()),
            ..Default::default()
          }),
          metric_type: Some(
            workflow_proto::workflow::action::action_emit_metric::Metric_type::Counter(
              workflow_proto::workflow::action::action_emit_metric::Counter::default(),
            ),
          ),
          value_extractor_type: Some(
            workflow_proto::workflow::action::action_emit_metric::Value_extractor_type::Fixed(1),
          ),
          ..Default::default()
        },
      ),
    ],
  );

  let config = WorkflowBuilder::new("1", &[&a, &b]).build();
  let error = Config::new(config, WorkflowDebugMode::None)
    .err()
    .unwrap()
    .to_string();
  assert!(error.starts_with("invalid multi tag key regex"));
}

#[test]
fn timeout_not_start() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");
  let d = state("D");

  a = a.declare_transition(&b, rule!(message_equals("foo")));
  b = b
    .declare_transition_with_actions(
      &c,
      rule!(message_equals("bar")),
      &[make_flush_buffers_action(&["bar_buffer_id"], None, "bar")],
    )
    .with_timeout(
      &d,
      1.seconds(),
      &[make_emit_counter_action(
        "bar_metric",
        metric_value(1),
        vec![],
      )],
    );

  let config = WorkflowBuilder::new("1", &[&a, &b, &c, &d]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  // Does not match, no transition and no timeout.
  workflow.process_log(TestLog::new("something else"));
  assert_active_runs!(workflow; "A");

  // Transitions to "B", starts the timeout.
  workflow.process_log(TestLog::new("foo").with_now(datetime!(2023-01-01 00:00 UTC)));
  assert_active_runs!(workflow; "B");

  // Does not match, does not progress timeout and does not reset.
  workflow
    .process_log(TestLog::new("something else").with_now(datetime!(2023-01-01 00:00:00.1 UTC)));
  assert_active_runs!(workflow; "A", "B");

  // Now hit the timeout, leaving the initial state run.
  let result = workflow
    .process_log(TestLog::new("something else").with_now(datetime!(2023-01-01 00:00:01 UTC)));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::EmitMetric(&ActionEmitMetric {
        id: "bar_metric".to_string(),
        tags: BTreeMap::new(),
        multi_tag: None,
        increment: ValueIncrement::Fixed(1),
        metric_type: MetricType::Counter,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 0,
        processed_timeout: true,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "B".to_string(),
        WorkflowDebugTransitionType::Timeout
      )],
    }
  );
  assert_active_runs!(workflow; "A");

  // Progress through to make sure not timing out works as expected.
  workflow.process_log(TestLog::new("foo").with_now(datetime!(2023-01-01 00:00:02 UTC)));
  assert_active_runs!(workflow; "B");
  let result =
    workflow.process_log(TestLog::new("bar").with_now(datetime!(2023-01-01 00:00:02.1 UTC)));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::FlushBuffers(&ActionFlushBuffers {
        id: FlushBufferId::WorkflowActionId("bar".to_string()),
        buffer_ids: BTreeSet::from(["bar_buffer_id".to_string()]),
        streaming: None,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "B".to_string(),
        WorkflowDebugTransitionType::Normal(0)
      )],
    }
  );
  assert_active_runs!(workflow; "A");
}

#[test]
fn initial_state_run_does_not_have_timeout() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");
  let d = state("D");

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
  b = b.declare_transition_with_actions(
    &d,
    rule!(message_equals("bar")),
    &[make_emit_counter_action(
      "bar_metric",
      metric_value(1),
      vec![],
    )],
  );

  let config = WorkflowBuilder::new("1", &[&a, &b, &c, &d]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  // Progress which will move past the initial state timeout.
  workflow.process_log(TestLog::new("foo").with_now(datetime!(2023-01-01 00:00:02 UTC)));
  assert_active_runs!(workflow; "B");

  // This log does not match. It will create an initial state run, however we do not expect this
  // run to have a timeout as there is an active run already.
  workflow
    .process_log(TestLog::new("something else").with_now(datetime!(2023-01-01 00:00:02.1 UTC)));
  assert_active_runs!(workflow; "A", "B");
  assert!(workflow.runs()[0].traversals()[0].timeout_unix_ms.is_none());

  // This log will complete the active run. At this point we should initialize the timeout on
  // the initial state run.
  workflow.process_log(TestLog::new("bar").with_now(datetime!(2023-01-01 00:00:02.2 UTC)));
  assert_active_runs!(workflow; "A");
  assert!(workflow.runs()[0].traversals()[0].timeout_unix_ms.is_some());
}

#[test]
fn timeout_from_start() {
  let mut a = state("A");
  let b = state("B");
  let c = state("C");

  a = a
    .declare_transition_with_actions(
      &b,
      rule!(message_equals("foo")),
      &[make_flush_buffers_action(&["foo_buffer_id"], None, "foo")],
    )
    .with_timeout(
      &c,
      1.seconds(),
      &[make_emit_counter_action(
        "foo_metric",
        metric_value(1),
        vec![],
      )],
    );

  let config = WorkflowBuilder::new("1", &[&a, &b, &c]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  // The first log will create the run and set the timeout.
  workflow.process_log(TestLog::new("something else").with_now(datetime!(2023-01-01 00:00 UTC)));
  assert_active_runs!(workflow; "A");

  // Some other log will not match, but not be long enough in the future to trigger the timeout.
  // This will make another initial state run without a timeout.
  workflow.process_log(TestLog::new("blah").with_now(datetime!(2023-01-01 00:00:00.5 UTC)));
  assert_active_runs!(workflow; "A", "A");
  assert!(workflow.runs()[0].traversals()[0].timeout_unix_ms.is_none());
  assert!(workflow.runs()[1].traversals()[0].timeout_unix_ms.is_some());

  // This will not match but will be far enough in the future to trigger the timeout. This will
  // complete the workflow.
  let result =
    workflow.process_log(TestLog::new("blah2").with_now(datetime!(2023-01-01 00:00:01.5 UTC)));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::EmitMetric(&ActionEmitMetric {
        id: "foo_metric".to_string(),
        tags: BTreeMap::new(),
        multi_tag: None,
        increment: ValueIncrement::Fixed(1),
        metric_type: MetricType::Counter,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 0,
        processed_timeout: true,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "A".to_string(),
        WorkflowDebugTransitionType::Timeout
      )],
    }
  );
  assert_active_runs!(workflow; "A");
  assert!(workflow.runs()[0].traversals()[0].timeout_unix_ms.is_some());
}

#[test]
#[allow(clippy::many_single_char_names)]
fn multiple_start_nodes_initial_fork() {
  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let d = state("D");
  let e = state("E");

  a = a.declare_transition(&b, rule!(message_equals("foo")));

  b = b.declare_transition(&d, rule!(message_equals("D")));

  a = a.declare_transition(&c, rule!(message_equals("foo")));

  c = c.declare_transition_with_actions(
    &e,
    rule!(message_equals("E")),
    &[make_flush_buffers_action(&["foo_buffer_id"], None, "foo")],
  );

  let config = WorkflowBuilder::new("1", &[&a, &b, &c, &d, &e]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);
  assert_eq!(workflow.runs(), []);

  // The first log causes a fork since it matches the first two transitions.
  let result = workflow.process_log(TestLog::new("foo"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 2,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(0)
        ),
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(1)
        ),
        WorkflowDebugStateKey::StartOrReset
      ],
    }
  );

  // Seeing the entry condition again resets all the traversals.
  let result = workflow.process_log(TestLog::new("foo"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 2,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(0)
        ),
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(1)
        )
      ],
    }
  );

  // Finalize one of the forks. Only one of the traversals/forks is completed.
  let result = workflow.process_log(TestLog::new("E"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::FlushBuffers(&ActionFlushBuffers {
        id: FlushBufferId::WorkflowActionId("foo".to_string()),
        buffer_ids: BTreeSet::from(["foo_buffer_id".to_string()]),
        streaming: None,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "C".to_string(),
        WorkflowDebugTransitionType::Normal(0)
      )],
    }
  );
}

#[test]
#[allow(clippy::many_single_char_names)]
fn multiple_start_nodes_initial_branching() {
  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let d = state("D");
  let e = state("E");

  a = a.declare_transition(&b, rule!(message_equals("foo")));

  b = b.declare_transition(&d, rule!(message_equals("D")));

  a = a.declare_transition(&c, rule!(message_equals("bar")));

  c = c.declare_transition_with_actions(
    &e,
    rule!(message_equals("E")),
    &[make_flush_buffers_action(&["foo_buffer_id"], None, "foo")],
  );

  let config = WorkflowBuilder::new("1", &[&a, &b, &c, &d, &e]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);
  assert_eq!(workflow.runs(), []);

  // The first log progresses the workflow towards the "B" state.
  let result = workflow.process_log(TestLog::new("foo"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(0)
        ),
        WorkflowDebugStateKey::StartOrReset
      ],
    }
  );

  // Seeing the initial log resets the workflow, even if the initial condition is not the same as
  // the one that initiated the workflow run.
  let result = workflow.process_log(TestLog::new("bar"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "A".to_string(),
        WorkflowDebugTransitionType::Normal(1)
      )],
    }
  );

  // Finalize the workflow.
  let result = workflow.process_log(TestLog::new("E"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::FlushBuffers(&ActionFlushBuffers {
        id: FlushBufferId::WorkflowActionId("foo".to_string()),
        buffer_ids: BTreeSet::from(["foo_buffer_id".to_string()]),
        streaming: None,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "C".to_string(),
        WorkflowDebugTransitionType::Normal(0)
      )],
    }
  );
}

#[test]
#[allow(clippy::cognitive_complexity)]
fn basic_exclusive_workflow() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition_with_actions(
    &b,
    rule!(bd_log_matcher::builder::and(vec![
      message_equals("foo"),
      field_equals("key", "value"),
    ])),
    &[
      make_flush_buffers_action(&["foo_buffer_id"], None, "foo"),
      make_emit_counter_action("foo_metric", metric_value(123), vec![]),
    ],
  );
  b = b.declare_transition_with_actions(
    &c,
    rule!(message_equals("bar")),
    &[make_flush_buffers_action(&["bar_buffer_id"], None, "bar")],
  );

  let config = WorkflowBuilder::new("1", &[&a, &b, &c]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);
  assert_eq!(workflow.runs(), []);

  // * A new run is created to ensure that workflow has a run in initial state.
  // * The first run moves from "A" to non-final "B" state.
  let result = workflow.process_log(TestLog::new("foo").with_tags(labels! { "key" => "value" }));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![
        TriggeredAction::FlushBuffers(&ActionFlushBuffers {
          id: FlushBufferId::WorkflowActionId("foo".to_string()),
          buffer_ids: BTreeSet::from(["foo_buffer_id".to_string()]),
          streaming: None,
        }),
        TriggeredAction::EmitMetric(&ActionEmitMetric {
          id: "foo_metric".to_string(),
          tags: BTreeMap::new(),
          multi_tag: None,
          increment: ValueIncrement::Fixed(123),
          metric_type: MetricType::Counter,
        })
      ],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(0)
        ),
        WorkflowDebugStateKey::StartOrReset
      ],
    }
  );
  assert_active_runs!(workflow; "B");
  assert!(!workflow.is_in_initial_state());

  // * The first run moves from "B" to final "C" state.
  // * The first run completes.
  let result = workflow.process_log(TestLog::new("bar"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::FlushBuffers(&ActionFlushBuffers {
        id: FlushBufferId::WorkflowActionId("bar".to_string()),
        buffer_ids: BTreeSet::from(["bar_buffer_id".to_string()]),
        streaming: None,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "B".to_string(),
        WorkflowDebugTransitionType::Normal(0)
      )],
    }
  );
  assert_active_runs!(workflow; "A");
  assert!(workflow.is_in_initial_state());

  // A new run is created to ensure that a workflow has a run in an initial state.
  let result = workflow.process_log(TestLog::new("not matching"));
  assert_eq!(result, WorkflowResult::default());

  assert_active_runs!(workflow; "A");
  assert!(workflow.is_in_initial_state());
}

#[test]
fn on_new_session_transition_advances_workflow() {
  let c = state("C");
  let b = state("B").declare_transition(&c, rule!(message_equals("later")));
  let a = state("A").declare_transition_with_actions(
    &b,
    make_on_new_session_rule(),
    &[make_emit_counter_action(
      "session_start_metric",
      metric_value(1),
      vec![],
    )],
  );

  let config = WorkflowBuilder::new("1", &[&a, &b, &c]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  let result = workflow.process_session_start(
    TestLog::new("session-start").with_occurred_at(datetime!(2023-01-01 00:00:00 UTC)),
  );

  assert_eq!(
    result.triggered_actions,
    vec![TriggeredAction::EmitMetric(&ActionEmitMetric {
      id: "session_start_metric".to_string(),
      tags: BTreeMap::new(),
      multi_tag: None,
      increment: ValueIncrement::Fixed(1),
      metric_type: MetricType::Counter,
    })]
  );
  assert_active_runs!(workflow; "B");
}

#[test]
fn on_new_session_extractions_use_triggering_log_payload() {
  let c = state("C");
  let b = state("B").declare_transition(&c, rule!(message_equals("later")));
  let a = state("A").declare_transition_with_extractions(
    &b,
    make_on_new_session_rule(),
    &[
      make_save_timestamp_extraction("session_start_time"),
      make_save_message_extraction("saved_message"),
      make_save_field_extraction("saved_field", "device_id"),
    ],
  );

  let config = WorkflowBuilder::new("1", &[&a, &b, &c]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  let occurred_at = datetime!(2023-01-01 00:00:00 UTC);
  workflow.process_session_start(
    TestLog::new("session-start-body")
      .with_occurred_at(occurred_at)
      .with_tags(labels! { "device_id" => "ios" }),
  );

  let extractions = &workflow.workflow.runs()[0].traversals[0].extractions;
  assert_eq!(
    extractions
      .timestamps
      .get("session_start_time")
      .map(|timestamp| timestamp.0),
    Some(occurred_at),
  );
  assert_eq!(
    extractions.fields.get("saved_message").map(String::as_str),
    Some("session-start-body"),
  );
  assert_eq!(
    extractions.fields.get("saved_field").map(String::as_str),
    Some("ios"),
  );
}

#[test]
#[allow(clippy::cognitive_complexity)]
#[allow(clippy::many_single_char_names)]
fn exclusive_workflow_matched_logs_count_limit() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");
  let mut d = state("D");
  let e = state("E");

  a = a.declare_transition(&b, rule!(message_equals("foo")));
  b = b.declare_transition(&c, rule!(message_equals("bar"); times 3));
  a = a.declare_transition(&d, rule!(message_equals("foo")));
  d = d.declare_transition(&e, rule!(message_equals("zar")));

  let config: Config = WorkflowBuilder::new("1", &[&a, &b, &c, &d, &e])
    .with_log_limit(3)
    .with_duration_limit(10.seconds())
    .make_config();
  let mut workflow = AnnotatedWorkflow::new(config);
  assert_eq!(workflow.runs(), []);

  // * The first run is created.
  // * The first run transitions from state "A" into states "B" and "D" as two of its outgoing
  //   transitions are matched.
  // * The first run has 2 traversals.
  let result = workflow.process_log(TestLog::new("foo"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 2,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(0)
        ),
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(1)
        ),
        WorkflowDebugStateKey::StartOrReset
      ],
    }
  );
  assert_active_run_traversals!(workflow; 0; "B", "D");
  assert!(!workflow.is_in_initial_state());

  // * A new run is created and added to the beginning of runs list so that the workflow has a run
  //   in an initial state.
  // * The first traversal of the first run matches but doesn't advance.
  // * The second traversal of the first run does not match.
  let result = workflow.process_log(TestLog::new("bar"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![],
    }
  );
  assert_active_run_traversals!(workflow; 0; "A");
  assert_active_run_traversals!(workflow; 1; "B", "D");
  assert!(!workflow.is_in_initial_state());

  // * The first traversal of the second run matches.
  // * The match causes the run to exceed the limit of allowed matches.
  // * The second run is removed.
  let result = workflow.process_log(TestLog::new("bar"));
  assert_eq!(result.triggered_actions, [] as [TriggeredAction<'_>; 0]);
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: true,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![],
    }
  );
  assert_active_runs!(workflow; "A");
  assert!(workflow.is_in_initial_state());
}

#[test]
#[allow(clippy::cognitive_complexity)]
fn exclusive_workflow_log_rule_count() {
  let mut a = state("A");
  let mut b = state("B");
  let c = state("C");

  a = a.declare_transition_with_actions(
    &b,
    rule!(message_equals("foo"); times 2),
    &[make_flush_buffers_action(&["foo_buffer_id"], None, "foo")],
  );
  b = b.declare_transition_with_actions(
    &c,
    rule!(message_equals("bar")),
    &[make_flush_buffers_action(&["bar_buffer_id"], None, "bar")],
  );

  let config = WorkflowBuilder::new("1", &[&a, &b, &c]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);
  assert_eq!(workflow.runs(), []);

  // * The first run is created.
  // * The first run does not advance.
  // * Log is matched but no run or traversal advances as the log matching rule has `count` set to
  //   2.
  let result = workflow.process_log(TestLog::new("foo"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::StartOrReset],
    }
  );
  assert_active_runs!(workflow; "A");
  assert!(!workflow.is_in_initial_state());

  // A new run in an initial state is created.
  // The first run moves from "A" to "B" state.
  let result = workflow.process_log(TestLog::new("foo"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::FlushBuffers(&ActionFlushBuffers {
        id: FlushBufferId::WorkflowActionId("foo".to_string()),
        buffer_ids: BTreeSet::from(["foo_buffer_id".to_string()]),
        streaming: None,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "A".to_string(),
        WorkflowDebugTransitionType::Normal(0)
      )],
    }
  );
  assert_active_runs!(workflow; "A", "B");
  assert!(!workflow.is_in_initial_state());

  // None of the runs advance as they do not match the log.
  let result = workflow.process_log(TestLog::new("not matching"));
  assert_eq!(result.triggered_actions, [] as [TriggeredAction<'_>; 0]);
  assert_eq!(WorkflowResultStats::default(), result.stats);
  assert_active_runs!(workflow; "A", "B");

  // * The run that was created as first moves from "B" to "C" state.
  // * The run that was created as first completes.
  let result = workflow.process_log(TestLog::new("bar"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::FlushBuffers(&ActionFlushBuffers {
        id: FlushBufferId::WorkflowActionId("bar".to_string()),
        buffer_ids: BTreeSet::from(["bar_buffer_id".to_string()]),
        streaming: None,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "B".to_string(),
        WorkflowDebugTransitionType::Normal(0)
      )],
    }
  );
  assert_active_runs!(workflow; "A");
  assert!(workflow.is_in_initial_state());
}

#[test]
fn debug_with_fork() {
  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let d = state("D");

  a = a
    .declare_transition(&b, rule!(message_equals("foo")))
    .declare_transition(&c, rule!(message_equals("foo")));
  let cloned_b = b.clone();
  b = b.declare_transition_with_actions(
    &cloned_b,
    rule!(message_equals("bar")),
    &[make_emit_counter_action(
      "bar_metric",
      metric_value(1),
      vec![],
    )],
  );
  c = c.declare_transition_with_actions(
    &d,
    rule!(message_equals("baz")),
    &[make_emit_counter_action(
      "baz_metric",
      metric_value(1),
      vec![],
    )],
  );

  let config = WorkflowBuilder::new("1", &[&a, &b, &c, &d]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);
  assert_eq!(workflow.runs(), []);

  let result = workflow.process_log(TestLog::new("foo"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 2,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(0)
        ),
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(1)
        ),
        WorkflowDebugStateKey::StartOrReset
      ],
    }
  );
  assert_active_run_traversals!(workflow; 0; "B", "C");
  assert!(!workflow.is_in_initial_state());

  let result = workflow.process_log(TestLog::new("bar"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::EmitMetric(&ActionEmitMetric {
        id: "bar_metric".to_string(),
        tags: BTreeMap::new(),
        multi_tag: None,
        increment: ValueIncrement::Fixed(1),
        metric_type: MetricType::Counter,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "B".to_string(),
        WorkflowDebugTransitionType::Normal(0)
      ),],
    }
  );
  assert_active_run_traversals!(workflow; 1; "B", "C");
  assert!(!workflow.is_in_initial_state());

  let result = workflow.process_log(TestLog::new("baz"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::EmitMetric(&ActionEmitMetric {
        id: "baz_metric".to_string(),
        tags: BTreeMap::new(),
        multi_tag: None,
        increment: ValueIncrement::Fixed(1),
        metric_type: MetricType::Counter,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "C".to_string(),
        WorkflowDebugTransitionType::Normal(0)
      ),],
    }
  );
  assert_active_run_traversals!(workflow; 1; "B");
  assert!(!workflow.is_in_initial_state());

  let result = workflow.process_log(TestLog::new("bar"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::EmitMetric(&ActionEmitMetric {
        id: "bar_metric".to_string(),
        tags: BTreeMap::new(),
        multi_tag: None,
        increment: ValueIncrement::Fixed(1),
        metric_type: MetricType::Counter,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "B".to_string(),
        WorkflowDebugTransitionType::Normal(0)
      ),],
    }
  );
  assert_active_run_traversals!(workflow; 1; "B");
  assert!(!workflow.is_in_initial_state());
}

#[test]
#[allow(clippy::cognitive_complexity)]
#[allow(clippy::many_single_char_names)]
fn branching_exclusive_workflow() {
  let mut a = state("A");
  let mut b = state("B");
  let mut c = state("C");
  let d = state("D");
  let e = state("E");

  a = a.declare_transition_with_actions(
    &b,
    rule!(bd_log_matcher::builder::or(vec![
      message_equals("foo"),
      field_equals("key", "value"),
    ])),
    &[make_flush_buffers_action(&["foo_buffer_id"], None, "foo")],
  );
  b = b.declare_transition_with_actions(
    &d,
    rule!(message_equals("zoo")),
    &[make_flush_buffers_action(&["zoo_buffer_id"], None, "zoo")],
  );
  a = a.declare_transition_with_actions(
    &c,
    rule!(message_equals("bar")),
    &[make_flush_buffers_action(&["bar_buffer_id"], None, "bar")],
  );
  c = c.declare_transition_with_actions(
    &e,
    rule!(message_equals("barbar")),
    &[make_flush_buffers_action(
      &["bar_buffer_id"],
      None,
      "barbar",
    )],
  );

  let config = WorkflowBuilder::new("1", &[&a, &b, &c, &d, &e]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);
  assert_eq!(workflow.runs(), []);

  // The first and only run is moved from "A" to non-final "B" state.
  let result = workflow.process_log(TestLog::new("foo"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::FlushBuffers(&ActionFlushBuffers {
        id: FlushBufferId::WorkflowActionId("foo".to_string()),
        buffer_ids: BTreeSet::from(["foo_buffer_id".to_string()]),
        streaming: None,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(0)
        ),
        WorkflowDebugStateKey::StartOrReset
      ],
    }
  );
  assert_active_runs!(workflow; "B");
  assert!(!workflow.is_in_initial_state());

  // 1. A new run is created and added to the beginning of runs list so that the workflow has a run
  //    in an
  // initial state.
  // 2. None of the run match the log.
  let result = workflow.process_log(TestLog::new("fooo"));
  assert_eq!(result.triggered_actions, [] as [TriggeredAction<'_>; 0]);
  assert_eq!(
    WorkflowResultStats {
      matched_logs_count: 0,
      processed_timeout: false,
      run_stopped: false,
      tracing_starts: 0,
      tracing_ends: 0,
    },
    result.stats
  );
  assert_active_runs!(workflow; "A", "B");

  // * The second run is moved from "B" to final "D" state.
  // * The second run completes.
  let result = workflow.process_log(TestLog::new("zoo"));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![TriggeredAction::FlushBuffers(&ActionFlushBuffers {
        id: FlushBufferId::WorkflowActionId("zoo".to_string()),
        buffer_ids: BTreeSet::from(["zoo_buffer_id".to_string()]),
        streaming: None,
      })],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 1,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![WorkflowDebugStateKey::new_state_transition(
        "B".to_string(),
        WorkflowDebugTransitionType::Normal(0)
      )],
    }
  );
  assert_active_runs!(workflow; "A");
  assert!(workflow.is_in_initial_state());

  // * The first and only run ends up with two traversals.
  // * First of the traversals move to state "B", second one to state "C".
  let result = workflow.process_log(TestLog::new("bar").with_tags(labels! { "key" => "value" }));
  assert_eq!(
    result,
    WorkflowResult {
      triggered_actions: vec![
        TriggeredAction::FlushBuffers(&ActionFlushBuffers {
          id: FlushBufferId::WorkflowActionId("foo".to_string()),
          buffer_ids: BTreeSet::from(["foo_buffer_id".to_string()]),
          streaming: None,
        }),
        TriggeredAction::FlushBuffers(&ActionFlushBuffers {
          id: FlushBufferId::WorkflowActionId("bar".to_string()),
          buffer_ids: BTreeSet::from(["bar_buffer_id".to_string()]),
          streaming: None,
        }),
      ],
      logs_to_inject: TinyMap::default(),
      stats: WorkflowResultStats {
        matched_logs_count: 2,
        processed_timeout: false,
        run_stopped: false,
        tracing_starts: 0,
        tracing_ends: 0,
      },
      cumulative_workflow_debug_state: None,
      tracing_carryover_flush_action_ids: TinySet::default(),
      incremental_workflow_debug_state: vec![
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(0)
        ),
        WorkflowDebugStateKey::new_state_transition(
          "A".to_string(),
          WorkflowDebugTransitionType::Normal(1)
        )
      ],
    }
  );
  assert_eq!(2, workflow.runs()[0].traversals.len());
  assert_active_run_traversals!(workflow; 0; "B", "C");
  assert!(!workflow.is_in_initial_state());
}

#[test]
fn tracing_starts_once_per_run_and_ends_on_completion() {
  let mut start = state("start");
  let mut mid = state("mid");
  let done = state("done");

  start = start.declare_transition_with_actions(
    &mid,
    rule!(message_equals("start")),
    &[make_start_tracing_action()],
  );
  let mid_loop_target = mid.clone();
  mid = mid.declare_transition_with_actions(
    &mid_loop_target,
    rule!(message_equals("tick")),
    &[make_start_tracing_action()],
  );
  mid = mid.declare_transition_with_actions(&done, rule!(message_equals("stop")), &[]);

  let proto = WorkflowBuilder::new("tracing-lifecycle", &[&start, &mid, &done]).build();
  let steps = run_case(
    proto,
    [
      log("start", 0).expect(&["startTracing"]),
      // The rule fires again, but the run is already tracing.
      log("tick", 100).expect(&["startTracing"]),
      log("stop", 200),
    ],
  );
  for (step, (starts, ends, active)) in
    steps
      .iter()
      .zip([(1, 0, true), (0, 0, true), (0, 1, false)])
  {
    assert_eq!(step.stats.tracing_starts, starts);
    assert_eq!(step.stats.tracing_ends, ends);
    assert_eq!(step.tracing_active, active);
  }
}

#[test]
fn tracing_run_end_with_streaming_flush_produces_carryover_id() {
  let mut start = state("start");
  let done = state("done");

  start = start.declare_transition_with_actions(
    &done,
    rule!(message_equals("finish")),
    &[
      make_start_tracing_action(),
      make_flush_buffers_action(&["trigger"], Some((vec!["continuous"], 2)), "streaming-id"),
    ],
  );

  let config = WorkflowBuilder::new("tracing-carryover", &[&start, &done]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  let result = workflow.process_log(TestLog::new("finish"));
  assert_eq!(1, result.stats.tracing_starts);
  assert_eq!(1, result.stats.tracing_ends);
  assert!(
    result
      .tracing_carryover_flush_action_ids
      .contains(&FlushBufferId::WorkflowActionId("streaming-id".to_string()))
  );
}

#[test]
fn tracing_run_end_with_non_streaming_flush_has_no_carryover_id() {
  let mut start = state("start");
  let done = state("done");

  start = start.declare_transition_with_actions(
    &done,
    rule!(message_equals("finish")),
    &[
      make_start_tracing_action(),
      make_flush_buffers_action(&["trigger"], None, "non-streaming-id"),
    ],
  );

  let config = WorkflowBuilder::new("tracing-no-carryover", &[&start, &done]).make_config();
  let mut workflow = AnnotatedWorkflow::new(config);

  let result = workflow.process_log(TestLog::new("finish"));
  assert_eq!(1, result.stats.tracing_starts);
  assert_eq!(1, result.stats.tracing_ends);
  assert!(result.tracing_carryover_flush_action_ids.is_empty());
}
