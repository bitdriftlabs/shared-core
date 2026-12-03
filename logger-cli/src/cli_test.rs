// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::{Command, Options, SessionStrategy};
use crate::cli::FakeFeatureFlag;
use clap::Parser;
use logger_cli::logger::{InitialLabels, LoggerArgs, MuxTransport, SessionStrategyConfig};

#[test]
fn startup_replaces_clears_or_restores_labels() {
  let parse = |flags: &[&str]| {
    let options = Options::parse_from(
      ["logger-cli", "start", "--api-key", "test-key"]
        .into_iter()
        .chain(flags.iter().copied()),
    );
    let Command::Start(command) = options.command else {
      panic!("expected start command");
    };
    LoggerArgs::try_from(command).map(|args| args.initial_labels)
  };
  assert!(matches!(parse(&[]).unwrap(), InitialLabels::UseExisting));
  assert!(matches!(
    parse(&["--clear-labels"]).unwrap(),
    InitialLabels::None
  ));
  let InitialLabels::Set(labels) =
    parse(&["--label", "channel=beta=canary", "--label", "tier="]).unwrap()
  else {
    panic!("expected an explicit label map");
  };
  assert_eq!(labels["channel"], "beta=canary");
  assert_eq!(labels["tier"], "");
  assert!(parse(&["--label", "channel=secret", "--label", "channel=other"]).is_err());
  let error = parse(&["--label", "private-input"]).unwrap_err();
  assert!(!error.to_string().contains("private-input"));
}

#[test]
fn live_labels_require_a_map_or_an_explicit_clear() {
  let parse = |flags: &[&str]| {
    Options::try_parse_from(
      ["logger-cli", "set-labels"]
        .into_iter()
        .chain(flags.iter().copied()),
    )
  };
  assert!(parse(&[]).is_err());
  assert!(parse(&["--label", "channel=beta", "--clear"]).is_err());
  for (flags, expected) in [
    (&["--clear"][..], None),
    (&["--label", "channel=beta"][..], Some("beta")),
  ] {
    let Command::SetLabels(command) = parse(flags).unwrap().command else {
      panic!("expected set-labels");
    };
    let labels = command.label_map().unwrap();
    assert_eq!(labels.get("channel").map(String::as_str), expected);
    assert_eq!(labels.len(), usize::from(expected.is_some()));
  }
}

#[test]
fn mux_websocket_is_explicit_opt_in() {
  for (args, transport) in [
    (&[][..], MuxTransport::Grpc),
    (&["--transport", "websocket"][..], MuxTransport::Websocket),
  ] {
    let options = Options::parse_from(
      ["logger-cli", "start", "--api-key", "test-key"]
        .into_iter()
        .chain(args.iter().copied()),
    );
    assert!(matches!(options.command, Command::Start(cmd) if cmd.transport == transport));
  }
}

#[test]
fn parses_set_entity_id_command() {
  let options = Options::parse_from(["logger-cli", "set-entity-id", "entity-123"]);

  assert!(matches!(
    options.command,
    Command::SetEntityId(cmd) if cmd.entity_id == "entity-123"
  ));
}

#[test]
fn synthetic_controls_preserve_explicit_sizes_sources_and_parents() {
  let options = Options::try_parse_from([
    "logger-cli",
    "generate-attachment",
    "--output",
    "fixture",
    "--size-bytes",
    "268435457",
    "--kind",
    "heap-graph",
  ])
  .unwrap();
  assert!(
    matches!(options.command, Command::GenerateAttachment(cmd) if cmd.size_bytes == 268_435_457)
  );
  let options = Options::try_parse_from([
    "logger-cli",
    "enqueue-synthetic-profile",
    "--file",
    "fixture",
    "--source",
    "file",
    "--offset-bytes",
    "7",
    "--parent",
    "first",
    "--parent",
    "second",
  ])
  .unwrap();
  assert!(
    matches!(options.command, Command::EnqueueSyntheticProfile(cmd)
    if cmd.offset_bytes == 7 && cmd.parent == ["first", "second"])
  );
}

#[test]
fn parses_start_entity_id_flag() {
  let options = Options::parse_from([
    "logger-cli",
    "start",
    "--api-key",
    "test-key",
    "--entity-id",
    "entity-123",
  ]);

  assert!(matches!(
    options.command,
    Command::Start(cmd) if cmd.entity_id.as_deref() == Some("entity-123")
  ));
}

#[test]
fn start_uses_fixed_session_strategy_by_default() {
  let options = Options::parse_from(["logger-cli", "start", "--api-key", "test-key"]);

  assert!(matches!(
    options.command,
    Command::Start(cmd)
      if cmd.session_strategy == SessionStrategy::Fixed && cmd.inactivity_threshold_mins == 30
  ));
}

#[test]
fn parses_activity_based_session_strategy() {
  let options = Options::parse_from([
    "logger-cli",
    "start",
    "--api-key",
    "test-key",
    "--session-strategy",
    "activity-based",
    "--inactivity-threshold-mins",
    "45",
  ]);

  let Command::Start(cmd) = options.command else {
    panic!("expected start command");
  };

  let logger_args: logger_cli::logger::LoggerArgs = cmd.try_into().unwrap();

  assert_eq!(
    SessionStrategyConfig::ActivityBased {
      inactivity_threshold_mins: 45,
    },
    logger_args.session_strategy
  );
}

#[test]
fn parses_enqueue_fake_crash_command() {
  let options = Options::parse_from([
    "logger-cli",
    "enqueue-fake-crash",
    "--reason",
    "SIGABRT",
    "--detail",
    "Generated in test",
    "--platform",
    "android",
    "--app-id",
    "com.example.app",
    "--app-version",
    "2.3.4",
    "--app-build-id",
    "42",
    "--feature-flag",
    "experiment=enabled",
    "--feature-flag",
    "holdback",
    "--file-name",
    "fake-report",
    "--upload",
  ]);

  assert!(matches!(
    options.command,
    Command::EnqueueFakeCrash(cmd)
      if cmd.reason == "SIGABRT"
        && cmd.detail == "Generated in test"
        && cmd.app_id == "com.example.app"
        && cmd.app_version == "2.3.4"
        && cmd.app_build_id == "42"
        && cmd.feature_flags == vec![
          FakeFeatureFlag {
            name: "experiment".to_string(),
            value: Some("enabled".to_string()),
          },
          FakeFeatureFlag {
            name: "holdback".to_string(),
            value: None,
          },
        ]
        && cmd.file_name.as_deref() == Some("fake-report")
        && cmd.upload
  ));
}
