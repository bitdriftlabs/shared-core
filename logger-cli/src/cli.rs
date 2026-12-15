// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use clap::{ArgAction, Args, Parser, Subcommand};
use logger_cli::issue_report::IssueKind;
use logger_cli::logger::{InitialLabels, LoggerArgs, MuxTransport, SessionStrategyConfig};
use logger_cli::synthetic_artifact::SourceKind;
use logger_cli::synthetic_fixture::{FixtureKind, Pattern};
use logger_cli::types::{LogLevel, LogType, Platform, RuntimeValueType};
use std::collections::{BTreeMap, HashMap};
use std::hash::BuildHasher;
use std::path::PathBuf;
use std::str::FromStr;

#[cfg(test)]
#[path = "./cli_test.rs"]
mod tests;

#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColorMode {
  Auto,
  Always,
  Never,
}

#[derive(Debug, Parser)]
#[command(version, about, long_about = None)]
pub struct Options {
  /// Server connection host
  #[clap(
    env = "LOGGER_HOST",
    long,
    required = false,
    default_value = "localhost"
  )]
  pub host: String,

  /// Server connection port
  #[clap(env = "LOGGER_PORT", long, required = false, default_value = "5501")]
  pub port: u16,

  /// Override the SDK data directory used for local state.
  #[clap(env = "LOGGER_SDK_DIRECTORY", long, global = true)]
  pub sdk_directory: Option<PathBuf>,

  /// Control ANSI color in logger-cli output.
  #[clap(
    env = "LOGGER_LOG_COLOR",
    long,
    global = true,
    value_enum,
    default_value = "auto"
  )]
  pub log_color: ColorMode,

  /// Observe stats uploads for a single action ID and write matching events as JSONL.
  #[clap(env = "LOGGER_OBSERVE_STATS_ACTION_ID", long, global = true)]
  pub observe_stats_action_id: Option<String>,

  /// Override the JSONL output path for observed stats events.
  #[clap(env = "LOGGER_OBSERVE_STATS_OUTPUT", long, global = true)]
  pub observe_stats_output: Option<PathBuf>,

  /// Command to run
  #[command(subcommand)]
  pub command: Command,
}

#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionStrategy {
  Fixed,
  ActivityBased,
}

#[derive(Subcommand, Debug)]
pub enum Command {
  /// Emit a log
  Log(LogCommand),

  /// Flush buffered SDK state without emitting another log.
  Flush {
    /// Submit the flush without waiting for the SDK flush barrier.
    #[clap(long)]
    non_blocking: bool,
  },

  /// Copy a file to the artifact upload directory
  EnqueueArtifacts(EnqueueCommand),

  /// Send any pending artifacts to the server
  UploadArtifacts,

  /// Generate a fake crash report and enqueue it for upload
  EnqueueFakeCrash(FakeCrashCommand),

  /// Generate an immutable, deterministic synthetic attachment fixture.
  GenerateAttachment(GenerateAttachmentCommand),

  /// List canonical parent report IDs observed by the SDK.
  SyntheticReports,

  /// Submit a fixture through the real post-attribution crash-profile uploader.
  EnqueueSyntheticProfile(SyntheticProfileCommand),

  /// Generate a new session
  NewSession,

  /// Open the timeline for the current session in the default browser
  Timeline,

  /// Start server
  Start(StartCommand),

  /// Stop running server
  Stop,

  /// Break execution
  Trap,

  /// Log a runtime config value
  PrintRuntimeValue(RuntimeValueCommand),

  /// Toggle sleep mode
  SetSleepMode(SleepModeCommand),

  /// Set a feature flag exposure
  SetFeatureFlag(SetFeatureFlagCommand),

  /// Set the current entity ID
  SetEntityId(SetEntityIdCommand),

  /// Replace the running SDK's application labels.
  SetLabels(SetLabelsCommand),

  /// Set a persistent field included with every subsequent log
  AddField(AddFieldCommand),

  /// Remove a persistent field
  RemoveField(RemoveFieldCommand),
}

#[derive(Args, Debug, Clone)]
pub struct StartCommand {
  /// API key to use with emitted logs
  #[clap(env, long)]
  pub api_key: String,

  /// Entity ID to set before the logger startup flow begins
  #[clap(long)]
  pub entity_id: Option<String>,

  /// Set the initial application label map. Repeat for multiple labels.
  #[clap(
    long = "label",
    value_name = "KEY=VALUE",
    conflicts_with = "clear_labels"
  )]
  labels: Vec<String>,

  /// Start with no application labels instead of restoring saved labels.
  #[clap(long)]
  clear_labels: bool,

  /// Remove the existing logger data directory before starting
  #[clap(long)]
  pub clean_data_dir: bool,

  /// Session strategy used for logger sessions
  #[clap(long, required = false, value_enum, default_value = "fixed")]
  pub session_strategy: SessionStrategy,

  /// Minutes of inactivity before rotating an activity-based session
  #[clap(long, required = false, default_value_t = 30)]
  pub inactivity_threshold_mins: i64,

  /// Bitdrift URL to connect
  #[clap(env, long, required = false, default_value = "https://api.bitdrift.io")]
  pub api_url: String,

  /// Transport to use for the mux connection.
  #[clap(long, value_enum, default_value = "grpc")]
  pub transport: MuxTransport,

  /// Uniquely identify the app
  #[clap(env, long, required = false, default_value = "io.bitdrift.cli")]
  pub app_id: String,

  /// App version
  #[clap(long, required = false, default_value = "1.0.0")]
  pub app_version: String,

  /// App version code (build number)
  #[clap(long, required = false, default_value = "10")]
  pub app_version_code: String,

  /// Device platform
  #[clap(long, required = false, default_value = "apple")]
  pub platform: Platform,

  /// Device model
  #[clap(long, required = false, default_value = "iPhone12,1")]
  pub model: String,

  /// Operating system version reported to the server, which some commands require
  #[clap(long)]
  pub os_version: Option<String>,

  /// Enable synthetic attachment commands for files in this directory.
  #[clap(long)]
  pub attachment_fixture_directory: Option<PathBuf>,
}

impl TryFrom<StartCommand> for LoggerArgs {
  type Error = anyhow::Error;

  fn try_from(cmd: StartCommand) -> anyhow::Result<Self> {
    let session_strategy = match cmd.session_strategy {
      SessionStrategy::Fixed => SessionStrategyConfig::Fixed,
      SessionStrategy::ActivityBased => SessionStrategyConfig::ActivityBased {
        inactivity_threshold_mins: cmd.inactivity_threshold_mins,
      },
    };

    let initial_labels = if cmd.clear_labels {
      InitialLabels::None
    } else if cmd.labels.is_empty() {
      InitialLabels::UseExisting
    } else {
      InitialLabels::Set(parse_labels(&cmd.labels)?)
    };

    Ok(Self {
      api_url: if cmd.api_url.contains("://") {
        cmd.api_url
      } else {
        format!("https://{}", cmd.api_url)
      },
      api_key: cmd.api_key,
      transport: cmd.transport,
      app_id: cmd.app_id,
      platform: cmd.platform,
      app_version: cmd.app_version,
      app_version_code: cmd.app_version_code,
      model: cmd.model,
      os_version: cmd.os_version,
      entity_id: cmd.entity_id,
      initial_labels,
      session_strategy,
      attachment_fixture_directory: cmd.attachment_fixture_directory,
    })
  }
}

#[derive(Args, Debug)]
pub struct GenerateAttachmentCommand {
  #[clap(long)]
  pub output: PathBuf,
  #[clap(long)]
  pub size_bytes: u64,
  #[clap(long, value_enum, default_value = "perfetto")]
  pub kind: FixtureKind,
  #[clap(long, value_enum, default_value = "zeros")]
  pub pattern: Pattern,
  #[clap(long, default_value_t = 1)]
  pub seed: u64,
}

#[derive(Args, Debug)]
pub struct SyntheticProfileCommand {
  #[clap(long)]
  pub file: String,
  #[clap(long, value_enum, default_value = "path")]
  pub source: SourceKind,
  #[clap(long, default_value_t = 0)]
  pub offset_bytes: u64,
  #[clap(long, required = true)]
  pub parent: Vec<String>,
  #[clap(long, default_value = "application/vnd.bitdrift.perfetto-trace")]
  pub content_type: String,
}

#[derive(clap::ValueEnum, PartialEq, Eq, Debug, Clone)]
pub enum EnableFlag {
  On,
  Off,
}

#[derive(Args, Debug)]
pub struct SleepModeCommand {
  /// Toggle state
  pub enabled: EnableFlag,
}

#[derive(Args, Debug)]
pub struct LogCommand {
  /// Type of the log
  #[clap(long, required = false, value_enum, default_value = "normal")]
  pub log_type: LogType,

  /// Severity level of the log
  #[clap(long, required = false, value_enum, default_value = "info")]
  pub log_level: LogLevel,

  /// Additional field(s) to send with the log
  #[clap(long, num_args=2, value_names=["key", "value"], action=ArgAction::Append)]
  pub field: Vec<String>,

  /// Capture a session for this log.
  #[clap(long, action = ArgAction::SetTrue)]
  pub capture_session: bool,

  /// Flush logger state after enqueueing the log, blocking until completion or timeout.
  #[clap(long, action = ArgAction::SetTrue)]
  pub block: bool,

  /// Log message
  pub message: String,
}

#[derive(Args, Debug)]
pub struct EnqueueCommand {
  /// Path(s) to the file(s) to upload
  #[clap(action=ArgAction::Append)]
  pub path: Vec<String>,
}

#[derive(Args, Debug, Clone)]
pub struct FakeCrashCommand {
  /// Report kind; Android ANR and JVM `OutOfMemoryError` reports expose crash-profile links.
  #[clap(long, value_enum, default_value = "native-crash")]
  pub kind: IssueKind,
  /// Crash reason reported in the generated client report
  #[clap(long, default_value = "FakeCrash")]
  pub reason: String,

  /// Crash detail reported in the generated client report
  #[clap(long, default_value = "Generated by logger-cli")]
  pub detail: String,

  /// Platform encoded into the generated client report
  #[clap(long, required = false, default_value = "apple")]
  pub platform: Platform,

  /// App ID encoded into the generated client report
  #[clap(long, required = false, default_value = "io.bitdrift.cli")]
  pub app_id: String,

  /// App version encoded into the generated client report
  #[clap(long, required = false, default_value = "1.0.0")]
  pub app_version: String,

  /// App build ID encoded into the generated client report
  #[clap(long, required = false, default_value = "10")]
  pub app_build_id: String,

  /// Fake feature flag exposure encoded into the generated client report.
  #[clap(long = "feature-flag", action = ArgAction::Append, value_name = "name[=value]")]
  pub feature_flags: Vec<FakeFeatureFlag>,

  /// Optional output file name inside reports/new
  #[clap(long)]
  pub file_name: Option<String>,

  /// Immediately trigger upload of pending crash reports after writing the file
  #[clap(long, action = ArgAction::SetTrue)]
  pub upload: bool,

  /// Attribute an immediately uploaded synthetic report to the running session.
  #[clap(long, requires = "upload")]
  pub current_session: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FakeFeatureFlag {
  pub name: String,
  pub value: Option<String>,
}

impl FromStr for FakeFeatureFlag {
  type Err = String;

  fn from_str(value: &str) -> Result<Self, Self::Err> {
    let (name, flag_value) = match value.split_once('=') {
      Some((name, flag_value)) => (name, (!flag_value.is_empty()).then_some(flag_value)),
      None => (value, None),
    };

    if name.is_empty() {
      return Err("feature flag name cannot be empty".to_string());
    }

    Ok(Self {
      name: name.to_string(),
      value: flag_value.map(std::string::ToString::to_string),
    })
  }
}

#[derive(Args, Debug)]
pub struct RuntimeValueCommand {
  /// Expected value type
  #[clap(long, required = false, value_enum, default_value = "bool")]
  pub type_: RuntimeValueType,

  pub name: String,
}

#[derive(Args, Debug)]
pub struct SetFeatureFlagCommand {
  /// Name of the feature flag
  pub name: String,

  /// Optional variant value for the feature flag
  #[clap(long)]
  pub variant: Option<String>,
}

#[derive(Args, Debug)]
pub struct AddFieldCommand {
  /// Field key
  pub key: String,

  /// Field value
  pub value: String,
}

#[derive(Args, Debug)]
pub struct RemoveFieldCommand {
  /// Field key
  pub key: String,
}

#[derive(Args, Debug)]
pub struct SetEntityIdCommand {
  /// Entity ID to associate with subsequent logs
  pub entity_id: String,
}

#[derive(Args, Debug)]
pub struct SetLabelsCommand {
  /// Labels to send as a complete replacement map. Repeat for multiple labels.
  #[clap(
    long = "label",
    value_name = "KEY=VALUE",
    conflicts_with = "clear",
    required_unless_present = "clear"
  )]
  labels: Vec<String>,

  /// Clear all application labels.
  #[clap(long)]
  clear: bool,
}

impl SetLabelsCommand {
  pub fn label_map(&self) -> anyhow::Result<BTreeMap<String, String>> {
    if self.clear {
      return Ok(BTreeMap::new());
    }
    parse_labels(&self.labels)
  }
}

// Keep syntax errors value-free: labels are connection metadata, not redacted log fields.
fn parse_labels(pairs: &[String]) -> anyhow::Result<BTreeMap<String, String>> {
  let mut labels = BTreeMap::new();
  for pair in pairs {
    let (key, value) = pair
      .split_once('=')
      .filter(|(key, _)| !key.is_empty())
      .ok_or_else(|| anyhow::anyhow!("expected --label KEY=VALUE with a nonempty key"))?;
    anyhow::ensure!(
      labels.insert(key.to_owned(), value.to_owned()).is_none(),
      "duplicate application label key"
    );
  }
  Ok(labels)
}

pub struct FieldPairs<T>(pub Vec<T>);
impl<S: BuildHasher + Default> From<FieldPairs<String>> for HashMap<String, String, S> {
  fn from(value: FieldPairs<String>) -> Self {
    let (pairs, _) = value.0.as_chunks::<2>();
    pairs
      .iter()
      .map(|[key, value]| (key.clone(), value.clone()))
      .collect()
  }
}
