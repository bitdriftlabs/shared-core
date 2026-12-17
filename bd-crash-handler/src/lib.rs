// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#![deny(
  clippy::expect_used,
  clippy::panic,
  clippy::todo,
  clippy::unimplemented,
  clippy::unreachable,
  clippy::unwrap_used
)]

#[cfg(test)]
#[path = "./monitor_test.rs"]
mod tests;

pub mod config_writer;
mod file_watcher;
pub mod global_state;

use bd_artifact_upload::{ReportAttribution, SnappedFeatureFlag, UploadSource};
use bd_client_common::artifact::{CLIENT_REPORT_ARTIFACT_TYPE_ID, MAX_RAW_CLIENT_REPORT_BYTES};
use bd_client_common::debug_check_lifecycle_less_than;
use bd_client_common::file_system::{delete_file_if_exists_async, open_regular_file_async};
use bd_client_common::init_lifecycle::{InitLifecycle, InitLifecycleState};
use bd_client_common::report_layout::{NEW_DIRECTORY, REPORTS_DIRECTORY, WATCHER_DIRECTORY};
use bd_error_reporter::reporter::handle_unexpected;
use bd_log_primitives::{
  AnnotatedLogField,
  AnnotatedLogFields,
  LogFieldKind,
  LogFields,
  LogLevel,
  LogMessageValue,
  log_level,
};
use bd_proto::flatbuffers::report::bitdrift_public::fbs;
use bd_proto::flatbuffers::report::bitdrift_public::fbs::issue_reporting::v_1::{
  Error as ReportError,
  Platform,
  Report,
  ReportType,
};
use bd_state::{MEMORY_PRESSURE_LEVEL_KEY, StateReader};
use bd_time::OffsetDateTimeExt as _;
use bd_versioned_kv::TimestampedValue;
use fbs::issue_reporting::v_1::root_as_report;
use flatbuffers::InvalidFlatbuffer;
use itertools::Itertools as _;
use memmap2::Mmap;
use std::ffi::OsStr;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use time::OffsetDateTime;

#[cfg(test)]
#[ctor::ctor(unsafe)]
fn test_global_init() {
  bd_test_helpers_core::test_global_init();
}

const HOOK_EXCLUDED_FIELDS: &[&str] = &["report_type", "reason", "detail", "session_id"];

pub use config_writer::ConfigWriter;

//
// CrashLog
//

/// A single crash log to be emitted by the crash logger.
pub struct CrashLog {
  pub log_level: LogLevel,
  pub fields: AnnotatedLogFields,
  pub timestamp: OffsetDateTime,
  pub message: LogMessageValue,
}

//
// CrashLogger
//

/// A trait for logging crash reports, allowing the crash handling code to be decoupled from the
/// logging code.
#[cfg_attr(test, mockall::automock)]
pub trait CrashLogger: Send + Sync {
  fn log_crash(&self, report: &[u8]);
}

/// Indicates whether the report is from the previous or current process execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportOrigin {
  Current,
  Previous,
}

//
// CrashReportInfo
//

/// Information about a crash report exposed to the hook before submission.
#[derive(Debug, Clone)]
pub struct CrashReportInfo {
  pub report_type: String,
  pub crash_reason: Option<String>,
  pub crash_details: Option<String>,
  pub session_id: String,
  pub fields: LogFields,
}

//
// CrashReportHook
//

/// A hook invoked synchronously during crash processing before a report is first scheduled for
/// upload.
/// Implementations can inspect the report.
pub trait CrashReportHook: Send + Sync {
  /// Called once per report during crash processing, before the first upload enqueue attempt.
  /// Retries of the same report do not invoke the hook again.
  fn on_crash_report(&self, info: &CrashReportInfo);
}

//
// Monitor
//

/// Scans for pending crash reports on request and optionally watches for reports published during
/// the current run.
///
/// This uses the following directory layout (within the SDK directory):
/// - `reports/` - The root directory for all all reports.
/// - `reports/new/` - A directory where new crash reports are placed. The platform layer is
///   responsible for copying the raw files into this directory.
/// - `reports/watcher/{current,previous}_session/` - When the watcher directory exists, added
///   reports are processed right away using the indicated session.

#[derive(Clone)]
pub struct Monitor {
  report_directory: PathBuf,
  previous_run_state: bd_versioned_kv::ScopedMaps,
  state: bd_state::Store,
  artifact_client: Arc<dyn bd_artifact_upload::Client>,

  global_state_reader: global_state::Reader,
  pub session: Arc<bd_session::Strategy>,
  watcher: Option<file_watcher::FileWatcher>,
  crash_report_hook: Option<Arc<dyn CrashReportHook>>,
  report_attribution: Option<Arc<dyn ReportAttribution>>,
}

impl Monitor {
  pub fn new(
    sdk_directory: &Path,
    store: Arc<bd_device::Store>,
    artifact_client: Arc<dyn bd_artifact_upload::Client>,
    session: Arc<bd_session::Strategy>,
    init_lifecycle: &InitLifecycleState,
    state: bd_state::Store,
    previous_run_state: bd_versioned_kv::ScopedMaps,
    emit_log: impl Fn(CrashLog) -> anyhow::Result<()> + Send + Sync + 'static,
    crash_report_hook: Option<Arc<dyn CrashReportHook>>,
    report_attribution: Option<Arc<dyn ReportAttribution>>,
  ) -> Self {
    debug_check_lifecycle_less_than!(
      init_lifecycle,
      InitLifecycle::LogProcessingStarted,
      "Monitor must be created before log processing starts"
    );

    let global_state_reader = global_state::Reader::new(store);

    let mut monitor = Self {
      report_directory: sdk_directory.join(REPORTS_DIRECTORY),
      previous_run_state,
      state,
      artifact_client,
      global_state_reader,
      session,
      watcher: None,
      crash_report_hook,
      report_attribution,
    };
    // Only enable the file watcher if the reports/watcher directory exists. This allows the
    // platform layer to control whether file watching is enabled.
    if Self::is_reports_watcher_enabled(&monitor.report_directory) {
      let monitor_clone = monitor.clone();
      match file_watcher::FileWatcher::new(&monitor.report_directory.join(WATCHER_DIRECTORY)) {
        Err(e) => {
          handle_unexpected::<(), anyhow::Error>(
            Err(e),
            "Failed to initialize report file watcher",
          );
        },
        Ok((watcher, mut rx)) => {
          tokio::spawn(async move {
            loop {
              let Some(report) = rx.recv().await else {
                log::debug!("Report file watcher channel closed, exiting");
                break;
              };

              log::debug!(
                "Report file watcher detected new report: {}",
                report.path.display()
              );
              if let Some(crash_log) = monitor_clone
                .process_file(&report.path, report.origin)
                .await
              {
                // TODO(snowp): Once we migrate over all logs (including previous process logs),
                // we'll need to ensure that we are setting the correct fields. For current
                // session, it is correct to let freshly evaluated global state be snapped.
                // TODO(snowp): Consider not setting timestamp at all for the current session logs
                // as it is correct to use now().
                if let Err(e) = emit_log(crash_log) {
                  log::warn!(
                    "Failed to emit crash log for report {}: {}",
                    report.path.display(),
                    e
                  );
                }
              }
            }
          });
          monitor.watcher = Some(watcher);
        },
      }
    }

    monitor
  }

  fn read_log_fields(
    report: Report<'_>,
    global_state_fields: &LogFields,
  ) -> (Option<OffsetDateTime>, LogFields) {
    let (crash_time, os_version, platform) = report.device_metrics().map_or_default(|dev| {
      (
        dev.time(),
        dev.os_build().and_then(|b| b.version()),
        dev.platform(),
      )
    });

    let (app_id, app_version, build_number) = report
      .app_metrics()
      .map_or_default(|app| (app.app_id(), app.version(), app.build_number()));

    let timestamp = crash_time.and_then(|t| {
      OffsetDateTime::from_unix_timestamp_nanos(i128::from(
        (t.seconds() * 1_000_000_000) + u64::from(t.nanos()),
      ))
      .ok()
    });
    let mut fields = global_state_fields.clone();
    fields.extend([
      ("os_version".into(), os_version.unwrap_or("unknown").into()),
      (
        "app_version".into(),
        app_version.unwrap_or("unknown").into(),
      ),
    ]);

    if let Some(app_id) = app_id {
      fields.insert("app_id".into(), app_id.into());
    }

    match platform {
      Platform::Android => {
        // Override foreground field using running_state from the FBS report when available.
        // On Android, running_state maps to ActivityManager.RunningAppProcessInfo importance:
        // https://developer.android.com/reference/android/app/ActivityManager.RunningAppProcessInfo
        // Only exact "foreground" importance maps to foreground=1.
        if let Some(running_state) = report.app_metrics().and_then(|app| app.running_state()) {
          let is_foreground = running_state == "foreground";
          fields.insert(
            "foreground".into(),
            if is_foreground { "1" } else { "0" }.into(),
          );
        }

        let version_code =
          build_number.map_or_else(|| "unknown".to_string(), |b| b.version_code().to_string());
        fields.insert("_app_version_code".into(), version_code.into());
      },
      Platform::iOS | Platform::macOS => {
        let bundle_version = build_number
          .and_then(|b| b.cf_bundle_version())
          .unwrap_or("unknown");
        fields.insert("_build_number".into(), bundle_version.into());
      },
      _ => {},
    }
    (timestamp, fields)
  }

  fn report_type_to_reason(report_type: ReportType) -> &'static str {
    match report_type {
      ReportType::AppNotResponding => "ANR",
      ReportType::NativeCrash => "Native Crash",
      ReportType::JVMCrash => "Crash",
      ReportType::StrictModeViolation => "Strict Mode Violation",
      ReportType::MemoryTermination => "Memory Termination",
      ReportType::JavaScriptFatalError => "Fatal JavaScript Error",
      ReportType::JavaScriptNonFatalError => "Non-Fatal JavaScript Error",
      ReportType::HandledError => "Handled Error",
      _ => "Unknown",
    }
  }

  /// Checks whether the reports/watcher directory exists. This indicates that we want to make use
  /// of file watching to detect new reports during the current session.
  #[must_use]
  pub fn is_reports_watcher_enabled(report_directory: &Path) -> bool {
    report_directory.join(WATCHER_DIRECTORY).is_dir()
  }

  /// Processes all pending reports found in the "new" reports directory.
  pub async fn process_all_pending_reports(&self) -> Vec<CrashLog> {
    let logs = self.process_new_reports().await;
    // The first pass is the startup recovery of previous-run reports; profile adoption waits for
    // it, including when there was nothing to recover. Later dispatches still add candidates.
    if let Some(attribution) = &self.report_attribution {
      attribution.mark_ready();
    }
    logs
  }

  async fn process_new_reports(&self) -> Vec<CrashLog> {
    let new_reports = self.report_directory.join(NEW_DIRECTORY);
    let mut dir = match tokio::fs::read_dir(&new_reports).await {
      Ok(dir) => dir,
      Err(e) => {
        // Do some basic error checking to see why we failed to read the directory. If the
        // directory just doesn't exist it is not an error.
        if new_reports.exists() {
          log::warn!(
            "Failed to read report directory: {} ({e})",
            new_reports.display()
          );
        } else {
          log::debug!("Report directory does not exist: {}", new_reports.display());
        }

        return vec![];
      },
    };

    // TODO(snowp): Add smarter handling to avoid duplicate reporting.
    // TODO(snowp): Consider only reporting one of the pending reports if there are multiple.

    let mut logs = vec![];

    while let Ok(Some(entry)) = dir.next_entry().await {
      log::debug!("Considering report file: {}", entry.path().display());
      let path = entry.path();
      let ext = path.extension().and_then(OsStr::to_str);
      if path.is_file()
        && ext == Some("cap")
        && let Some(crash_log) = self.process_file(&path, ReportOrigin::Previous).await
      {
        logs.push(crash_log);
      }
    }

    logs
  }

  fn build_crash_log_fields(
    state_fields: LogFields,
    artifact_id: uuid::Uuid,
    bin_report: &Report<'_>,
    crash_reason: Option<String>,
    crash_details: Option<String>,
  ) -> LogFields {
    let mut fields = state_fields;
    fields.insert("_crash_artifact_id".into(), artifact_id.to_string().into());
    fields.extend([
      (
        "_app_exit_reason".into(),
        Self::report_type_to_reason(bin_report.type_()).into(),
      ),
      (
        "_app_exit_info".into(),
        crash_reason.unwrap_or_else(|| "unknown".to_string()).into(),
      ),
      (
        "_app_exit_details".into(),
        crash_details
          .unwrap_or_else(|| "unknown".to_string())
          .into(),
      ),
      ("_fatal_issue_mechanism".into(), "BUILT_IN".into()),
    ]);
    fields
  }

  async fn get_feature_flags(&self, origin: ReportOrigin) -> Vec<SnappedFeatureFlag> {
    let values: Vec<(String, String, OffsetDateTime)> = match origin {
      ReportOrigin::Previous => self
        .previous_run_state
        .iter()
        .filter(|(scope, ..)| *scope == bd_versioned_kv::Scope::FeatureFlagExposure)
        .filter_map(|(_, name, TimestampedValue { value, timestamp })| {
          value
            .has_string_value()
            .then(|| {
              let variant = value.string_value().to_string();
              Some((
                name.clone(),
                variant,
                OffsetDateTime::from_unix_timestamp_micros((*timestamp).try_into().ok()?).ok()?,
              ))
            })
            .flatten()
        })
        .collect(),
      ReportOrigin::Current => self
        .state
        .read()
        .await
        .as_scoped_maps()
        .iter()
        .filter(|(scope, ..)| *scope == bd_versioned_kv::Scope::FeatureFlagExposure)
        .filter_map(|(_, key, value)| {
          value
            .value
            .has_string_value()
            .then(|| {
              let variant = value.value.string_value().to_string();
              let timestamp =
                OffsetDateTime::from_unix_timestamp_nanos(i128::from(value.timestamp) * 1_000)
                  .ok()?;
              Some((key.clone(), variant, timestamp))
            })
            .flatten()
        })
        .collect(),
    };

    values
      .into_iter()
      .map(|(name, variant, timestamp)| {
        SnappedFeatureFlag::new(name, (!variant.is_empty()).then_some(variant), timestamp)
      })
      .collect_vec()
  }

  fn get_memory_pressure_fields(&self, origin: ReportOrigin) -> LogFields {
    if !matches!(origin, ReportOrigin::Previous) {
      return LogFields::default();
    }

    let Some(level_tv) = self
      .previous_run_state
      .get(bd_versioned_kv::Scope::System, MEMORY_PRESSURE_LEVEL_KEY)
      .filter(|tv| tv.value.has_string_value())
    else {
      return LogFields::default();
    };

    let level = level_tv.value.string_value();

    // Unknown: no data recorded, skip
    if level == "Unknown" || level.is_empty() {
      return LogFields::default();
    }

    let mut fields = LogFields::default();
    fields.insert("_memory_pressure_level".into(), level.into());
    fields.insert(
      "_memory_pressure_timestamp_us".into(),
      level_tv.timestamp.to_string().into(),
    );

    fields
  }

  fn get_global_state_fields(&self, origin: ReportOrigin) -> LogFields {
    match origin {
      ReportOrigin::Current => self.global_state_reader.global_state_fields(),
      ReportOrigin::Previous => self
        .global_state_reader
        .previous_global_state_fields()
        .cloned()
        .unwrap_or_default(),
    }
  }

  fn get_session_id(&self, origin: ReportOrigin) -> anyhow::Result<Arc<str>> {
    match origin {
      ReportOrigin::Current => self.session.session_id(),
      ReportOrigin::Previous => Ok(
        self
          .session
          .previous_process_session_id()
          .unwrap_or_default(),
      ),
    }
  }

  fn invoke_crash_hook(
    &self,
    bin_report: &Report<'_>,
    crash_reason: Option<&String>,
    crash_details: Option<&String>,
    session_id: &str,
    state_fields: &LogFields,
  ) {
    let Some(hook) = &self.crash_report_hook else {
      return;
    };

    let filtered_fields: LogFields = state_fields
      .iter()
      .filter_map(|(field_key, value)| {
        if HOOK_EXCLUDED_FIELDS.contains(&field_key.as_ref()) {
          None
        } else {
          Some((field_key.clone(), value.clone()))
        }
      })
      .collect();

    let info = CrashReportInfo {
      report_type: Self::report_type_to_reason(bin_report.type_()).to_string(),
      crash_reason: crash_reason.cloned(),
      crash_details: crash_details.cloned(),
      session_id: session_id.to_string(),
      fields: filtered_fields,
    };

    hook.on_crash_report(&info);
  }

  async fn process_file(&self, file_path: &Path, origin: ReportOrigin) -> Option<CrashLog> {
    if file_path.extension().and_then(OsStr::to_str) != Some("cap") {
      log::debug!("Skipping invalid report file: {}", file_path.display());
      return None;
    }

    let file = match open_regular_file_async(file_path).await {
      Ok(file) => file,
      Err(error) if error.kind() == ErrorKind::NotFound => return None,
      Err(error) => {
        log::warn!(
          "Failed to open report file: {} ({error})",
          file_path.display()
        );
        return None;
      },
    };

    log::debug!("Processing report file: {}", file_path.display());

    if file
      .metadata()
      .await
      .is_ok_and(|metadata| metadata.len() == 0)
    {
      Self::discard_malformed(file_path, "empty").await;
      return None;
    }
    let file = file.into_std().await;

    let mapped_file = match unsafe { Mmap::map(&file) } {
      Ok(m) => m,
      Err(e) => {
        log::warn!(
          "Failed to memory-map report file: {} ({e})",
          file_path.display()
        );
        return None;
      },
    };

    let bin_report = match root_as_report(&mapped_file) {
      Ok(report) => report,
      Err(
        InvalidFlatbuffer::TooManyTables
        | InvalidFlatbuffer::ApparentSizeTooLarge
        | InvalidFlatbuffer::DepthLimitReached,
      ) => {
        log::warn!(
          "Issue report exceeded FlatBuffer verification limits: {}",
          file_path.display()
        );
        return None;
      },
      Err(_) => {
        Self::discard_malformed(file_path, "invalid FlatBuffer").await;
        return None;
      },
    };
    let error = bin_report.errors().and_then(|errors| errors.iter().next());
    let crash_reason = error
      .as_ref()
      .and_then(ReportError::name)
      .map(str::to_owned);
    if crash_reason.is_none() {
      log::warn!(
        "Issue report is missing a crash reason: {}",
        file_path.display()
      );
      return None;
    }
    let crash_details = error.and_then(|error| error.reason()).map(str::to_owned);

    let reporting_feature_flags = self.get_feature_flags(origin).await;
    let global_state_fields = self.get_global_state_fields(origin);
    let session_id = self
      .get_session_id(origin)
      .unwrap_or_else(|_| "unknown".into());
    let (timestamp, mut state_fields) = Self::read_log_fields(bin_report, &global_state_fields);
    state_fields.extend(self.get_memory_pressure_fields(origin));

    self.invoke_crash_hook(
      &bin_report,
      crash_reason.as_ref(),
      crash_details.as_ref(),
      &session_id,
      &state_fields,
    );

    log::debug!("uploading report out of band");

    let Ok(artifact_id) = self.artifact_client.enqueue_upload(
      UploadSource::File(file),
      CLIENT_REPORT_ARTIFACT_TYPE_ID.to_string(),
      state_fields.clone(),
      timestamp,
      session_id.to_string(),
      reporting_feature_flags.clone(),
      None,
      None,
    ) else {
      log::warn!(
        "Failed to enqueue issue report for upload: {}",
        file_path.display()
      );
      return None;
    };

    // Keep the crash log even when the report is too large to stage as a profile parent.
    if mapped_file.len() <= MAX_RAW_CLIENT_REPORT_BYTES
      && let Some(attribution) = &self.report_attribution
    {
      attribution.add_report(artifact_id, &bin_report, &session_id);
    }

    let fields = Self::build_crash_log_fields(
      state_fields,
      artifact_id,
      &bin_report,
      crash_reason,
      crash_details,
    );

    if let Err(e) = tokio::fs::remove_file(file_path).await {
      log::warn!(
        "Failed to remove issue report: {} ({e})",
        file_path.display()
      );
    }

    Some(CrashLog {
      log_level: log_level::ERROR,
      fields: fields
        .into_iter()
        .map(|(key, value)| {
          (
            key,
            AnnotatedLogField {
              value,
              kind: LogFieldKind::Ootb,
            },
          )
        })
        .collect(),
      timestamp: timestamp.unwrap_or_else(OffsetDateTime::now_utc),
      message: "AppExit".into(),
    })
  }

  async fn discard_malformed(path: &Path, reason: &str) {
    log::debug!(
      "Discarding malformed issue report: {} ({reason})",
      path.display()
    );
    if let Err(error) = delete_file_if_exists_async(path).await {
      log::warn!(
        "Failed to remove malformed issue report: {} ({error})",
        path.display()
      );
    }
  }
}
