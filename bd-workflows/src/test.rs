// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

// Test code only.
#![allow(clippy::unwrap_used)]

use crate::config::{Config, WorkflowDebugMode};
use bd_log_primitives::{LogLevel, log_level};
use bd_proto::protos::logging::payload::LogType;
use bd_test_helpers::workflow::WorkflowBuilder;
use std::collections::BTreeMap;
use time::OffsetDateTime;

pub trait MakeConfig {
  fn make_config(self) -> Config;
  fn make_config_with_debug_mode(self, debug_mode: WorkflowDebugMode) -> Config;
}

impl MakeConfig for WorkflowBuilder {
  fn make_config(self) -> Config {
    self.make_config_with_debug_mode(WorkflowDebugMode::None)
  }

  fn make_config_with_debug_mode(self, debug_mode: WorkflowDebugMode) -> Config {
    Config::new(self.build(), debug_mode).unwrap()
  }
}

#[cfg_attr(test, derive(Clone))]
pub struct TestLog {
  pub message: String,
  pub log_level: LogLevel,
  pub log_type: LogType,
  pub occurred_at: OffsetDateTime,
  pub now: OffsetDateTime,
  pub tags: BTreeMap<String, String>,
  pub session: Option<String>,
}

impl TestLog {
  #[must_use]
  pub fn new(message: &str) -> Self {
    let now = OffsetDateTime::now_utc();
    Self {
      message: message.to_string(),
      log_level: log_level::DEBUG,
      log_type: LogType::NORMAL,
      occurred_at: now,
      now,
      tags: BTreeMap::new(),
      session: None,
    }
  }

  #[must_use]
  pub fn with_occurred_at(mut self, occurred_at: OffsetDateTime) -> Self {
    self.occurred_at = occurred_at;
    self
  }

  #[must_use]
  pub fn with_log_level(mut self, log_level: LogLevel) -> Self {
    self.log_level = log_level;
    self
  }

  #[must_use]
  pub fn with_log_type(mut self, log_type: LogType) -> Self {
    self.log_type = log_type;
    self
  }

  #[must_use]
  pub fn with_tags(mut self, tags: BTreeMap<String, String>) -> Self {
    self.tags = tags;
    self
  }

  #[must_use]
  pub fn with_session(mut self, session: &str) -> Self {
    self.session = Some(session.to_string());
    self
  }

  #[must_use]
  pub fn with_now(mut self, now: OffsetDateTime) -> Self {
    self.now = now;
    self
  }
}
