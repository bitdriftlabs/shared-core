// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#[cfg(test)]
#[path = "./process_start_test.rs"]
mod tests;

use crate::{Scope, StateValue, Value_type};

pub const PROCESS_START_KEY: &str = "ps";

/// A process-start boundary in the existing `System/ps` journal entry. It clears feature flag
/// exposures. Other system entries, including the session ID, survive the reset.
///
/// The value identifies one launch. The journal supplies the timestamp, which is later than every
/// entry the previous process left live, so replay drops only flags older than the marker.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProcessStart {
  /// A fresh ID for this launch, independent of the OS process ID and session ID.
  pub id: u128,
}

impl ProcessStart {
  #[must_use]
  pub(crate) fn journal_entry(self) -> (Scope, &'static str, StateValue) {
    (
      Scope::System,
      PROCESS_START_KEY,
      StateValue {
        value_type: Some(Value_type::StringValue(format!("{:032x}", self.id))),
        ..Default::default()
      },
    )
  }

  /// Whether `scope` and `key` name the reserved process-start entry, which only
  /// [`crate::VersionedKVStore::start_process`] may write.
  #[must_use]
  pub fn is_reserved(scope: Scope, key: &str) -> bool {
    scope == Scope::System && key == PROCESS_START_KEY
  }

  /// Read a process-start boundary. Ordinary state entries return `None`.
  ///
  /// # Errors
  /// Returns an error if a reserved process-start entry lacks a valid launch ID.
  pub fn from_journal_entry(
    scope: Scope,
    key: &str,
    value: &StateValue,
  ) -> anyhow::Result<Option<Self>> {
    if !Self::is_reserved(scope, key) {
      return Ok(None);
    }
    let Some(Value_type::StringValue(id)) = value.value_type.as_ref() else {
      anyhow::bail!("process-start entry is missing its launch ID");
    };
    anyhow::ensure!(
      id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit()),
      "invalid process-start launch ID"
    );
    Ok(Some(Self {
      id: u128::from_str_radix(id, 16)?,
    }))
  }
}
