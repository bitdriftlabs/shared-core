// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#[cfg(test)]
#[path = "./labels_test.rs"]
mod tests;

use anyhow::bail;
use std::collections::BTreeMap;

pub const MAX_LABELS: usize = 5;
pub type Labels = BTreeMap<String, String>;

pub fn validate_key(key: &str) -> anyhow::Result<()> {
  if key.is_empty() || key.len() > 64 {
    bail!("label keys must be 1-64 UTF-8 bytes");
  }
  Ok(())
}

pub fn validate(labels: &Labels) -> anyhow::Result<()> {
  if labels.len() > MAX_LABELS {
    bail!("at most {MAX_LABELS} labels are permitted");
  }
  let mut total = 0;
  for (key, value) in labels {
    validate_key(key)?;
    if value.len() > 256 {
      bail!("label values cannot exceed 256 UTF-8 bytes");
    }
    total += key.len() + value.len();
  }
  if total > 8192 {
    bail!("labels cannot exceed 8 KiB");
  }
  Ok(())
}
