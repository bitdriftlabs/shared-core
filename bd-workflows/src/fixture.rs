// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

//! Optional output for workflow tests. Run with `WORKFLOW_FIXTURE_DIR` set to a fresh directory.
//! Keep fixture identity independent of test names and of the order in which Cargo runs tests.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bd_proto::protos::workflow::workflow::{Workflow, WorkflowsConfiguration};
use protobuf::Message;
use serde_json::Value;
use std::fs::{self, File};
use std::io::Write as _;
use std::path::Path;
use std::thread;
use tokio::task;

pub fn encode(workflows: Vec<Workflow>) -> String {
  let wire = WorkflowsConfiguration {
    workflows,
    ..Default::default()
  };
  STANDARD.encode(wire.write_to_bytes().unwrap())
}

fn write(directory: &Path, id: &str, kind: &str, source: String, mut fixture: Value) {
  assert!(
    !id.is_empty()
      && id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
  );
  fixture["id"] = id.into();
  fixture["kind"] = kind.into();
  fixture["source"] = source.into();
  fs::create_dir_all(directory).unwrap();
  let path = directory.join(format!("{id}.json"));
  // Collision between two cases must fail the suite instead of silently losing coverage.
  let mut file = File::create_new(&path).unwrap_or_else(|err| panic!("{}: {err}", path.display()));
  file
    .write_all(&serde_json::to_vec_pretty(&fixture).unwrap())
    .unwrap();
}

fn source() -> String {
  thread::current()
    .name()
    .unwrap_or("bd-workflows")
    .to_owned()
}

pub fn export_workflow(id: &str, kind: &str, fixture: Value) {
  if let Some(dir) = std::env::var_os("WORKFLOW_FIXTURE_DIR") {
    write(Path::new(&dir), id, kind, source(), fixture);
  }
}

pub async fn export_engine(id: &str, kind: &'static str, fixture: Value) {
  if let Some(dir) = std::env::var_os("WORKFLOW_FIXTURE_DIR") {
    let source = source();
    let id = id.to_owned();
    task::spawn_blocking(move || write(Path::new(&dir), &id, kind, source, fixture))
      .await
      .unwrap();
  }
}
