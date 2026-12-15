// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::{BufferAccounting, Checkpoint, CheckpointRow, DrainBaseline};
use bd_buffer::buffer::OverwriteSnapshot;
use bd_client_common::file::write_compressed_protobuf_file;
use tempfile::TempDir;

#[tokio::test]
async fn checkpointed_reset_keeps_the_old_interval_unavailable_after_restart() {
  let directory = TempDir::new().unwrap();
  let path = directory.path().join("checkpoint");
  let baseline = DrainBaseline {
    buffer_id: "trigger".into(),
    drain_id: "previous-drain".into(),
    drained_at_micros: 123,
    count_invalidated: false,
  };
  let checkpoint = |overwritten| Checkpoint {
    buffers: vec![CheckpointRow {
      buffer_id: baseline.buffer_id.clone(),
      drain_id: baseline.drain_id.clone(),
      overwritten,
    }],
  };
  write_compressed_protobuf_file(&path, &checkpoint(12))
    .await
    .unwrap();
  let accounting = BufferAccounting::new(path.clone());
  accounting.restore_checkpoint().await;
  let reopened = OverwriteSnapshot {
    reopened: true,
    reset_generation: 0,
    overwritten: Some(2),
  };
  let reset = OverwriteSnapshot {
    reset_generation: 1,
    ..reopened
  };
  let tombstone = {
    let state = accounting.state.lock();
    assert_eq!(
      BufferAccounting::observed(&state, &baseline, reopened),
      Some(14)
    );
    assert_eq!(BufferAccounting::observed(&state, &baseline, reset), None);
    BufferAccounting::checkpoint_count(&state, &baseline, reset).unwrap()
  };
  assert_eq!(tombstone, 0);
  write_compressed_protobuf_file(&path, &checkpoint(tombstone))
    .await
    .unwrap();

  let restarted = BufferAccounting::new(path);
  restarted.restore_checkpoint().await;
  let state = restarted.state.lock();
  assert_eq!(
    BufferAccounting::observed(&state, &baseline, reopened),
    None
  );
  assert_eq!(
    BufferAccounting::checkpoint_count(&state, &baseline, reopened),
    Some(0)
  );
  // Once a new drain is recorded, the tombstone cannot suppress its observations.
  let next_baseline = DrainBaseline {
    drain_id: "new-drain".into(),
    ..baseline
  };
  assert_eq!(
    BufferAccounting::observed(&state, &next_baseline, reopened),
    Some(2)
  );
}
