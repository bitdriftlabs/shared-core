// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

//! Best-effort accounting for trigger-buffer overwrites between consuming drains.
//!
//! This module samples the disk ring's eviction counter at drains and SDK flushes. It doesn't
//! run on individual writes or count records dropped before they reach disk. A drain snapshots
//! the counter before consuming records and becomes the baseline only if it succeeds and
//! consumes records. A manual dump reports the preceding baseline, not its own.
//!
//! The pending-upload registry owns drain baselines. A separate checkpoint file holds overwrite
//! totals keyed by buffer ID and drain ID. A non-blocking signal from SDK flush lets the worker
//! write that file without joining the flush barrier. The two files can be out of sync after a
//! restart, so a checkpoint never supplies its own baseline, and a missing count isn't zero.

#[cfg(test)]
#[path = "./buffer_accounting_test.rs"]
mod tests;

use crate::logger::TestHooks;
use bd_buffer::Buffer as RingBuffer;
use bd_buffer::buffer::OverwriteSnapshot;
use bd_client_common::file::{read_compressed_protobuf_file_if_exists, write_compressed};
use bd_client_common::file_system::write_file_atomic;
use bd_macros::proto_serializable;
use bd_proto::protos::client::api::BufferDumpSummary;
use bd_proto_util::serialization::ProtoMessageSerialize as _;
use bd_shutdown::ComponentShutdown;
use bd_time::OffsetDateTimeExt;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Weak};
use std::time::Duration;
use time::OffsetDateTime;
use tokio::sync::mpsc::Receiver;
use tokio::time::{Instant, sleep_until};
use uuid::Uuid;

pub const MAX_SUMMARIES: usize = 16;

/// The last successful consuming drain, stored with the pending trigger-upload registry.
#[proto_serializable]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DrainBaseline {
  #[field(id = 1)]
  buffer_id: String,
  #[field(id = 2)]
  drain_id: String,
  // Wall clock when the buffer was frozen, not when the upload finished.
  #[field(id = 3)]
  drained_at_micros: i64,
  // Keep the timestamp but don't restore the count after a known ring replacement.
  #[field(id = 4)]
  count_invalidated: bool,
}

/// A positive lower bound for one drain interval, or zero to record a known reset. Older writers
/// never stored zero. Each write replaces the previous total rather than adding to it.
#[proto_serializable]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct CheckpointRow {
  #[field(id = 1)]
  buffer_id: String,
  #[field(id = 2)]
  drain_id: String,
  #[field(id = 3)]
  overwritten: u64,
}

#[proto_serializable]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Checkpoint {
  #[field(id = 1)]
  buffers: Vec<CheckpointRow>,
}

#[derive(Default)]
struct State {
  // Keep snapshots ordered without sorting on every pending-upload registry write.
  baselines: BTreeMap<String, DrainBaseline>,
  // Buffer IDs can be reused. Reject completions from a ring that's no longer registered,
  // and don't keep the ring alive solely for accounting.
  active_rings: HashMap<String, Weak<RingBuffer>>,
  live_drains: HashMap<String, OverwriteSnapshot>,
  // Rows loaded at startup, not the counts this process writes. Keeping these separate lets
  // each new checkpoint recompute its total without adding this process's evictions twice.
  restored: HashMap<String, CheckpointRow>,
}

pub struct BufferAccounting {
  // Protects in-memory metadata only. Sample the ring before taking this lock, and release it
  // before doing either kind of persistence.
  state: Mutex<State>,
  checkpoint_path: PathBuf,
}

impl BufferAccounting {
  pub fn new(checkpoint_path: PathBuf) -> Self {
    Self {
      state: Mutex::default(),
      checkpoint_path,
    }
  }

  pub fn restore_baselines(&self, baselines: Vec<DrainBaseline>) {
    self.state.lock().baselines = baselines
      .into_iter()
      .filter(|row| !row.buffer_id.is_empty() && !row.drain_id.is_empty())
      .map(|row| (row.buffer_id.clone(), row))
      .collect();
  }

  /// Load candidate counts. The active ring and registry determine later whether each row applies.
  pub async fn restore_checkpoint(&self) {
    match read_compressed_protobuf_file_if_exists::<Checkpoint>(&self.checkpoint_path).await {
      Ok(Some(checkpoint)) => {
        self.state.lock().restored = checkpoint
          .buffers
          .into_iter()
          .map(|row| (row.buffer_id.clone(), row))
          .collect();
      },
      Ok(None) => {},
      Err(error) => log::debug!("ignoring buffer accounting checkpoint: {error}"),
    }
  }

  pub fn baselines(&self) -> Vec<DrainBaseline> {
    self.state.lock().baselines.values().cloned().collect()
  }

  /// Advance the baseline after a successful consuming drain, using its pre-drain snapshot.
  pub fn drained(
    &self,
    buffer_id: &str,
    ring: &Arc<RingBuffer>,
    snapshot: OverwriteSnapshot,
    time: OffsetDateTime,
  ) {
    let baseline = DrainBaseline {
      buffer_id: buffer_id.to_owned(),
      drain_id: Uuid::new_v4().to_string(),
      drained_at_micros: time.unix_timestamp_micros(),
      count_invalidated: false,
    };
    let mut state = self.state.lock();
    if state
      .active_rings
      .get(buffer_id)
      .is_none_or(|active| active.as_ptr() != Arc::as_ptr(ring))
    {
      return;
    }
    state.baselines.insert(buffer_id.to_owned(), baseline);
    state.restored.remove(buffer_id);
    state.live_drains.insert(buffer_id.to_owned(), snapshot);
  }

  /// Returns whether a previously recorded baseline needs to be updated on disk.
  pub fn register_ring(&self, buffer_id: &str, ring: &Arc<RingBuffer>) -> bool {
    let snapshot = ring.overwrite_snapshot();
    let mut state = self.state.lock();
    state
      .active_rings
      .insert(buffer_id.to_owned(), Arc::downgrade(ring));
    state.live_drains.remove(buffer_id);
    // Persist known breaks in continuity: a newly created or resized ring looks like an ordinary
    // reopen next time. Dropping the restored row only in memory could resurrect its old count.
    if !snapshot.reopened || snapshot.reset_generation != 0 {
      state.restored.remove(buffer_id);
      if let Some(baseline) = state.baselines.get_mut(buffer_id)
        && !baseline.count_invalidated
      {
        baseline.count_invalidated = true;
        return true;
      }
    }
    false
  }

  pub fn remove(&self, buffer_id: &str) -> bool {
    let mut state = self.state.lock();
    state.active_rings.remove(buffer_id);
    state.live_drains.remove(buffer_id);
    state.restored.remove(buffer_id);
    state.baselines.remove(buffer_id).is_some()
  }

  pub fn retain(&self, ids: &std::collections::HashSet<String>) -> bool {
    let mut state = self.state.lock();
    let previous_baselines = state.baselines.len();
    state.active_rings.retain(|id, _| ids.contains(id));
    state.baselines.retain(|id, _| ids.contains(id));
    state.live_drains.retain(|id, _| ids.contains(id));
    state.restored.retain(|id, _| ids.contains(id));
    state.baselines.len() != previous_baselines
  }

  fn observed(state: &State, baseline: &DrainBaseline, snapshot: OverwriteSnapshot) -> Option<u64> {
    let overwritten = snapshot.overwritten?;
    if let Some(live) = state.live_drains.get(&baseline.buffer_id) {
      // Within one ring generation, subtract the drain's counter directly. A reset invalidates
      // the delta. If a checkpoint sampled before a concurrent drain published its baseline,
      // checked subtraction discards any sample that predates the new count.
      return (live.reset_generation == snapshot.reset_generation)
        .then_some(())
        .and_then(|()| overwritten.checked_sub(live.overwritten?));
    }
    if baseline.count_invalidated || !snapshot.reopened || snapshot.reset_generation != 0 {
      return None;
    }
    // A reopened ring starts its counter at zero. Add only the floor saved for the same drain;
    // a newer drain can have reached the registry without replacing the checkpoint yet.
    let restored = match Self::restored_count(state, baseline) {
      Some(0) => return None, // A previous flush recorded a break in continuity.
      count => count.unwrap_or(0),
    };
    // Without a live baseline, zero is inconclusive: there could have been uncheckpointed
    // overwrites before restart. A positive count is still a valid best-effort lower bound.
    restored
      .checked_add(overwritten)
      .filter(|count| *count != 0)
  }

  fn restored_count(state: &State, baseline: &DrainBaseline) -> Option<u64> {
    state
      .restored
      .get(&baseline.buffer_id)
      .filter(|row| row.drain_id == baseline.drain_id)
      .map(|row| row.overwritten)
  }

  // A zero on disk is a tombstone, not an observed zero. Keep it across later checkpoints so
  // the old interval stays unavailable until a new consuming drain.
  fn checkpoint_count(
    state: &State,
    baseline: &DrainBaseline,
    snapshot: OverwriteSnapshot,
  ) -> Option<u64> {
    let generation = state
      .live_drains
      .get(&baseline.buffer_id)
      .map_or(0, |live| live.reset_generation);
    if generation != snapshot.reset_generation || Self::restored_count(state, baseline) == Some(0) {
      return Some(0);
    }
    Self::observed(state, baseline, snapshot).filter(|count| *count != 0)
  }

  pub fn summary(
    &self,
    buffer_id: &str,
    ring: &Arc<RingBuffer>,
    snapshot: OverwriteSnapshot,
  ) -> BufferDumpSummary {
    let (last_drained_at, overwritten) = {
      let state = self.state.lock();
      let baseline = state.baselines.get(buffer_id);
      let last_drained_at = baseline
        .and_then(|row| {
          OffsetDateTime::from_unix_timestamp_nanos(i128::from(row.drained_at_micros) * 1000).ok()
        })
        .map_or_default(OffsetDateTimeExt::into_proto);
      let overwritten = baseline
        .filter(|_| {
          state
            .active_rings
            .get(buffer_id)
            .is_some_and(|active| active.as_ptr() == Arc::as_ptr(ring))
        })
        .and_then(|row| Self::observed(&state, row, snapshot));
      (last_drained_at, overwritten)
    };
    BufferDumpSummary {
      buffer_id: buffer_id.to_owned(),
      last_drained_at,
      records_overwritten_since_last_drain: overwritten,
      ..Default::default()
    }
  }

  fn checkpoint(&self, targets: Vec<(String, String, Weak<RingBuffer>)>) -> Checkpoint {
    // Targets follow baseline order, so unchanged samples compare equal.
    let buffers = targets
      .into_iter()
      .filter_map(|(id, drain_id, ring)| {
        let snapshot = ring.upgrade()?.overwrite_snapshot();
        let state = self.state.lock();
        let baseline = state.baselines.get(&id)?;
        // The sample must belong to the drain we selected, even if a new drain happens to
        // have the same raw counter.
        if baseline.drain_id != drain_id || baseline.count_invalidated {
          return None;
        }
        let overwritten = Self::checkpoint_count(&state, baseline, snapshot)?;
        Some(CheckpointRow {
          buffer_id: id,
          drain_id,
          overwritten,
        })
      })
      .collect();
    Checkpoint { buffers }
  }

  pub async fn run(
    self: Arc<Self>,
    mut requests: Receiver<()>,
    mut shutdown: ComponentShutdown,
    test_hooks: Option<Arc<dyn TestHooks>>,
  ) {
    let mut next_sample = Instant::now();
    let mut last_written = None;
    loop {
      tokio::select! {
        () = shutdown.cancelled() => return,
        request = requests.recv() => {
          if request.is_none() {
            return;
          }
        },
      }
      tokio::select! {
        () = shutdown.cancelled() => return,
        () = sleep_until(next_sample) => {},
      }
      // One request may have arrived during cooldown. Sample now so that request is covered by
      // the same write; a request arriving during I/O stays queued for the next round.
      let _ignored = requests.try_recv();
      let targets: Vec<_> = {
        let state = self.state.lock();
        state
          .baselines
          .values()
          .filter_map(|baseline| {
            if baseline.count_invalidated {
              return None;
            }
            let ring = state.active_rings.get(&baseline.buffer_id)?.clone();
            Some((baseline.buffer_id.clone(), baseline.drain_id.clone(), ring))
          })
          .collect()
      };
      let written = if targets.is_empty() {
        false
      } else {
        next_sample = Instant::now() + Duration::from_secs(2);
        if let Some(pause) = test_hooks
          .as_ref()
          .and_then(|hooks| hooks.pause_buffer_checkpoint())
        {
          tokio::select! {
            () = shutdown.cancelled() => return,
            _ = pause => {},
          }
        }
        self.write_checkpoint(targets, &mut last_written).await
      };
      if let Some(hooks) = &test_hooks {
        hooks.buffer_checkpoint_finished(written);
      }
    }
  }

  async fn write_checkpoint(
    self: &Arc<Self>,
    targets: Vec<(String, String, Weak<RingBuffer>)>,
    last_written: &mut Option<Arc<Checkpoint>>,
  ) -> bool {
    // Competing for a disk-ring lock and compressing a snapshot must not stall the logger's
    // single-threaded executor. Keep at most one sample/write in flight.
    let accounting = self.clone();
    let previous = last_written.clone();
    let result = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
      let snapshot = accounting.checkpoint(targets);
      if snapshot.buffers.is_empty() || previous.as_deref() == Some(&snapshot) {
        return Ok(None);
      }
      let bytes = write_compressed(&snapshot.serialize_message_to_bytes()?)?;
      Ok(Some((snapshot, bytes)))
    })
    .await;
    let (snapshot, bytes) = match result {
      Ok(Ok(Some(sample))) => sample,
      Ok(Ok(None)) => return false,
      Ok(Err(error)) => {
        log::debug!("failed to encode buffer accounting checkpoint: {error}");
        return false;
      },
      Err(error) => {
        log::debug!("failed to sample buffer accounting checkpoint: {error}");
        return false;
      },
    };
    if let Err(error) = write_file_atomic(&self.checkpoint_path, &bytes).await {
      log::debug!("failed to checkpoint buffer accounting: {error}");
      return false;
    }
    log::debug!(
      "checkpointed overwrite accounting for {} trigger buffers",
      snapshot.buffers.len()
    );
    *last_written = Some(Arc::new(snapshot));
    true
  }
}
