// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::ProcessStart;
use crate::tests::decompress_zlib;
use crate::versioned_kv_journal::journal::VersionedJournal;
use crate::versioned_kv_journal::make_string_value;
use crate::{
  DataLoss,
  PersistenceMode,
  PersistentStoreConfig,
  RetentionRegistry,
  Scope,
  UpdateError,
  VersionedKVStore,
  VersionedRecovery,
};
use bd_runtime::runtime::IntWatch;
use bd_time::TestTimeProvider;
use std::sync::Arc;
use tempfile::TempDir;
use time::ext::NumericalDuration;
use time::macros::datetime;

struct Setup {
  directory: TempDir,
  clock: Arc<TestTimeProvider>,
  registry: Arc<RetentionRegistry>,
  stats: bd_client_stats_store::Scope,
}

impl Setup {
  fn new() -> anyhow::Result<Self> {
    Ok(Self {
      directory: TempDir::new()?,
      clock: Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC))),
      registry: Arc::new(RetentionRegistry::new(IntWatch::new_for_testing(2))),
      stats: bd_client_stats_store::Collector::default().scope("test"),
    })
  }

  async fn open(&self) -> anyhow::Result<VersionedKVStore> {
    self.open_with(PersistentStoreConfig::default()).await
  }

  async fn open_with(&self, config: PersistentStoreConfig) -> anyhow::Result<VersionedKVStore> {
    let (store, loss) = VersionedKVStore::new(
      self.directory.path(),
      "state",
      config,
      self.clock.clone(),
      self.registry.clone(),
      &self.stats,
    )
    .await?;
    assert_eq!(loss, DataLoss::None);
    Ok(store)
  }
}

/// Builds a journal from `(scope, key, timestamp)` entries; `System/ps` entries hold a marker.
fn journal(entries: &[(Scope, &str, u64)]) -> anyhow::Result<Vec<u8>> {
  let (_, _, marker) = ProcessStart { id: 1 }.journal_entry();
  let mut buffer = vec![0; 4096];
  VersionedJournal::new(
    &mut buffer,
    0.8,
    Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC))),
    entries.iter().map(|&(scope, key, timestamp)| {
      let value = if ProcessStart::is_reserved(scope, key) {
        marker.clone()
      } else {
        make_string_value(key)
      };
      (scope, key.to_string(), value, timestamp)
    }),
  )?;
  Ok(buffer)
}

fn flag(key: &str) -> (Scope, String) {
  (Scope::FeatureFlagExposure, key.to_string())
}

/// Replay drops only flags older than the marker. Flags at its timestamp belong to the new launch,
/// even when compaction placed them ahead of the marker or a later journal repeats the marker.
#[tokio::test]
async fn replay_drops_only_flags_older_than_the_marker() -> anyhow::Result<()> {
  use Scope::{FeatureFlagExposure as Flag, System};
  let first = journal(&[
    (Flag, "old", 500),
    (System, "sid", 400),
    (System, "ps", 1000),
    (Flag, "tied", 1000),
  ])?;
  // A compacted copy in arbitrary order, whose largest timestamp is not its last.
  let second = journal(&[
    (Flag, "tied", 1000),
    (System, "ps", 1000),
    (Flag, "later", 1200),
    (System, "sid", 400),
  ])?;

  let history = VersionedRecovery::new(vec![(&first, 1000), (&second, 1200)])?;
  assert!(
    history
      .recover_at_timestamp(999)?
      .contains_key(&flag("old"))
  );
  let at_marker = history.recover_at_timestamp(1000)?;
  assert!(!at_marker.contains_key(&flag("old")));
  assert!(at_marker.contains_key(&flag("tied")));
  let current = history.recover_current()?;
  assert!(current.contains_key(&flag("tied")));
  assert!(current.contains_key(&flag("later")));
  assert!(current.contains_key(&(System, "sid".to_string())));

  // Store replay agrees, and the next marker sorts after the largest timestamp, not the last.
  let setup = Setup::new()?;
  tokio::fs::write(setup.directory.path().join("state.jrn.0"), &second).await?;
  setup
    .clock
    .set_time(datetime!(1970-01-01 00:00:00 UTC) + 1100.microseconds());
  let mut store = setup.open().await?;
  assert!(store.get(Flag, "tied").is_some());
  assert!(store.get(Flag, "later").is_some());
  assert_eq!(store.start_process(ProcessStart { id: 2 }).await?, 1201);
  assert_eq!(store.get(Flag, "later"), None);
  assert!(store.get(System, "sid").is_some());
  Ok(())
}

/// A restart clears the previous flags and keeps the session ID. With the clock frozen, the marker
/// moves one microsecond past the last write, and a flag set afterwards ties it and survives reopen
/// and rotation. History on either side of the marker stays intact.
#[tokio::test]
async fn restart_clears_flags_through_reopen_rotation_and_history() -> anyhow::Result<()> {
  let setup = Setup::new()?;
  let retention = setup.registry.create_handle().await;
  retention.update_retention_micros(0);
  let mut store = setup.open().await?;
  store
    .insert(Scope::System, "sid".to_string(), make_string_value("s"))
    .await?;
  let (old, _) = store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      make_string_value("old"),
    )
    .await?;
  drop(store);

  let mut store = setup.open().await?;
  let marker = store.start_process(ProcessStart { id: 1 }).await?;
  assert_eq!(marker, old + 1);
  assert_eq!(store.get(Scope::FeatureFlagExposure, "flag"), None);
  let (new, _) = store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      make_string_value("new"),
    )
    .await?;
  assert_eq!(new, marker);
  drop(store);

  let mut store = setup.open().await?;
  assert_eq!(
    store.get(Scope::FeatureFlagExposure, "flag"),
    Some(&make_string_value("new"))
  );
  let rotation = store.rotate_journal().await?;
  drop(store);
  let store = setup.open().await?;
  assert_eq!(
    store.get(Scope::FeatureFlagExposure, "flag"),
    Some(&make_string_value("new"))
  );
  assert_eq!(
    store.get(Scope::System, "sid"),
    Some(&make_string_value("s"))
  );

  let snapshot = rotation
    .snapshot_path
    .ok_or_else(|| anyhow::anyhow!("missing retained snapshot"))?;
  let archived = decompress_zlib(&tokio::fs::read(snapshot).await?)?;
  let compacted = tokio::fs::read(rotation.new_journal_path).await?;
  let history = VersionedRecovery::new(vec![(&archived, marker), (&compacted, marker)])?;
  assert_eq!(
    history.recover_at_timestamp(old)?[&flag("flag")].value,
    make_string_value("old")
  );
  assert_eq!(
    history.recover_at_timestamp(marker)?[&flag("flag")].value,
    make_string_value("new")
  );
  Ok(())
}

/// Rotation drops a deleted flag whose tombstone holds the newest timestamp, but keeps it as the
/// floor, so a marker written with the clock set back still sorts after it. A clock ahead of the
/// floor is used as is.
#[tokio::test]
async fn marker_floor_survives_rotation_and_a_regressed_clock() -> anyhow::Result<()> {
  let setup = Setup::new()?;
  let mut store = setup.open().await?;
  // Compaction keeps this older entry, so without the carried floor the marker would follow it.
  store
    .insert(Scope::System, "sid".to_string(), make_string_value("s"))
    .await?;
  setup.clock.advance(10.seconds());
  store
    .insert(
      Scope::FeatureFlagExposure,
      "gone".to_string(),
      make_string_value("x"),
    )
    .await?;
  let (tombstone, _) = store
    .remove(Scope::FeatureFlagExposure, "gone")
    .await?
    .ok_or_else(|| anyhow::anyhow!("missing flag"))?;
  store.rotate_journal().await?;

  setup.clock.set_time(datetime!(2026-01-01 00:00:00 UTC));
  assert_eq!(
    store.start_process(ProcessStart { id: 1 }).await?,
    tombstone + 1
  );

  let ahead = datetime!(2026-01-01 00:01:00 UTC);
  setup.clock.set_time(ahead);
  assert_eq!(
    store.start_process(ProcessStart { id: 2 }).await?,
    u64::try_from(ahead.unix_timestamp_nanos() / 1000)?
  );
  Ok(())
}

/// A journal full of the previous process's flags still admits the marker: the rotation that makes
/// room compacts without the flags it replaces.
#[tokio::test]
async fn process_start_fits_in_a_journal_full_of_flags() -> anyhow::Result<()> {
  let setup = Setup::new()?;
  let config = PersistentStoreConfig {
    initial_buffer_size: 4096,
    max_capacity_bytes: 4096,
    ..Default::default()
  };
  let mut store = setup.open_with(config.clone()).await?;
  let (sid_written, _) = store
    .insert(Scope::System, "sid".to_string(), make_string_value("s"))
    .await?;
  setup.clock.advance(10.seconds());
  let flags_written = sid_written + 10_000_000;
  // Flags smaller than the marker leave too little room for it, so admitting it rotates.
  let value = make_string_value("x");
  for flag in 0 .. {
    match store
      .insert(
        Scope::FeatureFlagExposure,
        format!("f{flag}"),
        value.clone(),
      )
      .await
    {
      Ok(_) => {},
      Err(UpdateError::CapacityExceeded) => break,
      Err(error) => return Err(error.into()),
    }
  }

  // History from the flags on is retained. The marker's rotation drops the flags from the live
  // state first, but must still archive the journal that holds them.
  let retention = setup.registry.create_handle().await;
  retention.update_retention_micros(flags_written);
  store.start_process(ProcessStart { id: 1 }).await?;
  assert_eq!(store.persistence_mode(), PersistenceMode::Persistent);
  let snapshots = std::fs::read_dir(setup.directory.path().join("snapshots"))?;
  assert_eq!(snapshots.count(), 1);
  drop(store);
  let store = setup.open_with(config).await?;
  assert_eq!(store.get(Scope::FeatureFlagExposure, "f0"), None);
  assert!(store.get(Scope::System, "ps").is_some());
  Ok(())
}

#[tokio::test]
async fn reserved_key_rejects_ordinary_writes() -> anyhow::Result<()> {
  let setup = Setup::new()?;
  let mut store = setup.open().await?;
  assert!(
    store
      .insert(Scope::System, "ps".to_string(), make_string_value("x"))
      .await
      .is_err()
  );
  assert!(
    store
      .extend(vec![(
        Scope::System,
        "ps".to_string(),
        make_string_value("x")
      )])
      .await
      .is_err()
  );
  assert!(store.remove(Scope::System, "ps").await.is_err());
  store.start_process(ProcessStart { id: 1 }).await?;
  store.clear(Scope::System).await?;
  assert!(store.get(Scope::System, "ps").is_some());
  Ok(())
}

#[tokio::test]
async fn in_memory_process_start_only_clears_flags() -> anyhow::Result<()> {
  let clock = Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC)));
  let stats = bd_client_stats_store::Collector::default().scope("test");
  let mut store =
    VersionedKVStore::new_in_memory(clock, Some(48), &stats, IntWatch::new_for_testing(0));
  let on = make_string_value("on");
  store
    .insert(Scope::FeatureFlagExposure, "f".to_string(), on.clone())
    .await?;
  store.start_process(ProcessStart { id: 1 }).await?;
  assert_eq!(store.get(Scope::FeatureFlagExposure, "f"), None);
  assert_eq!(store.get(Scope::System, "ps"), None);
  // The freed space is available again.
  store
    .insert(Scope::FeatureFlagExposure, "f".to_string(), on)
    .await?;
  Ok(())
}
