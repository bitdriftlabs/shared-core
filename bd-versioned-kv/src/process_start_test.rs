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
  PersistentStoreConfig,
  RetentionRegistry,
  Scope,
  StateValue,
  UpdateError,
  VersionedKVStore,
  VersionedRecovery,
  decode_journal,
};
use bd_runtime::runtime::IntWatch;
use bd_time::TestTimeProvider;
use std::sync::Arc;
use tempfile::TempDir;
use time::ext::NumericalDuration;
use time::macros::datetime;

#[test]
fn process_start_round_trips_as_one_journal_frame() -> anyhow::Result<()> {
  let start = ProcessStart { id: 0x2f };
  let (scope, key, value) = start.journal_entry();
  let mut journal = vec![0; 4096];
  VersionedJournal::new(
    &mut journal,
    0.8,
    Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC))),
    [
      (
        Scope::System,
        "sid".to_string(),
        make_string_value("reused"),
        100,
      ),
      (scope, key.to_string(), value, 110),
      (
        Scope::FeatureFlagExposure,
        "flag".to_string(),
        make_string_value("on"),
        110,
      ),
    ],
  )?;

  let changes = decode_journal(&journal)?;
  assert_eq!(changes.len(), 3);
  let boundaries = changes
    .iter()
    .map(|change| ProcessStart::from_journal_entry(change.scope, &change.key, &change.value))
    .collect::<anyhow::Result<Vec<_>>>()?;
  assert_eq!(boundaries, [None, Some(start), None]);
  assert_eq!(changes[1].timestamp_micros, changes[2].timestamp_micros);
  Ok(())
}

#[test]
fn process_start_rejects_invalid_reserved_entries() {
  assert!(ProcessStart::from_journal_entry(Scope::System, "ps", &StateValue::default()).is_err());
  assert!(
    ProcessStart::from_journal_entry(Scope::System, "ps", &make_string_value("bad")).is_err()
  );
}

#[test]
fn recovery_treats_a_malformed_marker_as_an_ordinary_entry() -> anyhow::Result<()> {
  let mut journal = vec![0; 4096];
  VersionedJournal::new(
    &mut journal,
    0.8,
    Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC))),
    [
      (
        Scope::FeatureFlagExposure,
        "flag".to_string(),
        make_string_value("on"),
        100,
      ),
      (
        Scope::System,
        "ps".to_string(),
        make_string_value("bad"),
        110,
      ),
    ],
  )?;
  let recovered = VersionedRecovery::new(vec![(&journal, 110)])?.recover_current()?;
  assert_eq!(
    recovered[&(Scope::FeatureFlagExposure, "flag".to_string())].value,
    make_string_value("on")
  );
  Ok(())
}

/// After a downgrade, an older SDK compacts in arbitrary order and can write a flag set after the
/// marker ahead of it. Replay must keep that flag while still dropping older ones.
#[tokio::test]
async fn marker_keeps_later_flags_compacted_ahead_of_it() -> anyhow::Result<()> {
  let start = ProcessStart { id: 9 };
  let (scope, key, value) = start.journal_entry();
  let mut journal = vec![0; 4096];
  VersionedJournal::new(
    &mut journal,
    0.8,
    Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC))),
    [
      (
        Scope::FeatureFlagExposure,
        "later".to_string(),
        make_string_value("new"),
        2000,
      ),
      (
        Scope::FeatureFlagExposure,
        "earlier".to_string(),
        make_string_value("old"),
        500,
      ),
      (scope, key.to_string(), value, 1000),
    ],
  )?;
  let later = (Scope::FeatureFlagExposure, "later".to_string());
  let earlier = (Scope::FeatureFlagExposure, "earlier".to_string());

  let recovered = VersionedRecovery::new(vec![(&journal, 2000)])?.recover_current()?;
  assert_eq!(recovered[&later].value, make_string_value("new"));
  assert!(!recovered.contains_key(&earlier));

  let directory = TempDir::new()?;
  tokio::fs::write(directory.path().join("state.jrn.0"), &journal).await?;
  let registry = Arc::new(RetentionRegistry::new(IntWatch::new_for_testing(0)));
  let (store, _) = VersionedKVStore::new(
    directory.path(),
    "state",
    PersistentStoreConfig::default(),
    Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC))),
    registry,
    &bd_client_stats_store::Collector::default().scope("test"),
  )
  .await?;
  assert_eq!(
    store.get(Scope::FeatureFlagExposure, "later"),
    Some(&make_string_value("new"))
  );
  assert_eq!(store.get(Scope::FeatureFlagExposure, "earlier"), None);
  Ok(())
}

/// A journal full of the previous process's flags still admits the marker: the rotation that makes
/// room compacts without the flags it replaces.
#[tokio::test]
async fn process_start_fits_in_a_journal_full_of_flags() -> anyhow::Result<()> {
  let directory = TempDir::new()?;
  let clock = Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC)));
  let stats = bd_client_stats_store::Collector::default().scope("test");
  let registry = Arc::new(RetentionRegistry::new(IntWatch::new_for_testing(0)));
  let config = PersistentStoreConfig {
    initial_buffer_size: 4096,
    max_capacity_bytes: 4096,
    ..Default::default()
  };
  let open = async || {
    VersionedKVStore::new(
      directory.path(),
      "state",
      config.clone(),
      clock.clone(),
      registry.clone(),
      &stats,
    )
    .await
  };
  let (mut store, _) = open().await?;
  store
    .insert(Scope::System, "sid".to_string(), make_string_value("same"))
    .await?;
  let value = make_string_value(&"x".repeat(100));
  let mut flags = 0;
  loop {
    match store
      .insert(
        Scope::FeatureFlagExposure,
        format!("flag{flags}"),
        value.clone(),
      )
      .await
    {
      Ok(_) => flags += 1,
      Err(UpdateError::CapacityExceeded) => break,
      Err(error) => return Err(error.into()),
    }
  }
  assert!(flags > 0);

  store.start_process(ProcessStart { id: 3 }).await?;
  assert_eq!(store.persistence_mode(), crate::PersistenceMode::Persistent);
  assert_eq!(store.get(Scope::FeatureFlagExposure, "flag0"), None);
  drop(store);

  let (store, loss) = open().await?;
  assert_eq!(loss, DataLoss::None);
  assert_eq!(store.get(Scope::FeatureFlagExposure, "flag0"), None);
  assert_eq!(
    store.get(Scope::System, "sid"),
    Some(&make_string_value("same"))
  );
  assert!(store.get(Scope::System, "ps").is_some());
  Ok(())
}

#[tokio::test]
async fn reserved_key_rejects_ordinary_writes() -> anyhow::Result<()> {
  let clock = Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC)));
  let stats = bd_client_stats_store::Collector::default().scope("test");
  let mut store =
    VersionedKVStore::new_in_memory(clock, None, &stats, IntWatch::new_for_testing(0));
  assert!(
    store
      .insert(Scope::System, "ps".to_string(), make_string_value("x"))
      .await
      .is_err()
  );
  assert!(store.remove(Scope::System, "ps").await.is_err());
  let boundary = store.start_process(ProcessStart { id: 7 }).await?;
  assert_eq!(store.clear(Scope::System).await?, None);
  assert_eq!(
    store
      .get_with_timestamp(Scope::System, "ps")
      .map(|entry| entry.timestamp),
    Some(boundary)
  );
  Ok(())
}

#[tokio::test]
async fn in_memory_process_start_preserves_flags_if_the_marker_does_not_fit() -> anyhow::Result<()>
{
  let clock = Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC)));
  let stats = bd_client_stats_store::Collector::default().scope("test");
  let mut store =
    VersionedKVStore::new_in_memory(clock, Some(48), &stats, IntWatch::new_for_testing(0));
  let flag = make_string_value("on");
  store
    .insert(Scope::FeatureFlagExposure, "f".to_string(), flag.clone())
    .await?;
  assert!(matches!(
    store.start_process(ProcessStart { id: 42 }).await,
    Err(UpdateError::CapacityExceeded)
  ));
  assert_eq!(store.get(Scope::FeatureFlagExposure, "f"), Some(&flag));
  Ok(())
}

#[tokio::test]
async fn process_start_preserves_history_and_post_reset_flags_through_rotation()
-> anyhow::Result<()> {
  let directory = TempDir::new()?;
  let clock = Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC)));
  let stats = bd_client_stats_store::Collector::default().scope("test");
  let registry = Arc::new(RetentionRegistry::new(IntWatch::new_for_testing(2)));
  let retention = registry.create_handle().await;
  retention.update_retention_micros(0);
  let open = async || {
    VersionedKVStore::new(
      directory.path(),
      "state",
      PersistentStoreConfig::default(),
      clock.clone(),
      registry.clone(),
      &stats,
    )
    .await
  };
  let (mut store, _) = open().await?;
  store
    .insert(Scope::System, "sid".to_string(), make_string_value("same"))
    .await?;
  let (old_timestamp, _) = store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      make_string_value("old"),
    )
    .await?;
  store
    .insert(
      Scope::FeatureFlagExposure,
      "old-only".to_string(),
      make_string_value("old"),
    )
    .await?;
  drop(store);

  let (mut store, loss) = open().await?;
  assert_eq!(loss, DataLoss::None);
  assert_eq!(
    store.get(Scope::FeatureFlagExposure, "flag"),
    Some(&make_string_value("old"))
  );
  clock.advance(1.seconds());
  let process = ProcessStart { id: 42 };
  let boundary = store.start_process(process).await?;
  assert_eq!(store.get(Scope::FeatureFlagExposure, "flag"), None);
  let (new_timestamp, _) = store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      make_string_value("new"),
    )
    .await?;
  assert_eq!(new_timestamp, boundary);
  assert_eq!(store.start_process(process).await?, boundary);
  drop(store);

  let (mut store, loss) = open().await?;
  assert_eq!(loss, DataLoss::None);
  assert_eq!(store.get(Scope::FeatureFlagExposure, "old-only"), None);
  assert_eq!(
    store.get(Scope::FeatureFlagExposure, "flag"),
    Some(&make_string_value("new"))
  );
  let rotation = store.rotate_journal().await?;
  drop(store);
  let (store, loss) = open().await?;
  assert_eq!(loss, DataLoss::None);
  assert_eq!(
    store.get(Scope::System, "sid"),
    Some(&make_string_value("same"))
  );
  assert_eq!(store.get(Scope::FeatureFlagExposure, "old-only"), None);
  assert_eq!(
    store.get(Scope::FeatureFlagExposure, "flag"),
    Some(&make_string_value("new"))
  );

  let snapshot = rotation
    .snapshot_path
    .ok_or_else(|| anyhow::anyhow!("missing retained snapshot"))?;
  let archived = decompress_zlib(&tokio::fs::read(snapshot).await?)?;
  let compacted = tokio::fs::read(rotation.new_journal_path).await?;
  let flag = (Scope::FeatureFlagExposure, "flag".to_string());
  let history = VersionedRecovery::new(vec![(&archived, boundary), (&compacted, boundary)])?;
  assert_eq!(
    history.recover_at_timestamp(old_timestamp)?[&flag].value,
    make_string_value("old")
  );
  assert_eq!(
    history.recover_at_timestamp(boundary)?[&flag].value,
    make_string_value("new")
  );
  assert_eq!(
    history.recover_current()?[&flag].value,
    make_string_value("new")
  );
  for journal in [&archived, &compacted] {
    let changes = decode_journal(journal)?;
    assert_eq!(
      changes
        .iter()
        .filter(|change| change.scope == Scope::System && change.key == "ps")
        .count(),
      1
    );
    assert!(
      changes
        .iter()
        .all(|change| change.value.value_type.is_some())
    );
  }
  Ok(())
}

fn micros(at: time::OffsetDateTime) -> u64 {
  u64::try_from(at.unix_timestamp_nanos() / 1_000).unwrap_or_default()
}

struct ClockSetup {
  directory: TempDir,
  clock: Arc<TestTimeProvider>,
  registry: Arc<RetentionRegistry>,
  stats: bd_client_stats_store::Scope,
}

impl ClockSetup {
  fn new() -> anyhow::Result<Self> {
    Ok(Self {
      directory: TempDir::new()?,
      clock: Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC))),
      registry: Arc::new(RetentionRegistry::new(IntWatch::new_for_testing(0))),
      stats: bd_client_stats_store::Collector::default().scope("test"),
    })
  }

  async fn open(&self) -> anyhow::Result<VersionedKVStore> {
    let (store, loss) = VersionedKVStore::new(
      self.directory.path(),
      "state",
      PersistentStoreConfig::default(),
      self.clock.clone(),
      self.registry.clone(),
      &self.stats,
    )
    .await?;
    assert_eq!(loss, DataLoss::None);
    Ok(store)
  }
}

/// A frozen clock would let the marker tie the previous process's last write. It moves one
/// microsecond past it instead; later ordinary writes keep the frozen time and tie the marker.
#[tokio::test]
async fn marker_advances_past_a_frozen_clock_across_reopen() -> anyhow::Result<()> {
  let setup = ClockSetup::new()?;
  let frozen = micros(datetime!(2026-01-01 00:00:00 UTC));
  let mut store = setup.open().await?;
  let (old, _) = store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      make_string_value("old"),
    )
    .await?;
  assert_eq!(old, frozen);
  drop(store);

  let mut store = setup.open().await?;
  let marker = store.start_process(ProcessStart { id: 1 }).await?;
  assert_eq!(marker, frozen + 1);
  let (new, _) = store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      make_string_value("new"),
    )
    .await?;
  assert_eq!(new, marker);
  drop(store);

  let store = setup.open().await?;
  assert_eq!(
    store
      .get_with_timestamp(Scope::System, "ps")
      .map(|entry| entry.timestamp),
    Some(marker)
  );
  assert_eq!(
    store.get(Scope::FeatureFlagExposure, "flag"),
    Some(&make_string_value("new"))
  );
  Ok(())
}

/// A clock that went backwards across a restart still yields a marker after every earlier write,
/// while a clock ahead of the floor is used as is.
#[tokio::test]
async fn marker_follows_the_clock_or_advances_past_a_regressed_one() -> anyhow::Result<()> {
  let setup = ClockSetup::new()?;
  let mut store = setup.open().await?;
  setup.clock.advance(10.seconds());
  let (old, _) = store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      make_string_value("old"),
    )
    .await?;
  drop(store);

  setup.clock.set_time(datetime!(2026-01-01 00:00:00 UTC));
  let mut store = setup.open().await?;
  assert_eq!(store.start_process(ProcessStart { id: 1 }).await?, old + 1);
  drop(store);

  setup.clock.set_time(datetime!(2026-01-01 00:01:00 UTC));
  let mut store = setup.open().await?;
  assert_eq!(
    store.start_process(ProcessStart { id: 2 }).await?,
    micros(datetime!(2026-01-01 00:01:00 UTC))
  );
  Ok(())
}

/// Rotation drops a deleted flag whose tombstone holds the newest timestamp. The floor survives
/// the rotation, so the marker still sorts after the tombstone, and the compacted marker keeps its
/// timestamp and launch ID.
#[tokio::test]
async fn marker_floor_survives_rotation() -> anyhow::Result<()> {
  let setup = ClockSetup::new()?;
  let mut store = setup.open().await?;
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
  let process = ProcessStart { id: 5 };
  let marker = store.start_process(process).await?;
  assert_eq!(marker, tombstone + 1);

  let rotation = store.rotate_journal().await?;
  let compacted = decode_journal(&tokio::fs::read(rotation.new_journal_path).await?)?;
  let copy = compacted
    .iter()
    .find(|change| change.scope == Scope::System && change.key == "ps")
    .ok_or_else(|| anyhow::anyhow!("missing marker"))?;
  assert_eq!(copy.timestamp_micros, marker);
  assert_eq!(
    ProcessStart::from_journal_entry(copy.scope, &copy.key, &copy.value)?,
    Some(process)
  );
  Ok(())
}

/// The rotation that makes room for the marker drops the old flags. The marker still sorts after
/// them.
#[tokio::test]
async fn marker_sorts_after_flags_dropped_to_make_room() -> anyhow::Result<()> {
  let setup = ClockSetup::new()?;
  let config = PersistentStoreConfig {
    initial_buffer_size: 4096,
    max_capacity_bytes: 4096,
    ..Default::default()
  };
  let (mut store, _) = VersionedKVStore::new(
    setup.directory.path(),
    "state",
    config,
    setup.clock.clone(),
    setup.registry.clone(),
    &setup.stats,
  )
  .await?;
  let value = make_string_value(&"x".repeat(100));
  let mut newest = 0;
  for flag in 0 .. {
    setup.clock.advance(1.seconds());
    match store
      .insert(
        Scope::FeatureFlagExposure,
        format!("f{flag}"),
        value.clone(),
      )
      .await
    {
      Ok((timestamp, _)) => newest = timestamp,
      Err(UpdateError::CapacityExceeded) => break,
      Err(error) => return Err(error.into()),
    }
  }

  setup.clock.set_time(datetime!(2026-01-01 00:00:00 UTC));
  // The rejected last insert already claimed its timestamp, so the marker may sit further ahead.
  let marker = store.start_process(ProcessStart { id: 6 }).await?;
  assert!(marker > newest);
  // The marker only fit after a rotation dropped the flags: the active journal holds none.
  let mut active = None;
  for entry in std::fs::read_dir(setup.directory.path())? {
    let path = entry?.path();
    let generation = path.file_name().and_then(|name| {
      name
        .to_str()?
        .strip_prefix("state.jrn.")?
        .parse::<u64>()
        .ok()
    });
    if let Some(generation) = generation
      && active
        .as_ref()
        .is_none_or(|(current, _)| generation > *current)
    {
      active = Some((generation, path));
    }
  }
  let (_, active) = active.ok_or_else(|| anyhow::anyhow!("missing active journal"))?;
  let changes = decode_journal(&tokio::fs::read(active).await?)?;
  assert!(
    changes
      .iter()
      .all(|change| change.scope != Scope::FeatureFlagExposure)
  );
  assert!(changes.iter().any(|change| change.key == "ps"));
  assert_eq!(store.persistence_mode(), crate::PersistenceMode::Persistent);
  Ok(())
}

/// An older SDK may have compacted in arbitrary order, so the floor after reopen is the largest
/// timestamp in the journal, not the last one.
#[tokio::test]
async fn marker_floor_is_the_largest_timestamp_after_reopen() -> anyhow::Result<()> {
  let setup = ClockSetup::new()?;
  let mut journal = vec![0; 4096];
  VersionedJournal::new(
    &mut journal,
    0.8,
    setup.clock.clone(),
    [
      (
        Scope::FeatureFlagExposure,
        "flag".to_string(),
        make_string_value("on"),
        2000,
      ),
      (
        Scope::System,
        "sid".to_string(),
        make_string_value("s"),
        1000,
      ),
    ],
  )?;
  tokio::fs::write(setup.directory.path().join("state.jrn.0"), &journal).await?;
  // The clock rolled back below the flag but above the last entry.
  setup
    .clock
    .set_time(datetime!(1970-01-01 00:00:00 UTC) + 1500.microseconds());
  let mut store = setup.open().await?;
  assert_eq!(store.start_process(ProcessStart { id: 7 }).await?, 2001);
  assert_eq!(store.get(Scope::FeatureFlagExposure, "flag"), None);
  drop(store);

  // Reopen and history replay agree with the live state: the flag stays cleared.
  let store = setup.open().await?;
  assert_eq!(store.get(Scope::FeatureFlagExposure, "flag"), None);
  drop(store);
  let active = tokio::fs::read(setup.directory.path().join("state.jrn.0")).await?;
  let recovered = VersionedRecovery::new(vec![(&active, 2001)])?.recover_current()?;
  assert!(!recovered.contains_key(&(Scope::FeatureFlagExposure, "flag".to_string())));
  Ok(())
}

/// Replay resets once per launch. A later journal's copy of a marker must not clear flags written
/// after that launch. This SDK's compaction follows the copy with those flags, which would hide a
/// second reset, so the later journal here holds the copy without them.
#[test]
fn copied_marker_does_not_reset_again() -> anyhow::Result<()> {
  let (scope, key, value) = ProcessStart { id: 10 }.journal_entry();
  let flag = (Scope::FeatureFlagExposure, "flag".to_string());
  let clock = Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC)));
  let mut first = vec![0; 4096];
  VersionedJournal::new(
    &mut first,
    0.8,
    clock.clone(),
    [
      (scope, key.to_string(), value.clone(), 100),
      (flag.0, flag.1.clone(), make_string_value("v1"), 100),
    ],
  )?;
  let mut second = vec![0; 4096];
  VersionedJournal::new(
    &mut second,
    0.8,
    clock,
    [
      (scope, key.to_string(), value, 100),
      (flag.0, flag.1.clone(), make_string_value("v2"), 300),
    ],
  )?;

  let history = VersionedRecovery::new(vec![(&first, 150), (&second, 400)])?;
  assert_eq!(
    history.recover_at_timestamp(200)?[&flag].value,
    make_string_value("v1")
  );
  assert_eq!(
    history.recover_at_timestamp(300)?[&flag].value,
    make_string_value("v2")
  );
  Ok(())
}

#[test]
fn strict_timestamp_refuses_to_overflow() -> anyhow::Result<()> {
  let mut buffer = vec![0; 4096];
  let mut journal = VersionedJournal::new(
    &mut buffer,
    0.8,
    Arc::new(TestTimeProvider::new(datetime!(2026-01-01 00:00:00 UTC))),
    std::iter::empty(),
  )?;
  let (scope, key, value) = ProcessStart { id: 8 }.journal_entry();
  assert!(matches!(
    journal.insert_entry_strictly_after(scope, key, &value, u64::MAX),
    Err(UpdateError::System(_))
  ));
  assert_eq!(decode_journal(&buffer)?, []);
  Ok(())
}
