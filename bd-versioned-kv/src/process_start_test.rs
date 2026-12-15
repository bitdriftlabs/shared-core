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
