// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use crate::{InitStrategy, PersistenceMode, SYSTEM_SESSION_ID_KEY, Scope, StateReader, Store};
use bd_client_stats_store::Collector;
use bd_time::TimeProvider as _;
use bd_versioned_kv::PersistentStoreConfig;
use std::sync::Arc;
use tempfile::TempDir;
use time::macros::datetime;

struct Setup {
  _dir: TempDir,
  _time_provider: Arc<bd_time::TestTimeProvider>,
  store: Store,
}

impl Setup {
  async fn new() -> Self {
    let temp_dir = tempfile::tempdir().unwrap();
    let time_provider = Arc::new(bd_time::TestTimeProvider::new(
      datetime!(2024-01-01 00:00:00 UTC),
    ));
    let collector = bd_client_stats_store::Collector::default();
    let runtime_loader = bd_runtime::runtime::ConfigLoader::new(temp_dir.path());
    let store = Store::persistent(
      temp_dir.path(),
      PersistentStoreConfig::default(),
      time_provider.clone(),
      &runtime_loader,
      &collector.scope("test"),
    )
    .await
    .unwrap()
    .store;

    Self {
      _dir: temp_dir,
      _time_provider: time_provider,
      store,
    }
  }
}

#[tokio::test]
async fn persistence_mode_matches_store_backend() {
  let persistent = Setup::new().await;
  assert_eq!(
    persistent.store.persistence_mode().await,
    PersistenceMode::Persistent
  );

  let in_memory_dir = tempfile::tempdir().unwrap();
  let in_memory_runtime = bd_runtime::runtime::ConfigLoader::new(in_memory_dir.path());
  let in_memory_collector = bd_client_stats_store::Collector::default();
  let in_memory = Store::in_memory(
    Arc::new(bd_time::TestTimeProvider::new(
      datetime!(2024-01-01 00:00:00 UTC),
    )),
    None,
    &in_memory_runtime,
    &in_memory_collector.scope("test"),
  );
  assert_eq!(
    in_memory.persistence_mode().await,
    PersistenceMode::InMemory
  );
}

#[tokio::test]
async fn clear_scope() {
  let setup = Setup::new().await;

  setup
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag1".to_string(),
      crate::string_value("value1"),
    )
    .await
    .unwrap()
    .unwrap();
  setup
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag2".to_string(),
      crate::string_value("value2"),
    )
    .await
    .unwrap()
    .unwrap();
  setup
    .store
    .insert(
      Scope::System,
      "key1".to_string(),
      crate::string_value("global_value"),
    )
    .await
    .unwrap()
    .unwrap();

  setup.store.clear(Scope::FeatureFlagExposure).await.unwrap();

  let reader = setup.store.read().await;
  assert_eq!(reader.get(Scope::FeatureFlagExposure, "flag1"), None);
  assert_eq!(reader.get(Scope::FeatureFlagExposure, "flag2"), None);
  assert!(
    reader
      .get(Scope::System, "key1")
      .is_some_and(|v| v.has_string_value() && v.string_value() == "global_value")
  );
}

#[tokio::test]
async fn iter_scope() {
  let setup = Setup::new().await;

  setup
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag1".to_string(),
      crate::string_value("value1"),
    )
    .await
    .unwrap()
    .unwrap();
  setup
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag2".to_string(),
      crate::string_value("value2"),
    )
    .await
    .unwrap()
    .unwrap();
  setup
    .store
    .insert(
      Scope::System,
      "key1".to_string(),
      crate::string_value("global_value"),
    )
    .await
    .unwrap()
    .unwrap();

  let reader = setup.store.read().await;
  let items: std::collections::HashMap<_, _> = reader
    .iter()
    .filter(|entry| entry.scope == Scope::FeatureFlagExposure)
    .map(|entry| (entry.key.clone(), entry.value))
    .collect();

  assert_eq!(items.len(), 2);
  assert!(
    items
      .get("flag1")
      .is_some_and(|v| v.has_string_value() && v.string_value() == "value1")
  );
  assert!(
    items
      .get("flag2")
      .is_some_and(|v| v.has_string_value() && v.string_value() == "value2")
  );
  assert_eq!(items.get("key1"), None);
}

#[tokio::test]
async fn iter_empty_scope() {
  let setup = Setup::new().await;

  let reader = setup.store.read().await;
  let count = reader
    .iter()
    .filter(|entry| entry.scope == Scope::FeatureFlagExposure)
    .count();

  assert_eq!(count, 0);
}

#[tokio::test]
async fn large_value() {
  // Use a larger config to accommodate the large value
  let temp_dir = tempfile::tempdir().unwrap();
  let time_provider = Arc::new(bd_time::TestTimeProvider::new(
    datetime!(2024-01-01 00:00:00 UTC),
  ));
  let config = PersistentStoreConfig {
    initial_buffer_size: 1024 * 1024,
    max_capacity_bytes: 10 * 1024 * 1024,
    ..Default::default()
  };
  let runtime_loader = bd_runtime::runtime::ConfigLoader::new(temp_dir.path());
  let store = Store::persistent(
    temp_dir.path(),
    config,
    time_provider.clone(),
    &runtime_loader,
    &Collector::default().scope("test"),
  )
  .await
  .unwrap()
  .store;

  let large_value = "x".repeat(10_000);
  store
    .insert(
      Scope::FeatureFlagExposure,
      "large".to_string(),
      crate::string_value(large_value.clone()),
    )
    .await
    .unwrap()
    .unwrap();

  let reader = store.read().await;
  let value = reader.get(Scope::FeatureFlagExposure, "large");
  assert!(value.is_some());
  assert!(value.unwrap().has_string_value());
  assert_eq!(value.unwrap().string_value(), large_value);
}

#[tokio::test]
async fn ephemeral_scopes_cleared_on_restart() {
  let temp_dir = tempfile::tempdir().unwrap();
  let time_provider = Arc::new(bd_time::TestTimeProvider::new(
    datetime!(2024-01-01 00:00:00 UTC),
  ));
  let scope = Collector::default().scope("test");
  let runtime_loader = bd_runtime::runtime::ConfigLoader::new(temp_dir.path());

  // First process: write state and verify snapshot on creation is empty
  {
    let result = Store::persistent(
      temp_dir.path(),
      PersistentStoreConfig::default(),
      time_provider.clone(),
      &runtime_loader,
      &scope,
    )
    .await
    .unwrap();
    let store = result.store;
    let prev_snapshot = result.previous_state;

    // First run should have empty snapshot
    assert!(prev_snapshot.is_empty());

    // Insert some values
    store
      .insert(
        Scope::FeatureFlagExposure,
        "flag1".to_string(),
        crate::string_value("value1"),
      )
      .await
      .unwrap()
      .unwrap();
    store
      .insert(
        Scope::FeatureFlagExposure,
        "flag2".to_string(),
        crate::string_value("value2"),
      )
      .await
      .unwrap()
      .unwrap();

    // Verify they're present
    let reader = store.read().await;
    assert!(
      reader
        .get(Scope::FeatureFlagExposure, "flag1")
        .is_some_and(|v| v.has_string_value() && v.string_value() == "value1")
    );
    assert!(
      reader
        .get(Scope::FeatureFlagExposure, "flag2")
        .is_some_and(|v| v.has_string_value() && v.string_value() == "value2")
    );
  }

  // Second process: state should be cleared but snapshot should have previous data
  {
    let result = Store::persistent(
      temp_dir.path(),
      PersistentStoreConfig::default(),
      time_provider.clone(),
      &runtime_loader,
      &Collector::default().scope("test"),
    )
    .await
    .unwrap();
    let store = result.store;
    let prev_snapshot = result.previous_state;

    // Snapshot should contain previous process's data
    assert_eq!(
      prev_snapshot
        .iter()
        .filter(|(scope, ..)| *scope == Scope::FeatureFlagExposure)
        .count(),
      2
    );
    assert!(
      prev_snapshot
        .get(Scope::FeatureFlagExposure, "flag1")
        .is_some_and(
          |entry| entry.value.has_string_value() && entry.value.string_value() == "value1"
        )
    );
    assert!(
      prev_snapshot
        .get(Scope::FeatureFlagExposure, "flag2")
        .is_some_and(
          |entry| entry.value.has_string_value() && entry.value.string_value() == "value2"
        )
    );

    // But current store should be empty (ephemeral scopes cleared)
    let reader = store.read().await;
    assert_eq!(reader.get(Scope::FeatureFlagExposure, "flag1"), None);
    assert_eq!(reader.get(Scope::FeatureFlagExposure, "flag2"), None);
  }
}

#[tokio::test]
async fn system_scope_persists_on_restart() {
  let temp_dir = tempfile::tempdir().unwrap();
  let time_provider = Arc::new(bd_time::TestTimeProvider::new(
    datetime!(2024-01-01 00:00:00 UTC),
  ));
  let scope = Collector::default().scope("test");
  let runtime_loader = bd_runtime::runtime::ConfigLoader::new(temp_dir.path());

  {
    let result = Store::persistent(
      temp_dir.path(),
      PersistentStoreConfig::default(),
      time_provider.clone(),
      &runtime_loader,
      &scope,
    )
    .await
    .unwrap();
    let store = result.store;

    store
      .insert(
        Scope::System,
        SYSTEM_SESSION_ID_KEY.to_string(),
        crate::string_value("session-1"),
      )
      .await
      .unwrap()
      .unwrap();
  }

  {
    let result = Store::persistent(
      temp_dir.path(),
      PersistentStoreConfig::default(),
      time_provider.clone(),
      &runtime_loader,
      &Collector::default().scope("test"),
    )
    .await
    .unwrap();
    let store = result.store;
    let prev_snapshot = result.previous_state;

    assert!(
      prev_snapshot
        .get(Scope::System, SYSTEM_SESSION_ID_KEY)
        .is_some_and(
          |entry| entry.value.has_string_value() && entry.value.string_value() == "session-1"
        )
    );

    let reader = store.read().await;
    assert!(
      reader
        .get(Scope::System, SYSTEM_SESSION_ID_KEY)
        .is_some_and(|value| value.has_string_value() && value.string_value() == "session-1")
    );
  }
}

#[tokio::test]
async fn session_id_persists_while_ephemeral_scopes_clear() {
  let temp_dir = tempfile::tempdir().unwrap();
  let time_provider = Arc::new(bd_time::TestTimeProvider::new(
    datetime!(2024-01-01 00:00:00 UTC),
  ));
  let scope = Collector::default().scope("test");
  let runtime_loader = bd_runtime::runtime::ConfigLoader::new(temp_dir.path());

  {
    let result = Store::persistent(
      temp_dir.path(),
      PersistentStoreConfig::default(),
      time_provider.clone(),
      &runtime_loader,
      &scope,
    )
    .await
    .unwrap();
    let store = result.store;

    store
      .insert(
        Scope::FeatureFlagExposure,
        "flag1".to_string(),
        crate::string_value("value1"),
      )
      .await
      .unwrap()
      .unwrap();
    store
      .insert(
        Scope::System,
        SYSTEM_SESSION_ID_KEY.to_string(),
        crate::string_value("session-1"),
      )
      .await
      .unwrap()
      .unwrap();
  }

  {
    let result = Store::persistent(
      temp_dir.path(),
      PersistentStoreConfig::default(),
      time_provider.clone(),
      &runtime_loader,
      &Collector::default().scope("test"),
    )
    .await
    .unwrap();
    let store = result.store;
    let prev_snapshot = result.previous_state;

    assert!(
      prev_snapshot
        .get(Scope::System, SYSTEM_SESSION_ID_KEY)
        .is_some_and(
          |entry| entry.value.has_string_value() && entry.value.string_value() == "session-1"
        )
    );

    let reader = store.read().await;
    assert_eq!(reader.get(Scope::FeatureFlagExposure, "flag1"), None);
    assert!(
      reader
        .get(Scope::System, SYSTEM_SESSION_ID_KEY)
        .is_some_and(|value| value.has_string_value() && value.string_value() == "session-1")
    );
  }
}

#[tokio::test]
async fn fallback_to_in_memory_on_invalid_directory() {
  // Try to create a store with an invalid path (e.g., a file instead of a directory)
  let temp_file = tempfile::NamedTempFile::new().unwrap();
  let time_provider = Arc::new(bd_time::TestTimeProvider::new(
    datetime!(2024-01-01 00:00:00 UTC),
  ));

  let runtime_loader = bd_runtime::runtime::ConfigLoader::new(temp_file.path());
  let result = Store::persistent_or_fallback(
    temp_file.path(),
    PersistentStoreConfig::default(),
    time_provider,
    &runtime_loader,
    &Collector::default().scope("test"),
  )
  .await;
  let store = result.store;

  // Should have fallen back to in-memory
  assert!(result.fallback_occurred);
  assert!(result.data_loss.is_none());
  assert!(result.previous_state.is_empty());
  assert_eq!(result.retention_registry.max_snapshot_count(), None);

  // Verify in-memory store works correctly
  store
    .insert(
      Scope::FeatureFlagExposure,
      "test_flag".to_string(),
      crate::string_value("test_value"),
    )
    .await
    .unwrap()
    .unwrap();

  let reader = store.read().await;
  assert!(
    reader
      .get(Scope::FeatureFlagExposure, "test_flag")
      .is_some_and(|v| v.has_string_value() && v.string_value() == "test_value")
  );
}

#[tokio::test]
async fn from_strategy_in_memory_only() {
  let temp_dir = tempfile::tempdir().unwrap();
  let time_provider = Arc::new(bd_time::TestTimeProvider::new(
    datetime!(2024-01-01 00:00:00 UTC),
  ));

  let runtime_loader = bd_runtime::runtime::ConfigLoader::new(temp_dir.path());
  let result = Store::from_strategy(
    temp_dir.path(),
    PersistentStoreConfig::default(),
    time_provider,
    &runtime_loader,
    InitStrategy::InMemoryOnly,
    &Collector::default().scope("test"),
  )
  .await;

  // Should create an in-memory store
  assert!(!result.fallback_occurred);
  assert!(result.data_loss.is_none());
  assert!(result.previous_state.is_empty());
  assert_eq!(result.retention_registry.max_snapshot_count(), None);

  // Verify store works
  result
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      crate::string_value("value"),
    )
    .await
    .unwrap()
    .unwrap();

  let reader = result.store.read().await;
  assert!(
    reader
      .get(Scope::FeatureFlagExposure, "flag")
      .is_some_and(|v| v.has_string_value() && v.string_value() == "value")
  );
}

#[tokio::test]
async fn from_strategy_persistent_with_fallback() {
  let temp_dir = tempfile::tempdir().unwrap();
  let time_provider = Arc::new(bd_time::TestTimeProvider::new(
    datetime!(2024-01-01 00:00:00 UTC),
  ));

  let runtime_loader = bd_runtime::runtime::ConfigLoader::new(temp_dir.path());
  let result = Store::from_strategy(
    temp_dir.path(),
    PersistentStoreConfig::default(),
    time_provider,
    &runtime_loader,
    InitStrategy::PersistentWithFallback,
    &Collector::default().scope("test"),
  )
  .await;

  // Should create a persistent store successfully
  assert!(!result.fallback_occurred);
  assert!(result.data_loss.is_some());
  assert!(result.previous_state.is_empty());

  // Verify store works
  result
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      crate::string_value("value"),
    )
    .await
    .unwrap()
    .unwrap();

  let reader = result.store.read().await;
  assert!(
    reader
      .get(Scope::FeatureFlagExposure, "flag")
      .is_some_and(|v| v.has_string_value() && v.string_value() == "value")
  );
}

#[tokio::test]
async fn from_strategy_persistent_with_fallback_on_failure() {
  // Use an invalid path to trigger fallback
  let temp_file = tempfile::NamedTempFile::new().unwrap();
  let time_provider = Arc::new(bd_time::TestTimeProvider::new(
    datetime!(2024-01-01 00:00:00 UTC),
  ));

  let runtime_loader = bd_runtime::runtime::ConfigLoader::new(temp_file.path());
  let result = Store::from_strategy(
    temp_file.path(),
    PersistentStoreConfig::default(),
    time_provider,
    &runtime_loader,
    InitStrategy::PersistentWithFallback,
    &Collector::default().scope("test"),
  )
  .await;

  // Should fall back to in-memory
  assert!(result.fallback_occurred);
  assert!(result.data_loss.is_none());
  assert!(result.previous_state.is_empty());

  // Verify in-memory store works
  result
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      crate::string_value("value"),
    )
    .await
    .unwrap();

  let reader = result.store.read().await;
  assert!(
    reader
      .get(Scope::FeatureFlagExposure, "flag")
      .is_some_and(|v| v.has_string_value() && v.string_value() == "value")
  );
}

#[tokio::test]
async fn insert_returns_inserted_state_change() {
  let setup = Setup::new().await;

  let change = setup
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "new_flag".to_string(),
      crate::string_value("new_value"),
    )
    .await
    .unwrap()
    .unwrap();

  assert_eq!(change.scope, Scope::FeatureFlagExposure);
  assert_eq!(change.key, "new_flag");
  assert_eq!(
    change.change_type,
    crate::StateChangeType::Inserted {
      value: crate::string_value("new_value"),
    }
  );
}

#[tokio::test]
async fn insert_returns_updated_state_change() {
  let setup = Setup::new().await;

  // First insert
  setup
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      crate::string_value("old_value"),
    )
    .await
    .unwrap()
    .unwrap();

  // Second insert (update)
  let change = setup
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      crate::string_value("new_value"),
    )
    .await
    .unwrap()
    .unwrap();

  assert_eq!(change.scope, Scope::FeatureFlagExposure);
  assert_eq!(change.key, "flag");
  assert_eq!(
    change.change_type,
    crate::StateChangeType::Updated {
      old_value: crate::string_value("old_value"),
      new_value: crate::string_value("new_value"),
    }
  );
}

#[tokio::test]
async fn insert_returns_no_change_when_value_unchanged() {
  let setup = Setup::new().await;

  // First insert
  setup
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      crate::string_value("same_value"),
    )
    .await
    .unwrap()
    .unwrap();

  // Second insert with same value
  let change = setup
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      crate::string_value("same_value"),
    )
    .await
    .unwrap();

  assert!(change.is_none());
}

#[tokio::test]
async fn remove_returns_removed_state_change() {
  let setup = Setup::new().await;

  // Insert a value first
  setup
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag".to_string(),
      crate::string_value("value"),
    )
    .await
    .unwrap()
    .unwrap();

  // Remove it
  let change = setup
    .store
    .remove(Scope::FeatureFlagExposure, "flag")
    .await
    .unwrap()
    .unwrap();

  assert_eq!(change.scope, Scope::FeatureFlagExposure);
  assert_eq!(change.key, "flag");
  assert_eq!(
    change.change_type,
    crate::StateChangeType::Removed {
      old_value: crate::string_value("value"),
    }
  );

  // Verify it's actually removed
  let reader = setup.store.read().await;
  assert_eq!(reader.get(Scope::FeatureFlagExposure, "flag"), None);
}

#[tokio::test]
async fn remove_returns_no_change_for_nonexistent_key() {
  let setup = Setup::new().await;

  let change = setup
    .store
    .remove(Scope::FeatureFlagExposure, "nonexistent")
    .await
    .unwrap();

  assert!(change.is_none());
}

#[tokio::test]
async fn extend_inserts_multiple_values() {
  let setup = Setup::new().await;

  // First insert one value
  setup
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "existing".to_string(),
      crate::string_value("old"),
    )
    .await
    .unwrap()
    .unwrap();

  // Extend with multiple values, including updating the existing one
  setup
    .store
    .extend(
      Scope::FeatureFlagExposure,
      vec![
        ("new1".to_string(), crate::string_value("value1")),
        ("existing".to_string(), crate::string_value("updated")),
        ("new2".to_string(), crate::string_value("value2")),
      ],
    )
    .await
    .unwrap();

  // Verify all values were set correctly
  let reader = setup.store.read().await;
  assert!(
    reader
      .get(Scope::FeatureFlagExposure, "new1")
      .is_some_and(|v| v.has_string_value() && v.string_value() == "value1")
  );
  assert!(
    reader
      .get(Scope::FeatureFlagExposure, "existing")
      .is_some_and(|v| v.has_string_value() && v.string_value() == "updated")
  );
  assert!(
    reader
      .get(Scope::FeatureFlagExposure, "new2")
      .is_some_and(|v| v.has_string_value() && v.string_value() == "value2")
  );
}

#[tokio::test]
async fn clear_returns_all_removed_state_changes() {
  let setup = Setup::new().await;

  // Insert multiple values in different scopes
  setup
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag1".to_string(),
      crate::string_value("value1"),
    )
    .await
    .unwrap()
    .unwrap();
  setup
    .store
    .insert(
      Scope::FeatureFlagExposure,
      "flag2".to_string(),
      crate::string_value("value2"),
    )
    .await
    .unwrap()
    .unwrap();
  setup
    .store
    .insert(
      Scope::System,
      "key1".to_string(),
      crate::string_value("global_value"),
    )
    .await
    .unwrap()
    .unwrap();

  // Clear FeatureFlag scope
  let changes = setup.store.clear(Scope::FeatureFlagExposure).await.unwrap();

  // Should have 2 removed changes (flag1 and flag2)
  assert_eq!(changes.changes.len(), 2);

  let keys: std::collections::HashSet<_> = changes.changes.iter().map(|c| c.key.as_str()).collect();
  assert!(keys.contains("flag1"));
  assert!(keys.contains("flag2"));

  // All changes should be removals
  for change in &changes.changes {
    assert_eq!(change.scope, Scope::FeatureFlagExposure);
    assert!(matches!(
      change.change_type,
      crate::StateChangeType::Removed { .. }
    ));
  }

  // Verify FeatureFlag scope is cleared but System remains
  let reader = setup.store.read().await;
  assert_eq!(reader.get(Scope::FeatureFlagExposure, "flag1"), None);
  assert_eq!(reader.get(Scope::FeatureFlagExposure, "flag2"), None);
  assert!(
    reader
      .get(Scope::System, "key1")
      .is_some_and(|v| v.has_string_value() && v.string_value() == "global_value")
  );
}

#[tokio::test]
async fn clear_empty_scope_returns_empty_changes() {
  let setup = Setup::new().await;

  let changes = setup.store.clear(Scope::FeatureFlagExposure).await.unwrap();

  assert_eq!(changes.changes.len(), 0);
}

#[tokio::test]
async fn last_change_micros_starts_at_zero() {
  let setup = Setup::new().await;

  assert_eq!(setup.store.last_change_micros(), 0);
}

#[tokio::test]
async fn last_change_micros_updated_on_insert() {
  let temp_dir = tempfile::tempdir().unwrap();
  let t1 = datetime!(2024-01-01 00:00:01 UTC);
  let time_provider = Arc::new(bd_time::TestTimeProvider::new(t1));
  let runtime_loader = bd_runtime::runtime::ConfigLoader::new(temp_dir.path());
  let store = Store::persistent(
    temp_dir.path(),
    PersistentStoreConfig::default(),
    time_provider.clone(),
    &runtime_loader,
    &Collector::default().scope("test"),
  )
  .await
  .unwrap()
  .store;

  store
    .insert(Scope::System, "k".to_string(), crate::string_value("v"))
    .await
    .unwrap();

  let expected_micros =
    t1.unix_timestamp().cast_unsigned() * 1_000_000 + u64::from(t1.microsecond());
  assert_eq!(store.last_change_micros(), expected_micros);
}

#[tokio::test]
async fn last_change_micros_not_updated_on_noop_insert() {
  let temp_dir = tempfile::tempdir().unwrap();
  let t1 = datetime!(2024-01-01 00:00:01 UTC);
  let time_provider = Arc::new(bd_time::TestTimeProvider::new(t1));
  let runtime_loader = bd_runtime::runtime::ConfigLoader::new(temp_dir.path());
  let store = Store::persistent(
    temp_dir.path(),
    PersistentStoreConfig::default(),
    time_provider.clone(),
    &runtime_loader,
    &Collector::default().scope("test"),
  )
  .await
  .unwrap()
  .store;

  store
    .insert(Scope::System, "k".to_string(), crate::string_value("v"))
    .await
    .unwrap();
  let after_first = store.last_change_micros();

  // Advance time so a real change would produce a different timestamp.
  time_provider.advance(time::Duration::seconds(10));

  // Inserting the same value is a no-op: last_change_micros must not advance.
  store
    .insert(Scope::System, "k".to_string(), crate::string_value("v"))
    .await
    .unwrap();

  assert_eq!(store.last_change_micros(), after_first);
}

#[tokio::test]
async fn last_change_micros_updated_on_remove() {
  let temp_dir = tempfile::tempdir().unwrap();
  let t1 = datetime!(2024-06-15 12:00:00 UTC);
  let time_provider = Arc::new(bd_time::TestTimeProvider::new(t1));
  let runtime_loader = bd_runtime::runtime::ConfigLoader::new(temp_dir.path());
  let store = Store::persistent(
    temp_dir.path(),
    PersistentStoreConfig::default(),
    time_provider.clone(),
    &runtime_loader,
    &Collector::default().scope("test"),
  )
  .await
  .unwrap()
  .store;

  store
    .insert(Scope::System, "k".to_string(), crate::string_value("v"))
    .await
    .unwrap();

  // Advance time before the remove so we can distinguish insert vs remove timestamps.
  time_provider.advance(time::Duration::seconds(5));
  let t2 = time_provider.now();

  store.remove(Scope::System, "k").await.unwrap().unwrap();

  let expected_micros =
    t2.unix_timestamp().cast_unsigned() * 1_000_000 + u64::from(t2.microsecond());
  assert_eq!(store.last_change_micros(), expected_micros);
}

#[tokio::test]
async fn last_change_micros_never_decreases() {
  let temp_dir = tempfile::tempdir().unwrap();
  let t2 = datetime!(2024-01-01 00:00:02 UTC);
  let t1 = datetime!(2024-01-01 00:00:01 UTC);
  let time_provider = Arc::new(bd_time::TestTimeProvider::new(t2));
  let runtime_loader = bd_runtime::runtime::ConfigLoader::new(temp_dir.path());
  let store = Store::persistent(
    temp_dir.path(),
    PersistentStoreConfig::default(),
    time_provider.clone(),
    &runtime_loader,
    &Collector::default().scope("test"),
  )
  .await
  .unwrap()
  .store;

  store
    .insert(Scope::System, "k1".to_string(), crate::string_value("v"))
    .await
    .unwrap();
  let after_t2 = store.last_change_micros();

  // Rewind the time provider to an earlier point.
  time_provider.set_time(t1);

  store
    .insert(Scope::System, "k2".to_string(), crate::string_value("v"))
    .await
    .unwrap();

  // last_change_micros must not go backward.
  assert_eq!(store.last_change_micros(), after_t2);
}

struct ProcessStartSetup {
  state_dir: TempDir,
  _runtime_dir: TempDir,
  runtime_loader: Arc<bd_runtime::runtime::ConfigLoader>,
  time_provider: Arc<bd_time::TestTimeProvider>,
}

impl ProcessStartSetup {
  async fn new(marker_enabled: Option<bool>) -> Self {
    let runtime_dir = tempfile::tempdir().unwrap();
    let runtime_loader = bd_runtime::runtime::ConfigLoader::new(runtime_dir.path());
    if let Some(enabled) = marker_enabled {
      runtime_loader
        .update_snapshot(bd_proto::protos::client::api::RuntimeUpdate {
          version_nonce: "process-start".to_string(),
          runtime: Some(bd_proto::protos::client::runtime::Runtime {
            values: [(
              "state.process_start_marker_enabled".to_string(),
              bd_proto::protos::client::runtime::runtime::Value {
                type_: Some(
                  bd_proto::protos::client::runtime::runtime::value::Type::BoolValue(enabled),
                ),
                ..Default::default()
              },
            )]
            .into(),
            ..Default::default()
          })
          .into(),
          ..Default::default()
        })
        .await
        .unwrap();
    } else {
      runtime_loader.try_load_persisted_config().await;
    }
    Self {
      state_dir: tempfile::tempdir().unwrap(),
      _runtime_dir: runtime_dir,
      runtime_loader,
      time_provider: Arc::new(bd_time::TestTimeProvider::new(
        datetime!(2024-01-01 00:00:00 UTC),
      )),
    }
  }

  async fn launch(&self, id: u128) -> crate::StoreInitWithFallbackResult {
    let result = Store::from_runtime(
      self.state_dir.path(),
      self.time_provider.clone(),
      &self.runtime_loader,
      &Collector::default().scope("test"),
      crate::ProcessStart { id },
    )
    .await;
    assert!(!result.fallback_occurred);
    result
  }

  fn journal(&self) -> Vec<bd_versioned_kv::DecodedStateChange> {
    let path = std::fs::read_dir(self.state_dir.path())
      .unwrap()
      .map(|entry| entry.unwrap().path())
      .find(|path| {
        path
          .file_name()
          .is_some_and(|name| name.to_string_lossy().starts_with("state.jrn."))
      })
      .unwrap();
    bd_versioned_kv::decode_journal(&std::fs::read(path).unwrap()).unwrap()
  }
}

async fn first_launch_state(setup: &ProcessStartSetup) {
  let store = setup.launch(1).await.store;
  store
    .insert(
      Scope::System,
      SYSTEM_SESSION_ID_KEY.to_string(),
      crate::string_value("session"),
    )
    .await
    .unwrap();
  for flag in ["a", "b", "c"] {
    store
      .insert(
        Scope::FeatureFlagExposure,
        flag.to_string(),
        crate::string_value("old"),
      )
      .await
      .unwrap();
  }
}

#[tokio::test]
async fn process_start_marker_replaces_flag_deletions() {
  // The marker is on by default.
  let setup = ProcessStartSetup::new(None).await;
  first_launch_state(&setup).await;
  let changes_before = setup.journal().len();

  let result = setup.launch(0xabc).await;
  assert_eq!(
    result
      .previous_state
      .iter()
      .filter(|(scope, ..)| *scope == Scope::FeatureFlagExposure)
      .count(),
    3
  );
  let store = result.store;
  assert!(store.last_change_micros() > 0);
  {
    let reader = store.read().await;
    assert_eq!(reader.get(Scope::FeatureFlagExposure, "a"), None);
    assert_eq!(
      reader.get(Scope::System, SYSTEM_SESSION_ID_KEY),
      Some(&crate::string_value("session"))
    );
  }

  // The reset is one appended marker, not a deletion per flag.
  let journal = setup.journal();
  assert_eq!(journal.len(), changes_before + 1);
  let marker = journal.last().unwrap();
  assert_eq!(
    crate::ProcessStart::from_journal_entry(marker.scope, &marker.key, &marker.value).unwrap(),
    Some(crate::ProcessStart { id: 0xabc })
  );
  assert!(
    journal
      .iter()
      .all(|change| change.value.value_type.is_some())
  );

  // A flag written after the marker survives the next open; earlier flags stay cleared.
  store
    .insert(
      Scope::FeatureFlagExposure,
      "b".to_string(),
      crate::string_value("new"),
    )
    .await
    .unwrap();
  drop(store);
  let result = setup.launch(0xdef).await;
  assert_eq!(
    result.previous_state.get(Scope::FeatureFlagExposure, "a"),
    None
  );
  assert_eq!(
    result
      .previous_state
      .get(Scope::FeatureFlagExposure, "b")
      .map(|entry| &entry.value),
    Some(&crate::string_value("new"))
  );
  assert_eq!(
    result
      .store
      .read()
      .await
      .get(Scope::FeatureFlagExposure, "b"),
    None
  );
}

#[tokio::test]
async fn process_start_marker_disabled_deletes_each_flag() {
  {
    let setup = ProcessStartSetup::new(Some(false)).await;
    first_launch_state(&setup).await;
    let changes_before = setup.journal().len();

    let result = setup.launch(0xabc).await;
    assert_eq!(
      result
        .store
        .read()
        .await
        .get(Scope::FeatureFlagExposure, "a"),
      None
    );
    let journal = setup.journal();
    let reset = &journal[changes_before ..];
    assert_eq!(reset.len(), 3);
    assert!(reset.iter().all(|change| {
      change.scope == Scope::FeatureFlagExposure && change.value.value_type.is_none()
    }));
    assert!(
      journal
        .iter()
        .all(|change| !crate::ProcessStart::is_reserved(change.scope, &change.key))
    );
  }
}

#[tokio::test]
async fn process_start_key_is_reserved() {
  let setup = ProcessStartSetup::new(Some(true)).await;
  let store = setup.launch(0xabc).await.store;
  let marker = store.read().await.get(Scope::System, "ps").cloned();
  assert!(marker.is_some());
  // No flags were dropped, so the marker alone is not reported as a change.
  assert_eq!(store.last_change_micros(), 0);

  assert!(
    store
      .insert(
        Scope::System,
        "ps".to_string(),
        crate::string_value("server")
      )
      .await
      .is_err()
  );
  assert!(store.remove(Scope::System, "ps").await.is_err());
  assert!(
    store
      .extend(
        Scope::System,
        [("ps".to_string(), crate::string_value("x"))]
      )
      .await
      .is_err()
  );
  store
    .insert(
      Scope::System,
      "other".to_string(),
      crate::string_value("value"),
    )
    .await
    .unwrap();
  store.clear(Scope::System).await.unwrap();

  assert_eq!(store.persistence_mode().await, PersistenceMode::Persistent);
  let reader = store.read().await;
  assert_eq!(reader.get(Scope::System, "other"), None);
  assert_eq!(reader.get(Scope::System, "ps"), marker.as_ref());
}
