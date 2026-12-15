// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#![deny(
  clippy::expect_used,
  clippy::panic,
  clippy::todo,
  clippy::unimplemented,
  clippy::unreachable,
  clippy::unwrap_used
)]

#[cfg(test)]
#[path = "./lib_test.rs"]
mod tests;

pub mod test;

pub use self::InitStrategy::{InMemoryOnly, PersistentWithFallback};
use ahash::AHashMap;
use bd_proto::protos::logging::payload::data::Data_type;
use bd_runtime::runtime::ConfigLoader;
use bd_time::{OffsetDateTimeExt, TimeProvider};
use bd_versioned_kv::{DataLoss, ScopedMaps, StateValue};
pub use bd_versioned_kv::{
  PersistenceMode,
  PersistentStoreConfig,
  ProcessStart,
  RetentionHandle,
  RetentionRegistry,
  Scope,
  StateValue as Value,
  Value_type,
};
use itertools::Itertools as _;
use std::borrow::Cow;
use std::path::Path;
use std::sync::Arc;
use time::OffsetDateTime;
use tokio::sync::RwLock;

/// The key used for storing the current system session ID in the state store.
pub const SYSTEM_SESSION_ID_KEY: &str = "sid";

/// The key used for storing the current entity ID in the state store.
pub const ENTITY_ID_KEY: &str = "entity_id";

/// The key used for storing the memory pressure level in the state store.
pub const MEMORY_PRESSURE_LEVEL_KEY: &str = "memory_pressure_level";

/// Creates a `StateValue` from a string.
#[must_use]
pub fn string_value(s: impl Into<String>) -> Value {
  Value {
    value_type: Value_type::StringValue(s.into()).into(),
    ..Default::default()
  }
}

/// Creates a `StateValue` from an integer.
#[must_use]
pub fn int_value(i: i64) -> Value {
  Value {
    value_type: Value_type::IntValue(i).into(),
    ..Default::default()
  }
}

/// Creates a `StateValue` from a double.
#[must_use]
pub fn double_value(d: f64) -> Value {
  Value {
    value_type: Value_type::DoubleValue(d).into(),
    ..Default::default()
  }
}

/// Creates a `StateValue` from a boolean.
#[must_use]
pub fn bool_value(b: bool) -> Value {
  Value {
    value_type: Value_type::BoolValue(b).into(),
    ..Default::default()
  }
}

/// Returns a scalar state value as a string, omitting binary and structured data.
#[must_use]
pub fn state_value_as_cow(value: &Value) -> Option<Cow<'_, str>> {
  match value.value_type {
    Some(Value_type::StringValue(ref value)) => Some(Cow::Borrowed(value.as_str())),
    Some(Value_type::IntValue(value)) => Some(Cow::Owned(value.to_string())),
    Some(Value_type::DoubleValue(value)) => Some(Cow::Owned(value.to_string())),
    Some(Value_type::BoolValue(true)) => Some(Cow::Borrowed("true")),
    Some(Value_type::BoolValue(false)) => Some(Cow::Borrowed("false")),
    Some(Value_type::Data(ref data)) => match data.data_type.as_ref()? {
      Data_type::StringData(value) => Some(Cow::Borrowed(value.as_str())),
      Data_type::IntData(value) => Some(Cow::Owned(value.to_string())),
      Data_type::SintData(value) => Some(Cow::Owned(value.to_string())),
      Data_type::DoubleData(value) => Some(Cow::Owned(value.to_string())),
      Data_type::BoolData(true) => Some(Cow::Borrowed("true")),
      Data_type::BoolData(false) => Some(Cow::Borrowed("false")),
      Data_type::BinaryData(_) | Data_type::MapData(_) | Data_type::ArrayData(_) => None,
    },
    None => None,
  }
}

/// A timestamped state value, used in snapshots.
pub type TimestampedStateValue = (String, OffsetDateTime);

/// A map of keys to timestamped values for a single scope.
pub type ScopedStateMap = AHashMap<String, TimestampedStateValue>;

//
// StateChangeType
//

/// The type of state change that occurred.
#[derive(Debug, Clone, PartialEq)]
pub enum StateChangeType {
  /// A new key was inserted
  Inserted { value: StateValue },
  /// An existing key was updated
  Updated {
    old_value: StateValue,
    new_value: StateValue,
  },
  /// A key was removed
  Removed { old_value: StateValue },
}

//
// StateChange
//

/// Information about a state change operation.
#[derive(Debug, Clone, PartialEq)]
pub struct StateChange {
  pub scope: Scope,
  // TODO(snowp): Ideally we could return &str but avoid copies in this path, but in order to do
  // that we need to extend the lifetime of the write lock such that we can return the &str
  // references safely. For now we copy the strings but we could optimize this later if needed.
  pub key: String,
  pub change_type: StateChangeType,
  pub timestamp: OffsetDateTime,
}

impl StateChange {
  /// Creates a `StateChange` for an inserted value.
  #[must_use]
  pub fn inserted(
    scope: Scope,
    key: impl Into<String>,
    value: StateValue,
    timestamp: OffsetDateTime,
  ) -> Self {
    Self {
      scope,
      key: key.into(),
      change_type: StateChangeType::Inserted { value },
      timestamp,
    }
  }

  /// Creates a `StateChange` for an updated value.
  #[must_use]
  pub fn updated(
    scope: Scope,
    key: impl Into<String>,
    old_value: StateValue,
    new_value: StateValue,
    timestamp: OffsetDateTime,
  ) -> Self {
    Self {
      scope,
      key: key.into(),
      change_type: StateChangeType::Updated {
        old_value,
        new_value,
      },
      timestamp,
    }
  }

  /// Creates a `StateChange` for a removed value.
  #[must_use]
  pub fn removed(
    scope: Scope,
    key: impl Into<String>,
    old_value: StateValue,
    timestamp: OffsetDateTime,
  ) -> Self {
    Self {
      scope,
      key: key.into(),
      change_type: StateChangeType::Removed { old_value },
      timestamp,
    }
  }
}

//
// StateChanges
//

/// Result of operations that may modify multiple keys.
#[derive(Debug, Clone, Default)]
pub struct StateChanges {
  pub changes: Vec<StateChange>,
}

//
// StoreInitResult
//

/// Result of initializing a Store with persistent storage.
///
/// Contains the initialized store, data loss information from loading persisted state,
/// and a snapshot of the previous process's state (captured before clearing ephemeral scopes).
pub struct StoreInitResult {
  /// The initialized store with ephemeral scopes cleared
  pub store: Store,
  /// Information about any data loss detected when loading the persisted state
  pub data_loss: DataLoss,
  /// Snapshot of state from the previous process, captured before clearing ephemeral scopes
  pub previous_state: ScopedMaps,
  /// Retention registry used for snapshot retention
  pub retention_registry: Arc<RetentionRegistry>,
}

//
// StoreInitWithFallbackResult
//

/// Result of initializing a Store with automatic fallback to in-memory storage.
///
/// If persistent storage initialization fails, the store automatically falls back to
/// in-memory mode. The `fallback_occurred` flag indicates whether this happened.
pub struct StoreInitWithFallbackResult {
  /// The initialized store (either persistent or in-memory)
  pub store: Store,
  /// Data loss information (None if fallback to in-memory occurred)
  pub data_loss: Option<DataLoss>,
  /// Snapshot of previous state (empty if fallback occurred)
  pub previous_state: ScopedMaps,
  /// Whether fallback to in-memory storage occurred
  pub fallback_occurred: bool,
  /// Retention registry used for snapshot retention
  pub retention_registry: Arc<RetentionRegistry>,
}

//
// InitStrategy
//

/// Strategy for initializing the state store, based on runtime configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitStrategy {
  /// Use persistent storage with automatic fallback to in-memory if initialization fails
  PersistentWithFallback,
  /// Use in-memory storage only
  InMemoryOnly,
}

//
// StateEntry
//

/// A single entry in the state store, including its scope, key, value, and timestamp.
#[derive(Debug, Clone, PartialEq)]
pub struct StateEntry {
  pub scope: Scope,
  pub key: String,
  pub value: StateValue,
  pub timestamp: OffsetDateTime,
}

//
// StateReader
//

/// A trait for reading state values. This pattern allows for non-async access to state values while
/// the underlying store may be async.
pub trait StateReader {
  /// Gets a reference to the raw state value from the store.
  fn get(&self, scope: Scope, key: &str) -> Option<&StateValue>;

  /// Returns an iterator over all entries in the state store.
  fn iter(&self) -> Box<dyn Iterator<Item = StateEntry> + '_>;

  /// Returns the underlying scoped maps.
  fn as_scoped_maps(&self) -> &ScopedMaps;
}

//
// Store
//

/// Wraps a versioned key-value store for managing application state. This adds synchronization,
/// management of ephemeral scopes, and snapshot capabilities.
#[derive(Clone)]
pub struct Store {
  inner: Arc<RwLock<bd_versioned_kv::VersionedKVStore>>,
  /// Timestamp of the most recent state change (microseconds since epoch). Zero if no changes
  /// have occurred.
  last_change_micros: Arc<std::sync::atomic::AtomicU64>,
}

impl Store {
  /// Creates a new `Store` instance at the given directory with the provided time provider.
  ///
  /// If there is an existing store, it will be loaded and a snapshot of the previous process's
  /// state will be captured before clearing all ephemeral scopes. This allows crash reporting
  /// to access the previous run's feature flags while ensuring the current process starts fresh.
  ///
  /// The `FeatureFlagExposure` scope is cleared on each process start, requiring users to re-set
  /// feature flags.
  ///
  /// The directory will be created if it doesn't exist.
  ///
  /// # Arguments
  ///
  /// * `directory` - Directory for persistent storage
  /// * `config` - Configuration for persistent storage
  /// * `time_provider` - Time provider for timestamps
  /// * `runtime_loader` - Runtime configuration loader
  /// * `stats` - Stats scope for metrics
  pub async fn persistent(
    directory: &Path,
    config: PersistentStoreConfig,
    time_provider: Arc<dyn TimeProvider>,
    runtime_loader: &ConfigLoader,
    stats: &bd_client_stats_store::Scope,
  ) -> anyhow::Result<StoreInitResult> {
    Self::persistent_with_reset(
      directory,
      config,
      time_provider,
      runtime_loader,
      stats,
      None,
    )
    .await
  }

  /// Opens a persistent store and resets feature flags for the new process. With
  /// `process_start`, the reset is one `System/ps` journal entry; without it, one deletion per
  /// flag.
  async fn persistent_with_reset(
    directory: &Path,
    config: PersistentStoreConfig,
    time_provider: Arc<dyn TimeProvider>,
    runtime_loader: &ConfigLoader,
    stats: &bd_client_stats_store::Scope,
    process_start: Option<ProcessStart>,
  ) -> anyhow::Result<StoreInitResult> {
    std::fs::create_dir_all(directory)?;

    let retention_registry = Arc::new(RetentionRegistry::new(
      bd_runtime::runtime::state::MaxSnapshotCount::register(runtime_loader),
    ));
    let (inner, data_loss) = bd_versioned_kv::VersionedKVStore::new(
      directory,
      "state",
      config,
      time_provider,
      retention_registry.clone(),
      stats,
    )
    .await?;

    // Capture a snapshot of the previous process's state before clearing ephemeral scopes.
    // This snapshot is used for crash reporting to include feature flags from the crashed process.
    let previous_snapshot = inner.as_hashmap().clone();
    let store = Self {
      inner: Arc::new(RwLock::new(inner)),
      last_change_micros: Arc::new(std::sync::atomic::AtomicU64::new(0)),
    };

    // Clear ephemeral scopes so the current process starts with fresh state.
    // Users must re-set feature flags on each process start.
    store.reset_feature_flags(process_start).await;

    Ok(StoreInitResult {
      store,
      data_loss,
      previous_state: previous_snapshot,
      retention_registry,
    })
  }

  /// Creates a new persistent Store, falling back to an in-memory store if initialization fails.
  ///
  /// This method never fails - if the persistent store cannot be initialized, it will
  /// return an in-memory store instead.
  ///
  /// # Arguments
  ///
  /// * `directory` - Directory for persistent storage
  /// * `config` - Configuration for persistent storage
  /// * `time_provider` - Time provider for timestamps
  /// * `runtime_loader` - Runtime configuration loader
  /// * `stats` - Stats scope for metrics
  pub async fn persistent_or_fallback(
    directory: &Path,
    config: PersistentStoreConfig,
    time_provider: Arc<dyn TimeProvider>,
    runtime_loader: &ConfigLoader,
    stats: &bd_client_stats_store::Scope,
  ) -> StoreInitWithFallbackResult {
    Self::persistent_or_fallback_with_reset(
      directory,
      config,
      time_provider,
      runtime_loader,
      stats,
      None,
    )
    .await
  }

  async fn persistent_or_fallback_with_reset(
    directory: &Path,
    config: PersistentStoreConfig,
    time_provider: Arc<dyn TimeProvider>,
    runtime_loader: &ConfigLoader,
    stats: &bd_client_stats_store::Scope,
    process_start: Option<ProcessStart>,
  ) -> StoreInitWithFallbackResult {
    match Self::persistent_with_reset(
      directory,
      config,
      time_provider.clone(),
      runtime_loader,
      stats,
      process_start,
    )
    .await
    {
      Ok(result) => StoreInitWithFallbackResult {
        store: result.store,
        data_loss: Some(result.data_loss),
        previous_state: result.previous_state,
        fallback_occurred: false,
        retention_registry: result.retention_registry,
      },
      Err(e) => {
        log::debug!(
          "Failed to initialize persistent state store: {e}, falling back to in-memory store"
        );
        let store = Self::in_memory(time_provider, None, runtime_loader, stats);
        StoreInitWithFallbackResult {
          store,
          data_loss: None,
          previous_state: ScopedMaps::default(),
          fallback_occurred: true,
          retention_registry: Arc::new(RetentionRegistry::new(
            bd_runtime::runtime::state::MaxSnapshotCount::register(runtime_loader),
          )),
        }
      },
    }
  }

  /// Creates a Store based on an initialization strategy.
  ///
  /// # Arguments
  ///
  /// * `directory` - Directory for persistent storage
  /// * `config` - Configuration for persistent storage
  /// * `time_provider` - Time provider for timestamps
  /// * `runtime_loader` - Runtime configuration loader
  /// * `strategy` - The initialization strategy to use
  /// * `stats` - Stats scope for metrics
  pub async fn from_strategy(
    directory: &Path,
    config: PersistentStoreConfig,
    time_provider: Arc<dyn TimeProvider>,
    runtime_loader: &ConfigLoader,
    strategy: InitStrategy,
    stats: &bd_client_stats_store::Scope,
  ) -> StoreInitWithFallbackResult {
    match strategy {
      InitStrategy::PersistentWithFallback => {
        Self::persistent_or_fallback(directory, config, time_provider, runtime_loader, stats).await
      },
      InitStrategy::InMemoryOnly => StoreInitWithFallbackResult {
        store: Self::in_memory(time_provider, None, runtime_loader, stats),
        data_loss: None,
        previous_state: ScopedMaps::default(),
        fallback_occurred: false,
        retention_registry: Arc::new(RetentionRegistry::new(
          bd_runtime::runtime::state::MaxSnapshotCount::register(runtime_loader),
        )),
      },
    }
  }

  /// Creates a Store using configuration from the runtime loader.
  ///
  /// This method reads runtime flags to determine store configuration:
  /// - `state.use_persistent_storage`: Whether to use persistent or in-memory storage
  /// - `state.initial_buffer_size_bytes`: Initial buffer size for persistent storage
  /// - `state.max_capacity_bytes`: Max capacity (file size for persistent, entry count for
  ///   in-memory)
  /// - `state.process_start_marker_enabled`: Whether a persistent store resets feature flags with
  ///   one `System/ps` entry holding `process_start`'s launch ID instead of one deletion per flag
  ///
  /// When persistent storage is enabled, it will automatically fall back to in-memory storage
  /// if initialization fails.
  ///
  /// # Arguments
  ///
  /// * `directory` - Directory for persistent storage
  /// * `time_provider` - Time provider for timestamps
  /// * `runtime_loader` - Runtime configuration loader
  /// * `stats` - Stats scope for metrics
  /// * `process_start` - A fresh launch ID for this process, used only when the marker is enabled
  pub async fn from_runtime(
    directory: &Path,
    time_provider: Arc<dyn TimeProvider>,
    runtime_loader: &ConfigLoader,
    stats: &bd_client_stats_store::Scope,
    process_start: ProcessStart,
  ) -> StoreInitWithFallbackResult {
    let use_persistent_storage =
      *bd_runtime::runtime::state::UsePersistentStorage::register(runtime_loader)
        .into_inner()
        .borrow();

    let initial_buffer_size =
      *bd_runtime::runtime::state::InitialBufferSize::register(runtime_loader)
        .into_inner()
        .borrow() as usize;

    let max_capacity = *bd_runtime::runtime::state::MaxCapacity::register(runtime_loader)
      .into_inner()
      .borrow() as usize;

    if use_persistent_storage {
      let config = PersistentStoreConfig {
        initial_buffer_size,
        max_capacity_bytes: max_capacity,
        ..Default::default()
      };
      // The cached runtime configuration from the previous run decides this launch's reset.
      let process_start =
        (*bd_runtime::runtime::state::ProcessStartMarkerEnabled::register(runtime_loader)
          .into_inner()
          .borrow())
        .then_some(process_start);
      Self::persistent_or_fallback_with_reset(
        directory,
        config,
        time_provider,
        runtime_loader,
        stats,
        process_start,
      )
      .await
    } else {
      // For in-memory, use max_capacity as the entry count limit
      StoreInitWithFallbackResult {
        store: Self::in_memory(time_provider, Some(max_capacity), runtime_loader, stats),
        data_loss: None,
        previous_state: ScopedMaps::default(),
        fallback_occurred: false,
        retention_registry: Arc::new(RetentionRegistry::new(
          bd_runtime::runtime::state::MaxSnapshotCount::register(runtime_loader),
        )),
      }
    }
  }

  /// Creates a new in-memory Store that does not persist to disk.
  ///
  /// This is useful when persistent storage is not needed or when used as a fallback
  /// when the persistent store cannot be initialized.
  ///
  /// # Arguments
  ///
  /// * `time_provider` - Time provider for timestamps
  /// * `capacity` - Optional maximum number of entries. If None, no limit is enforced.
  /// * `runtime_loader` - Runtime configuration loader
  /// * `stats` - Stats scope for metrics
  #[must_use]
  pub fn in_memory(
    time_provider: Arc<dyn TimeProvider>,
    capacity: Option<usize>,
    runtime_loader: &ConfigLoader,
    stats: &bd_client_stats_store::Scope,
  ) -> Self {
    Self {
      inner: Arc::new(RwLock::new(
        bd_versioned_kv::VersionedKVStore::new_in_memory(
          time_provider,
          capacity,
          stats,
          bd_runtime::runtime::state::MaxSnapshotCount::register(runtime_loader),
        ),
      )),
      last_change_micros: Arc::new(std::sync::atomic::AtomicU64::new(0)),
    }
  }

  /// Returns the timestamp of the most recent state change, in microseconds since the Unix
  /// epoch. Returns zero if no changes have occurred.
  #[must_use]
  pub fn last_change_micros(&self) -> u64 {
    self
      .last_change_micros
      .load(std::sync::atomic::Ordering::Relaxed)
  }

  /// Returns whether state mutations are retained across process restarts.
  pub async fn persistence_mode(&self) -> PersistenceMode {
    self.inner.read().await.persistence_mode()
  }

  fn record_change(&self, timestamp: OffsetDateTime) {
    let micros =
      timestamp.unix_timestamp().cast_unsigned() * 1_000_000 + u64::from(timestamp.microsecond());
    self
      .last_change_micros
      .fetch_max(micros, std::sync::atomic::Ordering::Relaxed);
  }

  /// Inserts a value into state.
  ///
  /// If the persistent journal becomes unavailable, the state store retains live state and
  /// continues in bounded in-memory mode. An update that fits is visible to all state readers for
  /// the current process, but will not survive a restart. A successful persistent-journal
  /// admission does not itself perform an explicit disk sync.
  ///
  /// Journal capacity rejections return an error without changing the live value or storage mode.
  pub async fn insert(
    &self,
    scope: Scope,
    key: String,
    value: StateValue,
  ) -> anyhow::Result<Option<StateChange>> {
    let mut locked = self.inner.write().await;

    // Perform the insert and get both timestamp and old value in one operation
    let (timestamp_u64, old_state_value) = locked.insert(scope, key.clone(), value.clone()).await?;

    // Convert timestamp
    let timestamp =
      OffsetDateTime::from_unix_timestamp_micros(timestamp_u64.try_into().unwrap_or_default())
        .unwrap_or_else(|_| OffsetDateTime::now_utc());

    // Determine change type
    let change_type = match old_state_value {
      Some(old) if old == value => return Ok(None),
      Some(old) => StateChangeType::Updated {
        old_value: old,
        new_value: value,
      },
      None => StateChangeType::Inserted { value },
    };

    // Notify the listener if state actually changed
    self.record_change(timestamp);

    Ok(Some(StateChange {
      scope,
      key,
      change_type,
      timestamp,
    }))
  }

  // TODO(snowp): Extend should return StateChanges to track what was inserted/updated, but this
  // requires support from the underlying store to return old values for batch operations.
  pub async fn extend(
    &self,
    scope: Scope,
    entries: impl IntoIterator<Item = (String, StateValue)>,
  ) -> anyhow::Result<()> {
    let entries_vec: Vec<_> = entries
      .into_iter()
      .map(|(key, value)| (scope, key, value))
      .collect();

    let has_entries = !entries_vec.is_empty();

    self.inner.write().await.extend(entries_vec).await?;

    // Notify the listener if any entries were inserted.
    // Note: We can't tell if entries were actually new vs updates without tracking old values,
    // so we conservatively notify on any non-empty extend.
    if has_entries {
      self.record_change(OffsetDateTime::now_utc());
    }

    Ok(())
  }

  pub async fn remove(&self, scope: Scope, key: &str) -> anyhow::Result<Option<StateChange>> {
    let mut locked = self.inner.write().await;

    let result = locked.remove(scope, key).await?;

    let (change_type, timestamp) = match result {
      Some((timestamp_u64, old_state_value)) => {
        let timestamp =
          OffsetDateTime::from_unix_timestamp_micros(timestamp_u64.try_into().unwrap_or_default())
            .unwrap_or_else(|_| OffsetDateTime::now_utc());

        if old_state_value.value_type.is_some() {
          (
            StateChangeType::Removed {
              old_value: old_state_value,
            },
            timestamp,
          )
        } else {
          return Ok(None);
        }
      },
      None => return Ok(None),
    };

    // Notify the listener if state actually changed
    self.record_change(timestamp);

    Ok(Some(StateChange {
      scope,
      key: key.to_string(),
      change_type,
      timestamp,
    }))
  }

  /// Drops the previous process's feature flags, with one process-start marker when given and
  /// otherwise with one deletion per flag.
  async fn reset_feature_flags(&self, process_start: Option<ProcessStart>) {
    if let Some(process_start) = process_start {
      let mut locked = self.inner.write().await;
      let had_flags = !locked.as_hashmap().feature_flags.is_empty();
      let result = locked.start_process(process_start).await;
      drop(locked);
      match result {
        Ok(timestamp) => {
          log::debug!(
            "recorded process start {:032x} at {timestamp}",
            process_start.id
          );
          // Like the per-flag deletions, report a change only when flags were dropped, so a
          // launch without flags does not by itself make log uploads ship a new snapshot.
          if had_flags {
            self.record_change(
              OffsetDateTime::from_unix_timestamp_micros(timestamp.try_into().unwrap_or_default())
                .unwrap_or_else(|_| OffsetDateTime::now_utc()),
            );
          }
        },
        // The marker is rejected only when system state alone (nearly) fills the journal, where
        // per-flag deletions would not fit either. The previous flags then usually stay live, as
        // they would if the deletions failed; if a rotation already compacted them away, they are
        // gone from both the live state and the journal.
        Err(e) => log::debug!("failed to record process start: {e}"),
      }
      return;
    }

    // Ignore errors during clearing - we'll proceed with whatever state we have.
    let _ = self.clear(Scope::FeatureFlagExposure).await;
  }

  pub async fn clear(&self, scope: Scope) -> anyhow::Result<StateChanges> {
    let mut locked_store = self.inner.write().await;

    // Collect all keys in this scope
    let keys_to_remove: Vec<String> = locked_store
      .as_hashmap()
      .iter()
      .filter(|(s, key, _)| *s == scope && !ProcessStart::is_reserved(*s, key))
      .map(|(_, key, _)| key.clone())
      .collect_vec();

    let mut changes = Vec::new();

    // TODO(snowp): Ideally we should have built in support for batch deletions in the
    // underlying store. This leaves us open for partial deletions if something fails halfway
    // through.
    for key in keys_to_remove {
      if let Some((timestamp_u64, old_state_value)) = locked_store.remove(scope, &key).await? {
        let timestamp =
          OffsetDateTime::from_unix_timestamp_micros(timestamp_u64.try_into().unwrap_or_default())
            .unwrap_or_else(|_| OffsetDateTime::now_utc());

        if old_state_value.value_type.is_some() {
          changes.push(StateChange {
            scope,
            key,
            change_type: StateChangeType::Removed {
              old_value: old_state_value,
            },
            timestamp,
          });
        }
      }
    }
    // Notify the listener once with the latest timestamp if any changes occurred
    if let Some(ts) = changes.iter().map(|c| c.timestamp).max() {
      self.record_change(ts);
    }

    Ok(StateChanges { changes })
  }

  /// Returns a reader for accessing state values.
  ///
  /// The returned reader holds a read lock on the store for its lifetime.
  pub async fn read(&self) -> impl StateReader + '_ {
    self.inner.read().await
  }

  /// Triggers a journal rotation to create a snapshot.
  ///
  /// This is primarily used to create a state snapshot before uploading logs, ensuring the server
  /// has the state context needed to hydrate those logs. The rotation creates a compressed `.zz`
  /// snapshot file in the `state/snapshots/` directory.
  ///
  /// Returns the path to the created snapshot file, or `None` if:
  /// - The store is in-memory only (no persistence)
  /// - The rotation failed for some reason
  ///
  /// Note: For in-memory stores, this is a no-op that returns `None`.
  pub async fn rotate_journal(&self) -> Option<std::path::PathBuf> {
    let mut locked = self.inner.write().await;
    match locked.rotate_journal().await {
      Ok(rotation) => rotation.snapshot_path,
      Err(e) => {
        log::debug!("Failed to rotate journal for snapshot: {e}");
        None
      },
    }
  }
}

impl StateReader for tokio::sync::RwLockReadGuard<'_, bd_versioned_kv::VersionedKVStore> {
  fn get(&self, scope: Scope, key: &str) -> Option<&StateValue> {
    (**self).get(scope, key)
  }

  fn iter(&self) -> Box<dyn Iterator<Item = StateEntry> + '_> {
    Box::new(
      self
        .as_hashmap()
        .iter()
        .filter_map(|(scope, key, timestamped_value)| {
          // Only include entries that have a value
          timestamped_value.value.value_type.as_ref()?;

          let timestamp = OffsetDateTime::from_unix_timestamp_nanos(
            i128::from(timestamped_value.timestamp) * 1_000,
          )
          .ok()?;

          Some(StateEntry {
            scope,
            key: key.clone(),
            value: timestamped_value.value.clone(),
            timestamp,
          })
        }),
    )
  }

  fn as_scoped_maps(&self) -> &ScopedMaps {
    // TODO(snowp): Consider removing iter() and get() in favor of direct access to the hashmap?
    self.as_hashmap()
  }
}

//
// InMemoryStateReader
//

/// A simple in-memory state reader. This avoids the need for async,
/// temporary directories, or complex setup.
///
/// # Example
/// ```
/// use bd_state::test::InMemoryStateReader;
/// use bd_state::{Scope, StateReader};
///
/// let mut reader = InMemoryStateReader::default();
/// reader.insert(Scope::FeatureFlagExposure, "my_flag", "true");
/// assert_eq!(
///   reader.get(Scope::FeatureFlagExposure, "my_flag"),
///   Some("true")
/// );
/// ```
#[derive(Default)]
pub struct InMemoryStateReader {
  data: bd_versioned_kv::ScopedMaps,
}

impl InMemoryStateReader {
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Inserts a value into the test state reader. This is synchronous and doesn't
  /// require async, making it easy to use in tests.
  pub fn insert(
    &mut self,
    scope: crate::Scope,
    key: impl Into<String>,
    value: bd_versioned_kv::StateValue,
  ) {
    self.data.insert(
      scope,
      key.into(),
      bd_versioned_kv::TimestampedValue {
        timestamp: 0,
        value,
      },
    );
  }
}

impl crate::StateReader for InMemoryStateReader {
  fn get(&self, scope: crate::Scope, key: &str) -> Option<&bd_versioned_kv::StateValue> {
    self.data.get(scope, key).map(|value| &value.value)
  }

  fn iter(&self) -> Box<dyn Iterator<Item = crate::StateEntry> + '_> {
    Box::new(
      self
        .data
        .iter()
        .map(|(scope, key, value)| crate::StateEntry {
          scope,
          key: key.clone(),
          value: value.value.clone(),
          timestamp: time::macros::datetime!(2024-01-01 00:00:00 UTC),
        }),
    )
  }

  fn as_scoped_maps(&self) -> &bd_versioned_kv::ScopedMaps {
    &self.data
  }
}
