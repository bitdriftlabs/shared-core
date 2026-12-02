// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::{
  InitialLabels,
  Key,
  LABELS_KEY,
  LabelsState,
  LabelsUpdate,
  LabelsWriter,
  persist_labels,
};
use crate::LoggerBuilder;
use crate::directory_lock::DirectoryLock;
use crate::test::setup::{Setup, SetupOptions, create_minimal_init_params};
use bd_key_value::{Storage, Store};
use bd_metadata::labels::Labels;
use bd_test_helpers::session::{DiskStorage, InMemoryStorage, in_memory_store};
use std::future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::{Notify, oneshot};

async fn initialize(initial: InitialLabels, store: Arc<Store>) -> anyhow::Result<Labels> {
  let directory = TempDir::new().unwrap();
  let lock = DirectoryLock::try_acquire(directory.path().to_path_buf()).await?;
  let state = Arc::new(LabelsState::default());
  let _writer = LabelsWriter::initialize(state.clone(), store, initial, Arc::new(lock)).await?;
  let labels = state.updates.borrow().clone();
  Ok(labels)
}

#[tokio::test]
async fn initialization_restores_replaces_and_explicitly_clears_persisted_labels() {
  let store = in_memory_store();
  let read = |initial| initialize(initial, store.clone());
  assert!(read(InitialLabels::UseExisting).await.unwrap().is_empty());
  let labels = Labels::from([("channel".to_string(), "qa".to_string())]);
  assert_eq!(
    read(InitialLabels::Set(labels.clone())).await.unwrap(),
    labels
  );
  assert_eq!(read(InitialLabels::UseExisting).await.unwrap(), labels);
  assert!(read(InitialLabels::None).await.unwrap().is_empty());
  assert!(read(InitialLabels::UseExisting).await.unwrap().is_empty());
}

#[tokio::test]
async fn shutdown_persists_latest_labels_and_rejects_later_updates() {
  let directory = TempDir::new().unwrap();
  let store = Arc::new(Store::new(Box::new(DiskStorage::new(
    directory.path().join("store"),
  ))));
  let lock = DirectoryLock::try_acquire(directory.path().to_path_buf())
    .await
    .unwrap();
  let state = Arc::new(LabelsState::default());
  assert!(state.update(Labels::clear).is_err());
  let writer = LabelsWriter::initialize(
    state.clone(),
    store.clone(),
    InitialLabels::None,
    Arc::new(lock),
  )
  .await
  .unwrap();
  let next = Labels::from([
    ("channel".to_string(), "caf\u{e9}".to_string()),
    ("empty".to_string(), String::new()),
  ]);
  state
    .update(|labels| {
      labels.insert("old".to_string(), "intermediate".to_string());
    })
    .unwrap();
  state.update(|labels| *labels = next.clone()).unwrap();
  assert!(
    store
      .get_internal(&LABELS_KEY)
      .unwrap()
      .unwrap()
      .labels
      .is_empty()
  );
  writer.run(future::ready(())).await;
  assert!(state.update(Labels::clear).is_err());
  assert_eq!(
    initialize(InitialLabels::UseExisting, store).await.unwrap(),
    next
  );
}

#[derive(Default)]
struct FailOnceStorage {
  inner: InMemoryStorage,
  failed: Arc<AtomicBool>,
  attempted: Arc<Notify>,
}

impl Storage for FailOnceStorage {
  fn set_string(&self, key: &str, value: &str) -> anyhow::Result<()> {
    let result = if self.failed.swap(true, Ordering::Relaxed) {
      self.inner.set_string(key, value)
    } else {
      Err(anyhow::anyhow!("injected labels write failure"))
    };
    self.attempted.notify_one();
    result
  }

  fn get_string(&self, key: &str) -> anyhow::Result<Option<String>> {
    self.inner.get_string(key)
  }

  fn delete(&self, key: &str) -> anyhow::Result<()> {
    self.inner.delete(key)
  }
}

#[tokio::test]
async fn failed_initial_write_keeps_requested_labels_and_retries_on_shutdown() {
  let saved = Labels::from([("channel".to_string(), "old".to_string())]);
  let replacement = Labels::from([("channel".to_string(), "new".to_string())]);
  for (initial, expected) in [
    (InitialLabels::Set(replacement.clone()), replacement),
    (InitialLabels::None, Labels::new()),
  ] {
    let directory = TempDir::new().unwrap();
    let lock = DirectoryLock::try_acquire(directory.path().to_path_buf())
      .await
      .unwrap();
    let storage = FailOnceStorage::default();
    let failed = storage.failed.clone();
    let store = Arc::new(Store::new(Box::new(storage)));
    failed.store(true, Ordering::Relaxed);
    persist_labels(&store, &saved).unwrap();
    failed.store(false, Ordering::Relaxed);

    let state = Arc::new(LabelsState::default());
    let writer = LabelsWriter::initialize(state.clone(), store.clone(), initial, Arc::new(lock))
      .await
      .unwrap();
    assert_eq!(*state.updates.borrow(), expected);
    let read = || store.get_internal(&LABELS_KEY).unwrap().unwrap().labels;
    assert_eq!(read().into_iter().collect::<Labels>(), saved);

    writer.run(future::ready(())).await;
    assert_eq!(read().into_iter().collect::<Labels>(), expected);
  }
}

#[tokio::test]
async fn labels_writer_persists_live_updates_after_a_failed_write() {
  let directory = TempDir::new().unwrap();
  let lock = DirectoryLock::try_acquire(directory.path().to_path_buf())
    .await
    .unwrap();
  let storage = FailOnceStorage::default();
  let attempted = storage.attempted.clone();
  let store = Arc::new(Store::new(Box::new(storage)));
  let state = Arc::new(LabelsState::default());
  let writer = LabelsWriter::initialize(
    state.clone(),
    store.clone(),
    InitialLabels::UseExisting,
    Arc::new(lock),
  )
  .await
  .unwrap();
  let (shutdown_tx, shutdown_rx) = oneshot::channel();
  let task = tokio::spawn(writer.run(async { shutdown_rx.await.unwrap() }));
  let wait_for_write = || tokio::time::timeout(Duration::from_secs(5), attempted.notified());
  for value in ["first", "latest"] {
    let labels = Labels::from([("channel".to_string(), value.to_string())]);
    state.update(|next| *next = labels.clone()).unwrap();
    wait_for_write().await.unwrap();
    assert_eq!(*state.updates.borrow(), labels);
    let persisted = store.get_internal(&LABELS_KEY).unwrap();
    if value == "first" {
      assert!(persisted.is_none());
    } else {
      assert_eq!(persisted.unwrap().labels["channel"], value);
    }
  }
  shutdown_tx.send(()).unwrap();
  task.await.unwrap();
}

#[test]
fn corrupt_persisted_labels_do_not_prevent_handshake() {
  let directory = Arc::new(TempDir::new().unwrap());
  let store = Store::new(Box::new(DiskStorage::new(directory.path().join("store"))));
  let key = Key::new(LABELS_KEY.key());
  store.set_internal_string(&key, "broken").unwrap();

  let mut setup = Setup::new_with_options(SetupOptions {
    sdk_directory: directory,
    disk_storage: true,
    ..Default::default()
  });
  let (_, handshake) = setup.server.blocking_next_handshake_request().unwrap();
  assert!(
    handshake
      .state_update
      .labels_update
      .as_ref()
      .unwrap()
      .labels
      .is_empty()
  );
  assert_eq!(
    store.get_internal_string(&key).unwrap().as_deref(),
    Some("broken")
  );
}

#[tokio::test]
async fn invalid_persisted_label_map_is_ignored() {
  let store = in_memory_store();
  store
    .set_internal(
      &LABELS_KEY,
      &LabelsUpdate {
        labels: [(String::new(), "production".to_string())].into(),
        ..Default::default()
      },
    )
    .unwrap();
  assert!(
    initialize(InitialLabels::UseExisting, store)
      .await
      .unwrap()
      .is_empty()
  );
}

#[tokio::test]
async fn logger_without_directory_lock_cannot_change_persisted_labels() {
  let directory = TempDir::new().unwrap();
  let store = Arc::new(Store::new(Box::new(DiskStorage::new(
    directory.path().join("store"),
  ))));
  let lock = DirectoryLock::try_acquire(directory.path().to_path_buf())
    .await
    .unwrap();
  let original = Labels::from([("channel".to_string(), "owner".to_string())]);
  let owner = LabelsWriter::initialize(
    Arc::new(LabelsState::default()),
    store.clone(),
    InitialLabels::Set(original.clone()),
    Arc::new(lock),
  )
  .await
  .unwrap();
  for initial in [
    InitialLabels::None,
    InitialLabels::Set(Labels::from([(
      "channel".to_string(),
      "rejected".to_string(),
    )])),
  ] {
    let mut params = create_minimal_init_params(directory.path());
    params.store = store.clone();
    let (logger, _, run, _) = LoggerBuilder::new(params)
      .with_initial_labels(initial)
      .build()
      .unwrap();
    let handle = logger.new_logger_handle();
    assert!(handle.clear_labels().is_err());
    run.await.unwrap();
    assert!(handle.clear_labels().is_err());
  }
  drop(owner);
  assert_eq!(
    initialize(InitialLabels::UseExisting, store).await.unwrap(),
    original
  );
}
