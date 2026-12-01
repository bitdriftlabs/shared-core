// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#[cfg(test)]
#[path = "./labels_test.rs"]
mod tests;

use crate::directory_lock::DirectoryLock;
use bd_key_value::{Key, Store};
use bd_metadata::labels::{self, Labels};
use bd_proto::protos::client::api::state_update_request::LabelsUpdate;
use parking_lot::Mutex;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::watch;

const LABELS_KEY: Key<LabelsUpdate> = Key::new("application_labels.1");

fn persist_labels(store: &Store, labels: &Labels) -> anyhow::Result<()> {
  store.set_internal(
    &LABELS_KEY,
    &LabelsUpdate {
      labels: labels
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect(),
      ..Default::default()
    },
  )
}

//
// InitialLabels
//

#[derive(Clone, Debug, Default)]
pub enum InitialLabels {
  #[default]
  UseExisting,
  None,
  Set(Labels),
}

//
// LabelsState
//

#[derive(Default)]
pub struct LabelsState {
  pub(crate) updates: watch::Sender<Labels>,
  active: Mutex<bool>,
}

impl LabelsState {
  pub(crate) fn update(&self, update: impl FnOnce(&mut Labels)) -> anyhow::Result<()> {
    let active = self.active.lock();
    anyhow::ensure!(*active, "logger is not ready to update application labels");
    let mut next = self.updates.borrow().clone();
    update(&mut next);
    if *self.updates.borrow() == next {
      return Ok(());
    }
    labels::validate(&next)?;
    log::debug!("updated application labels: count={}", next.len());
    self.updates.send_replace(next);
    Ok(())
  }
}

//
// LabelsWriter
//

pub struct LabelsWriter {
  state: Arc<LabelsState>,
  updates: watch::Receiver<Labels>,
  persisted: Labels,
  store: Arc<Store>,
  directory_lock: Arc<DirectoryLock>,
}

impl LabelsWriter {
  pub(crate) async fn initialize(
    state: Arc<LabelsState>,
    store: Arc<Store>,
    initial: InitialLabels,
    directory_lock: Arc<DirectoryLock>,
  ) -> anyhow::Result<Self> {
    let persisted = tokio::task::spawn_blocking({
      let store = store.clone();
      let directory_lock = directory_lock.clone();
      move || {
        let _directory_lock = directory_lock;
        let labels = match initial {
          InitialLabels::UseExisting => {
            let labels = store
              .get_internal(&LABELS_KEY)?
              .map_or_default(|value| value.labels.into_iter().collect());
            labels::validate(&labels)?;
            return Ok(labels);
          },
          InitialLabels::Set(labels) => labels,
          InitialLabels::None => Labels::new(),
        };
        persist_labels(&store, &labels)?;
        Ok::<_, anyhow::Error>(labels)
      }
    })
    .await??;
    state.updates.send_replace(persisted.clone());
    let updates = state.updates.subscribe();
    *state.active.lock() = true;
    Ok(Self {
      state,
      updates,
      persisted,
      store,
      directory_lock,
    })
  }

  pub(crate) async fn run(mut self, shutdown: impl Future<Output = ()>) {
    tokio::pin!(shutdown);
    loop {
      tokio::select! {
        () = &mut shutdown => {
          *self.state.active.lock() = false;
          self.persist_latest().await;
          break;
        }
        Ok(()) = self.updates.changed() => self.persist_latest().await,
      }
    }
  }

  async fn persist_latest(&mut self) {
    let next = self.updates.borrow_and_update().clone();
    if next == self.persisted {
      return;
    }
    let store = self.store.clone();
    let directory_lock = self.directory_lock.clone();
    let write = tokio::task::spawn_blocking(move || {
      // Aborting the logger future must not let another logger open the store mid-write.
      let _directory_lock = directory_lock;
      persist_labels(&store, &next)?;
      Ok::<_, anyhow::Error>(next)
    })
    .await;
    match write {
      Ok(Ok(next)) => self.persisted = next,
      Ok(Err(error)) => log::warn!("failed to persist application labels: {error:#}"),
      Err(error) => log::warn!("application labels persistence task failed: {error}"),
    }
  }
}

impl Drop for LabelsWriter {
  fn drop(&mut self) {
    *self.state.active.lock() = false;
  }
}
