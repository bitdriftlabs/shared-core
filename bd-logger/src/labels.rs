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
use bd_client_common::payload_conversion::labels_update;
use bd_key_value::{Key, Store};
use bd_metadata::labels::{self, Labels};
use bd_proto::protos::client::api::state_update_request::LabelsUpdate;
use parking_lot::Mutex;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::watch;

const LABELS_KEY: Key<LabelsUpdate> = Key::new("application_labels.1");

fn restore_labels(store: &Store) -> Labels {
  store
    .get_internal(&LABELS_KEY)
    .and_then(|value| {
      let labels = value.map_or_default(|value| value.labels.into_iter().collect());
      labels::validate(&labels)?;
      Ok(labels)
    })
    .unwrap_or_else(|error| {
      log::warn!("failed to restore application labels; starting without labels: {error:#}");
      Labels::new()
    })
}

fn persist_labels(store: &Store, labels: &Labels) -> anyhow::Result<()> {
  store.set_internal(&LABELS_KEY, &labels_update(labels))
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
  persisted: Option<Labels>,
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
    let storage = store.clone();
    let (labels, saved) = directory_lock
      .run_blocking(move || {
        let labels = match initial {
          InitialLabels::UseExisting => return Ok((restore_labels(&storage), true)),
          InitialLabels::Set(labels) => labels,
          InitialLabels::None => Labels::new(),
        };
        let saved = persist_labels(&storage, &labels)
          .inspect_err(|error| {
            log::warn!("failed to persist initial application labels: {error:#}");
          })
          .is_ok();
        Ok((labels, saved))
      })
      .await?;
    // A failed initial write leaves the snapshot pending, including an explicit empty clear.
    let persisted = saved.then(|| labels.clone());
    state.updates.send_replace(labels);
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
    if self.persisted.as_ref() == Some(&next) {
      return;
    }
    let store = self.store.clone();
    match self
      .directory_lock
      .run_blocking(move || {
        persist_labels(&store, &next)?;
        Ok(next)
      })
      .await
    {
      Ok(next) => self.persisted = Some(next),
      Err(error) => {
        // Retry on the next label change or graceful shutdown. Storage recovery and no-op
        // setters don't wake this writer.
        // TODO: Add a bounded backoff if labels need to survive crashes after transient failures
        // without waiting for another mutation.
        log::warn!("failed to persist application labels: {error:#}");
      },
    }
  }
}

impl Drop for LabelsWriter {
  fn drop(&mut self) {
    *self.state.active.lock() = false;
  }
}
