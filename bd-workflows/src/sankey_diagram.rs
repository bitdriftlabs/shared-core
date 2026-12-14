// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use crate::workflow::SankeyPath;
use bd_api::DataUpload;
use bd_api::upload::{
  IntentDecision,
  IntentResponse,
  TrackedSankeyPathUploadIntentRequest,
  TrackedSankeyPathUploadRequest,
};
use bd_client_stats_store::{Counter, Scope};
use bd_proto::protos::client::api::sankey_path_upload_request::Node;
use bd_proto::protos::client::api::{SankeyIntentRequest, SankeyPathUploadRequest};
use bd_stats_common::{Counter as _, labels};
use itertools::Itertools;
use tokio::sync::mpsc::{Receiver, Sender};

const PROCESSED_INTENTS_LRU_CACHE_SIZE: usize = 100;

/// The number of pending Sankey path uploads that that should be allowed to accumulate before we
/// start dropping them.
pub const MAX_PENDING_SANKEY_PATH_UPLOADS: usize = 10;

//
// ProcessedIntents
//

#[derive(Clone, Debug, PartialEq)]
struct SeenSankeyPath {
  sankey_id: String,
  path_id: String,
}

// Stores information about a limited number of recent Sankey path upload intent results,
// reducing the need for repeated intent negotiation network requests.
// The underlying vector acts as an LRU cache with the least recently seen paths stored at the
// front.
#[derive(Clone, Debug, Default)]
struct ProcessedIntents(Vec<SeenSankeyPath>);

impl ProcessedIntents {
  fn contains(&mut self, sankey_path: &SankeyPath) -> bool {
    let seen_path = SeenSankeyPath {
      sankey_id: sankey_path.sankey_id.clone(),
      path_id: sankey_path.path_id.clone(),
    };

    let Some(index) = self.0.iter().position(|e| e == &seen_path) else {
      return false;
    };

    self.0.remove(index);
    self.0.push(seen_path);
    true
  }

  fn insert(&mut self, sankey_path: SankeyPath) {
    let seen_path = SeenSankeyPath {
      sankey_id: sankey_path.sankey_id,
      path_id: sankey_path.path_id,
    };

    match self.0.iter().position(|e| e == &seen_path) {
      Some(index) => {
        self.0.remove(index);
        self.0.push(seen_path);
      },
      None => {
        self.0.push(seen_path);
      },
    }

    // Enforce the LRU cache size limit.
    if self.0.len() > PROCESSED_INTENTS_LRU_CACHE_SIZE {
      self.0.remove(0);
    }
  }
}

#[bd_macros::proto_serializable]
#[derive(Debug, Clone, PartialOrd, Ord, PartialEq, Eq)]
pub struct PendingSankeyPathUpload {
  #[field(id = 1)]
  pub sankey_path: SankeyPath,
}

//
// Processor
//

#[derive(Debug)]
pub struct Processor {
  data_upload_tx: Sender<DataUpload>,
  input_rx: Receiver<SankeyPath>,
  output_rx: Sender<SankeyPath>,

  processed_intents: ProcessedIntents,

  stats: Stats,
}

impl Processor {
  pub(crate) fn new(
    input_rx: Receiver<SankeyPath>,
    data_upload_tx: Sender<DataUpload>,
    output_rx: Sender<SankeyPath>,
    scope: &Scope,
  ) -> Self {
    Self {
      data_upload_tx,
      input_rx,
      output_rx,
      processed_intents: ProcessedIntents::default(),
      stats: Stats::new(scope),
    }
  }

  pub(crate) fn run(mut self) -> tokio::task::JoinHandle<()> {
    tokio::task::spawn(async move {
      loop {
        if let Some(sankey_diagram) = self.input_rx.recv().await {
          self.process_sankey(sankey_diagram).await;
        }
      }
    })
  }

  pub(crate) async fn process_sankey(&mut self, sankey_path: SankeyPath) {
    if sankey_path.nodes.iter().any(String::is_empty) {
      // This internal completion signal clears the engine's persisted pending path; it does not
      // upload the invalid path.
      if let Err(e) = self.output_rx.send(sankey_path).await {
        log::debug!("failed to send sankey path to output channel: {e}");
      }
      return;
    }

    self.stats.intent_initiations.inc();
    log::debug!(
      "processing sankey: sankey id {:?}, path id {:?}",
      sankey_path.sankey_id,
      sankey_path.path_id
    );

    let should_process = !self.processed_intents.contains(&sankey_path);

    if should_process {
      match self.perform_upload_intent_negotiation(&sankey_path).await {
        Ok(decision) => {
          self
            .handle_upload_intent_decision(sankey_path.clone(), decision)
            .await;
        },
        Err(error) => {
          self.stats.intent_request_failures.inc();
          log::debug!("failed to negotiate sankey path upload intent: {error}");
        },
      }
    } else {
      log::debug!(
        "sankey path upload intent already processed, sankey id: {:?}, path id: {:?}",
        sankey_path.sankey_id,
        sankey_path.path_id
      );
      self.stats.intent_completion_already_processed.inc();
    }

    if let Err(e) = self.output_rx.send(sankey_path).await {
      log::debug!("failed to send sankey path to output channel: {e}");
    }
  }

  async fn handle_upload_intent_decision(
    &mut self,
    sankey_path: SankeyPath,
    decision_response: IntentResponse,
  ) {
    match decision_response.decision {
      IntentDecision::UploadImmediately => {
        log::debug!(
          "sankey path upload intent accepted, upload immediately: {:?}",
          decision_response.uuid
        );
        self.stats.intent_completion_uploads.inc();
        self.upload_sankey_path(sankey_path).await;
      },
      IntentDecision::Drop | IntentDecision::RecordGroup(_) => {
        log::debug!(
          "sankey path upload intent rejected, drop: {:?}",
          decision_response.uuid
        );
        self.stats.intent_completion_drops.inc();
        self.processed_intents.insert(sankey_path);
      },
    }
  }

  async fn upload_sankey_path(&mut self, sankey_path: SankeyPath) {
    let upload_uuid = TrackedSankeyPathUploadRequest::upload_uuid();
    let sankey_path_clone = sankey_path.clone();

    let upload_request = SankeyPathUploadRequest {
      upload_uuid: upload_uuid.clone(),
      id: sankey_path_clone.sankey_id.clone(),
      path_id: sankey_path_clone.path_id.clone(),
      nodes: sankey_path_clone
        .nodes
        .into_iter()
        .map(|value| Node {
          extracted_value: value,
          ..Default::default()
        })
        .collect_vec(),
      ..Default::default()
    };

    let (upload_request, response) =
      TrackedSankeyPathUploadRequest::new(upload_uuid, upload_request);

    log::debug!(
      "sending sankey upload request with id {:?}",
      upload_request.uuid
    );

    if let Err(e) = self
      .data_upload_tx
      .send(DataUpload::SankeyPathUpload(upload_request))
      .await
    {
      log::debug!("failed to send sankey upload request: {e}");
      self.stats.upload_completion_failures.inc();
      return;
    }

    if let Err(error) = response.await {
      log::debug!("failed to wait for sankey upload response: {error}");
      self.stats.upload_completion_failures.inc();
      return;
    }

    // Augustyniak: Is it risky to insert the path only in the case of a successful upload? maybe we
    // should insert it prior to the upload.
    self.processed_intents.insert(sankey_path);
    self.stats.upload_completion_successes.inc();
  }

  async fn perform_upload_intent_negotiation(
    &self,
    sankey_path: &SankeyPath,
  ) -> anyhow::Result<IntentResponse> {
    let intent_upload_uuid: String = TrackedSankeyPathUploadRequest::upload_uuid();

    let intent_request = SankeyIntentRequest {
      intent_uuid: intent_upload_uuid.clone(),
      sankey_diagram_id: sankey_path.sankey_id.clone(),
      path_id: sankey_path.path_id.clone(),
      ..Default::default()
    };

    let (intent_upload_request, response) =
      TrackedSankeyPathUploadIntentRequest::new(intent_upload_uuid.clone(), intent_request);

    self
      .data_upload_tx
      .send(DataUpload::SankeyPathUploadIntent(intent_upload_request))
      .await?;

    Ok(response.await?)
  }
}

//
// Stats
//

#[derive(Debug)]
struct Stats {
  intent_initiations: Counter,

  intent_completion_uploads: Counter,
  intent_completion_already_processed: Counter,
  intent_completion_drops: Counter,

  intent_request_failures: Counter,

  upload_completion_successes: Counter,
  upload_completion_failures: Counter,
}

impl Stats {
  fn new(scope: &Scope) -> Self {
    let scope = scope.scope("sankeys");

    let intent_completion_drops =
      scope.counter_with_labels("intent_completions_total", labels!("result" => "drop"));
    let intent_completion_already_processed = scope.counter_with_labels(
      "intent_completions_total",
      labels!("result" => "already_processed"),
    );
    let intent_completion_uploads =
      scope.counter_with_labels("intent_completions_total", labels!("result" => "upload"));

    let upload_completion_successes =
      scope.counter_with_labels("upload_completions_total", labels!("result" => "success"));
    let upload_completion_failures =
      scope.counter_with_labels("upload_completions_total", labels!("result" => "failure"));

    Self {
      intent_initiations: scope.counter("intent_initiations_total"),

      intent_completion_uploads,
      intent_completion_already_processed,
      intent_completion_drops,

      intent_request_failures: scope.counter("intent_request_failures_total"),

      upload_completion_successes,
      upload_completion_failures,
    }
  }
}
