// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#[path = "./idle_timeout_test.rs"]
mod idle_timeout_test;

use super::{Api, PlatformNetworkManager, PlatformNetworkStream, TestHooks};
use crate::api::{DISCONNECTED_OFFLINE_GRACE_PERIOD, StreamEvent};
use crate::reconnect::ReconnectState;
use crate::upload::{
  DEVICE_COMMAND_RETENTION,
  DeviceCommandState,
  DeviceCommandUpdateTracker,
  IntentDecision,
  LogsUploadDecision,
  MAX_KNOWN_COMMANDS,
  Tracked,
  TrackedArtifactUpload,
  TrackedDeviceCommandUpdate,
};
use crate::{
  DataUpload,
  SimpleNetworkQualityProvider,
  TriggerUploadSource,
  TriggerUploadStreaming,
};
use action_flush_buffers::Streaming as FlushStreaming;
use action_flush_buffers::streaming::{TerminationCriterion, termination_criterion};
use anyhow::anyhow;
use assert_matches::assert_matches;
use bd_client_common::file::write_compressed_protobuf;
use bd_client_common::{
  HANDSHAKE_FLAG_CONFIG_UP_TO_DATE,
  HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
  MockClientConfigurationUpdate,
};
use bd_client_stats_store::Collector;
use bd_client_stats_store::test::StatsHelper;
use bd_grpc_codec::code::Code;
use bd_grpc_codec::{Decompression, Encoder, OptimizeFor};
use bd_internal_logging::{LogFields, LogLevel};
use bd_key_value::Store;
use bd_metadata::labels::Labels;
use bd_metadata::{Metadata, Platform};
use bd_network_quality::{NetworkQuality, NetworkQualityResolver as _};
use bd_proto::protos::bdtail::bdtail_config::DeviceCommandRequest;
use bd_proto::protos::client::api::api_request::Request_type;
use bd_proto::protos::client::api::api_response::Response_type;
use bd_proto::protos::client::api::device_command_update_ack::Disposition as AckDisposition;
use bd_proto::protos::client::api::handshake_response::StreamSettings;
use bd_proto::protos::client::api::log_upload_intent_response::UploadImmediately;
use bd_proto::protos::client::api::state_update_request::StartedSession;
use bd_proto::protos::client::api::upload_artifact_response::State as ArtifactUploadState;
use bd_proto::protos::client::api::{
  ApiRequest,
  ApiResponse,
  ArtifactPayloadEncoding,
  ClientKillFile,
  ClientStateUpdate,
  ConfigurationUpdate,
  DeviceCommandResultContext,
  DeviceCommandUpdate,
  DeviceCommandUpdateAck,
  ErrorShutdown,
  FlushBuffers,
  HandshakeRequest,
  HandshakeResponse,
  RateLimited,
  RuntimeUpdate,
  StateUpdateResponse,
  StatsUploadRequest,
  StatsUploadResponse,
  UploadArtifactRequest,
  UploadArtifactResponse,
  client_state_update,
  device_command_update,
};
use bd_proto::protos::logging::payload::data::Data_type;
use bd_proto::protos::logging::payload::{Data, LogType};
use bd_proto::protos::workflow::workflow::workflow::action::action_flush_buffers;
use bd_runtime::runtime::{ConfigLoader, FeatureFlag};
use bd_state::StateReader;
use bd_stats_common::labels;
use bd_test_helpers::make_mut;
use bd_test_helpers::session::in_memory_store;
use bd_time::{OffsetDateTimeExt, TimeDurationExt, TimeProvider, ToProtoDuration};
use mockall::predicate::eq;
use protobuf::{EnumOrUnknown, Message, MessageField};
use std::collections::{BTreeMap, HashMap};
use std::future::{Future, poll_fn};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use time::ext::{NumericalDuration, NumericalStdDuration};
use time::{Duration, OffsetDateTime};
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use uuid::Uuid;

//
// EmptyMetadata
//

struct EmptyMetadata;

impl Metadata for EmptyMetadata {
  fn sdk_version(&self) -> &'static str {
    "test"
  }

  fn platform(&self) -> &Platform {
    &Platform::Apple
  }

  fn os(&self) -> String {
    "ios".to_string()
  }

  fn device_id(&self) -> String {
    String::new()
  }

  fn collect_inner(&self) -> HashMap<String, String> {
    HashMap::new()
  }
}

//
// TestMetadata
//

struct TestMetadata {
  platform: Platform,
}

impl Metadata for TestMetadata {
  fn sdk_version(&self) -> &'static str {
    "test"
  }

  fn platform(&self) -> &Platform {
    &self.platform
  }

  fn os(&self) -> String {
    match self.platform {
      Platform::Android => "android".to_string(),
      Platform::Apple => "ios".to_string(),
      Platform::Web => String::new(),
    }
  }

  fn device_id(&self) -> String {
    "device-id".to_string()
  }

  fn collect_inner(&self) -> HashMap<String, String> {
    let mut metadata = HashMap::from([
      ("model".to_string(), "test-model".to_string()),
      ("os_version".to_string(), "14.4".to_string()),
    ]);

    if self.platform == Platform::Android {
      metadata.insert("_manufacturer".to_string(), "Google".to_string());
    }

    metadata
  }
}

//
// PlatformNetwork
//

#[derive(Clone)]
#[allow(clippy::struct_field_names)]
struct PlatformNetwork {
  start_stream_tx: Sender<()>,
  send_data_tx: Sender<Vec<u8>>,

  current_stream_tx: Arc<Mutex<Option<Sender<StreamEvent>>>>,
}

impl PlatformNetwork {
  const fn new(
    start_stream_tx: Sender<()>,
    send_data_tx: Sender<Vec<u8>>,
    current_stream_tx: Arc<Mutex<Option<Sender<StreamEvent>>>>,
  ) -> Self {
    Self {
      start_stream_tx,
      send_data_tx,
      current_stream_tx,
    }
  }
}

#[async_trait::async_trait]
impl<T> PlatformNetworkManager<T> for PlatformNetwork {
  async fn start_stream(
    &self,
    event_tx: Sender<StreamEvent>,
    _runtime: &T,
    _headers: &HashMap<&str, &str>,
  ) -> anyhow::Result<Box<dyn PlatformNetworkStream>> {
    self
      .start_stream_tx
      .send(())
      .await
      .map_err(|_| anyhow!("start stream"))?;

    *self.current_stream_tx.lock().unwrap() = Some(event_tx.clone());

    Ok(Box::new(Stream {
      _event_tx: event_tx,
      send_data_tx: self.send_data_tx.clone(),
    }))
  }
}

//
// Stream
//

struct Stream {
  _event_tx: Sender<StreamEvent>,

  send_data_tx: Sender<Vec<u8>>,
}

#[async_trait::async_trait]
impl PlatformNetworkStream for Stream {
  async fn send_data(&mut self, data: &[u8]) -> anyhow::Result<()> {
    self
      .send_data_tx
      .send(data.to_vec())
      .await
      .map_err(|_| anyhow!("start stream"))
  }
}

//
// TestLog
//

struct TestLog;

impl bd_internal_logging::Logger for TestLog {
  fn log(&self, _level: LogLevel, _log_type: LogType, _msg: &str, _fields: LogFields) {}
}

//
// ApiTestHooks
//

struct ApiTestHooks {
  reconnect_backoff_started_tx: Sender<()>,
  data_idle_timeout_reached_tx: Option<Sender<()>>,
  idle_timeout_state_tx: watch::Sender<Option<bool>>,
}

impl TestHooks for ApiTestHooks {
  fn reconnect_backoff_started(&self) {
    let _ignored = self.reconnect_backoff_started_tx.try_send(());
  }

  fn data_idle_timeout_reached(&self) {
    if let Some(tx) = &self.data_idle_timeout_reached_tx {
      let _ignored = tx.try_send(());
    }
  }

  fn idle_timeout_evaluated(&self, awaiting_ack: bool) {
    self.idle_timeout_state_tx.send_replace(Some(awaiting_ack));
  }
}

//
// Setup
//

struct Setup {
  sdk_directory: tempfile::TempDir,
  data_tx: Sender<DataUpload>,
  trigger_upload_rx: Receiver<crate::TriggerUpload>,
  send_data_rx: Receiver<Vec<u8>>,
  start_stream_rx: Receiver<()>,
  reconnect_backoff_started_rx: Receiver<()>,
  idle_timeout_state_rx: watch::Receiver<Option<bool>>,
  collector: Collector,
  requests_decoder: bd_grpc_codec::Decoder<ApiRequest>,
  time_provider: Arc<bd_time::TestTimeProvider>,
  current_stream_tx: Arc<Mutex<Option<Sender<StreamEvent>>>>,
  api_task: Option<JoinHandle<()>>,
  api_key: String,
  target_domain: String,
  network_quality_provider: Arc<SimpleNetworkQualityProvider>,
  sleep_mode_active: watch::Sender<bool>,
  opaque_entity_updates: watch::Sender<Option<String>>,
  labels_updates: watch::Sender<Labels>,
  store: Arc<Store>,
  state_store: bd_state::Store,
  session_strategy: Arc<bd_session::Strategy>,
  config_updater: Arc<MockClientConfigurationUpdate>,
  static_metadata: Arc<dyn Metadata + Send + Sync>,
}

impl Setup {
  async fn new() -> Self {
    Self::new_ex(
      Self::make_nice_mock_updater(),
      None,
      None,
      None,
      Arc::new(EmptyMetadata),
    )
    .await
  }

  async fn new_with_metadata(static_metadata: Arc<dyn Metadata + Send + Sync>) -> Self {
    Self::new_ex(
      Self::make_nice_mock_updater(),
      None,
      None,
      None,
      static_metadata,
    )
    .await
  }

  async fn new_ex(
    config_updater: Arc<MockClientConfigurationUpdate>,
    initial_runtime: Option<RuntimeUpdate>,
    idle_timeout_tx: Option<Sender<()>>,
    network_quality_provider: Option<SimpleNetworkQualityProvider>,
    static_metadata: Arc<dyn Metadata + Send + Sync>,
  ) -> Self {
    let sdk_directory = tempfile::TempDir::with_prefix("sdk").unwrap();

    let (start_stream_tx, start_stream_rx) = channel(1);
    let (send_data_tx, send_data_rx) = channel(1);
    let (reconnect_backoff_started_tx, reconnect_backoff_started_rx) = channel(1);
    let (idle_timeout_state_tx, idle_timeout_state_rx) = watch::channel(None);
    let current_stream_tx = Arc::new(Mutex::new(None));
    let manager = Box::new(PlatformNetwork::new(
      start_stream_tx,
      send_data_tx,
      current_stream_tx.clone(),
    ));
    let (data_tx, data_rx) = channel(1);
    let (trigger_upload_tx, trigger_upload_rx) = channel(1);
    let (sleep_mode_active_tx, sleep_mode_active_rx) = watch::channel(false);
    let (opaque_entity_updates_tx, opaque_entity_updates_rx) = watch::channel(None);
    let (labels_updates, labels_rx) = watch::channel(Labels::new());

    let time_provider = Arc::new(bd_time::TestTimeProvider::new(OffsetDateTime::UNIX_EPOCH));

    let collector = Collector::default();

    let runtime_loader = ConfigLoader::new(sdk_directory.path());
    if let Some(initial_runtime) = initial_runtime {
      runtime_loader
        .try_apply_config(initial_runtime)
        .await
        .unwrap();
    }

    let api_key = "api-key-test".to_string();
    let target_domain = "https://api.bitdrift.io:443".to_string();
    let network_quality_provider = Arc::new(network_quality_provider.unwrap_or_default());

    let store = in_memory_store();
    let state_store = bd_state::Store::in_memory(
      time_provider.clone(),
      None,
      &runtime_loader,
      &collector.scope("state"),
    );
    let session_parts = bd_session::Strategy::configuration(
      sdk_directory.path(),
      None,
      None,
      Arc::new(bd_session::configuration::NoopCallbacks),
      time_provider.clone(),
    );
    let session_strategy = session_parts.strategy();
    let mut api = Api::new(
      sdk_directory.path().to_path_buf(),
      api_key.clone(),
      target_domain.clone(),
      manager,
      data_rx,
      trigger_upload_tx,
      static_metadata.clone(),
      runtime_loader.clone(),
      config_updater.clone(),
      time_provider.clone(),
      network_quality_provider.clone(),
      Arc::new(TestLog {}),
      &collector.scope("api"),
      sleep_mode_active_rx,
      store.clone(),
      state_store.clone(),
      session_strategy.clone(),
      opaque_entity_updates_rx,
      bd_client_common::sdk_status::SdkStatusTracker::new(),
      None,
    );
    api = api.with_labels_updates(labels_rx);
    api.test_hooks = Some(Arc::new(ApiTestHooks {
      reconnect_backoff_started_tx,
      data_idle_timeout_reached_tx: idle_timeout_tx,
      idle_timeout_state_tx,
    }));

    let api_task = tokio::task::spawn(async move {
      runtime_loader.try_load_persisted_config().await;
      api.start().await;
    });

    Self {
      current_stream_tx,
      sdk_directory,
      start_stream_rx,
      reconnect_backoff_started_rx,
      idle_timeout_state_rx,
      data_tx,
      trigger_upload_rx,
      send_data_rx,
      collector,
      time_provider,
      requests_decoder: bd_grpc_codec::Decoder::new(
        Some(Decompression::StatelessZlib),
        None,
        OptimizeFor::Memory,
      ),
      api_task: Some(api_task),
      api_key,
      target_domain,
      network_quality_provider,
      sleep_mode_active: sleep_mode_active_tx,
      opaque_entity_updates: opaque_entity_updates_tx,
      labels_updates,
      store,
      state_store,
      session_strategy,
      config_updater,
      static_metadata,
    }
  }

  async fn restart(&mut self) {
    log::info!("restarting api");
    let (start_stream_tx, start_stream_rx) = channel(1);
    let (send_data_tx, send_data_rx) = channel(1);
    let current_stream_tx = Arc::new(Mutex::new(None));
    let manager = Box::new(PlatformNetwork::new(
      start_stream_tx,
      send_data_tx,
      current_stream_tx.clone(),
    ));
    let (data_tx, data_rx) = channel(1);
    let (trigger_upload_tx, trigger_upload_rx) = channel(1);

    let runtime_loader = ConfigLoader::new(self.sdk_directory.path());
    runtime_loader.try_load_persisted_config().await;
    let api = Api::new(
      self.sdk_directory.path().to_path_buf(),
      self.api_key.clone(),
      self.target_domain.clone(),
      manager,
      data_rx,
      trigger_upload_tx,
      self.static_metadata.clone(),
      runtime_loader.clone(),
      self.config_updater.clone(),
      self.time_provider.clone(),
      self.network_quality_provider.clone(),
      Arc::new(TestLog {}),
      &self.collector.scope("api"),
      self.sleep_mode_active.subscribe(),
      self.store.clone(),
      self.state_store.clone(),
      self.session_strategy.clone(),
      self.opaque_entity_updates.subscribe(),
      bd_client_common::sdk_status::SdkStatusTracker::new(),
      None,
    );

    self.api_task = Some(tokio::task::spawn(
      api
        .with_labels_updates(self.labels_updates.subscribe())
        .start(),
    ));
    self.start_stream_rx = start_stream_rx;
    self.data_tx = data_tx;
    self.trigger_upload_rx = trigger_upload_rx;
    self.send_data_rx = send_data_rx;
    self.current_stream_tx = current_stream_tx;
  }

  fn make_handshake(
    configuration_update_status: u32,
    stream_settings: Option<StreamSettings>,
    opaque_client_state_to_echo: Option<Vec<u8>>,
  ) -> ApiResponse {
    ApiResponse {
      response_type: Some(Response_type::Handshake(HandshakeResponse {
        stream_settings: stream_settings.into(),
        configuration_update_status,
        opaque_client_state_to_echo,
        ..Default::default()
      })),
      ..Default::default()
    }
  }

  async fn handshake_response(
    &self,
    configuration_update_status: u32,
    stream_settings: Option<StreamSettings>,
    opaque_client_state_to_echo: Option<Vec<u8>>,
  ) {
    self
      .send_response(Self::make_handshake(
        configuration_update_status,
        stream_settings,
        opaque_client_state_to_echo,
      ))
      .await;
  }

  fn make_error_shutdown(code: Code, message: &str, retry_after: Option<Duration>) -> ApiResponse {
    ApiResponse {
      response_type: Some(Response_type::ErrorShutdown(ErrorShutdown {
        grpc_status: code.to_int(),
        grpc_message: message.to_string(),
        rate_limited: retry_after
          .map(|d| RateLimited {
            retry_after: d.into_proto(),
            ..Default::default()
          })
          .into(),
        ..Default::default()
      })),
      ..Default::default()
    }
  }

  async fn error_shutdown(&self, code: Code, message: &str, retry_after: Option<Duration>) {
    self
      .send_response(Self::make_error_shutdown(code, message, retry_after))
      .await;
  }

  async fn state_update_response(&self) {
    self
      .send_response(ApiResponse {
        response_type: Some(Response_type::StateUpdate(StateUpdateResponse::default())),
        ..Default::default()
      })
      .await;
  }

  fn set_opaque_entity_id(&self, opaque_entity_id: Option<&str>) {
    self
      .opaque_entity_updates
      .send_replace(opaque_entity_id.map(str::to_string));
  }

  async fn send_request(&self, data: DataUpload) {
    self.data_tx.send(data).await.unwrap();
  }

  async fn send_response(&self, response: ApiResponse) {
    let tx = self
      .current_stream_tx
      .lock()
      .unwrap()
      .as_ref()
      .unwrap()
      .clone();

    let mut encoder = Encoder::new(None);
    let encoded = encoder.encode(&response).unwrap();
    tx.send(StreamEvent::Data(encoded.to_vec())).await.unwrap();
  }

  async fn send_multiple_messages(&self, responses: Vec<ApiResponse>) {
    let tx = self
      .current_stream_tx
      .lock()
      .unwrap()
      .as_ref()
      .unwrap()
      .clone();

    let mut encoder = Encoder::new(None);
    let mut encoded = Vec::new();
    for response in responses {
      let data = encoder.encode(&response).unwrap();
      encoded.extend(data);
    }

    tx.send(StreamEvent::Data(encoded)).await.unwrap();
  }

  async fn close_stream(&self) {
    let tx = self
      .current_stream_tx
      .lock()
      .unwrap()
      .take()
      .unwrap()
      .clone();

    tx.send(StreamEvent::StreamClosed("test".to_string()))
      .await
      .unwrap();
  }

  async fn wait_for_reconnect_backoff_started(&mut self) {
    self
      .reconnect_backoff_started_rx
      .recv()
      .await
      .expect("expected reconnect backoff to start");
  }

  async fn wait_for_pending_requests(&mut self, expected: bool) {
    self
      .idle_timeout_state_rx
      .wait_for(|state| *state == Some(expected))
      .await
      .unwrap();
  }

  async fn wait_for_persisted_reconnect_delay(&self) {
    // Restart-sensitive tests need to wait until the reconnect window is persisted, not merely
    // until the disconnect has been observed by the API task.
    for _ in 0 .. 100 {
      if ReconnectState::new(self.store.clone(), self.time_provider.clone())
        .next_reconnect_delay(Duration::ZERO)
        .is_some()
      {
        return;
      }

      1.milliseconds().sleep().await;
    }

    panic!("expected persisted reconnect delay");
  }

  async fn wait_for_cleared_pending_session_update(&self) {
    // Response injection only guarantees the frame is enqueued to the API task. Tests that depend
    // on session-state side effects need to wait until the strategy queue reflects the ack.
    for _ in 0 .. 100 {
      if self.session_strategy.pending_state_update().is_none() {
        return;
      }

      1.milliseconds().sleep().await;
    }

    panic!("expected pending session update to be acknowledged");
  }

  #[must_use]
  async fn next_stream(&mut self, wait: Duration) -> Option<HandshakeRequest> {
    tokio::select! {
      _ = self.start_stream_rx.recv() => {},
      () = wait.sleep() => {
        return None;
      }
    };
    let data = self.send_data_rx.recv().await.unwrap();
    let request = self.decode(&data).unwrap();
    let Some(Request_type::Handshake(request)) = request.request_type else {
      panic!("expected handshake request, got {request:?}");
    };

    Some(request)
  }

  #[must_use]
  async fn next_stream_allowing_state_updates(
    &mut self,
    wait: Duration,
  ) -> Option<HandshakeRequest> {
    tokio::select! {
      _ = self.start_stream_rx.recv() => {},
      () = wait.sleep() => {
        return None;
      }
    };

    let deadline = Instant::now() + wait.unsigned_abs();
    loop {
      let remaining = deadline.saturating_duration_since(Instant::now());
      let data = timeout(remaining, self.send_data_rx.recv())
        .await
        .ok()
        .flatten()?;
      let request = self.decode(&data).unwrap();
      match request.request_type {
        Some(Request_type::Handshake(request)) => return Some(request),
        Some(Request_type::StateUpdate(_)) => {},
        _ => panic!("expected handshake request, got {request:?}"),
      }
    }
  }

  fn decode(&mut self, data: &[u8]) -> Option<ApiRequest> {
    if let Ok(requests) = self.requests_decoder.decode_data(data) {
      assert!(
        requests.len() == 1,
        "expected 1 request, got {}",
        requests.len()
      );
      return requests.first().cloned();
    }

    None
  }

  async fn next_request(&mut self, wait: Duration) -> Option<ApiRequest> {
    let data = tokio::select! {
      data = self.send_data_rx.recv() => { data },
      () = wait.sleep() => {
        return None;
      }
    }?;

    self.decode(&data)
  }

  fn make_nice_mock_updater() -> Arc<MockClientConfigurationUpdate> {
    let mut mock_updater = Arc::new(MockClientConfigurationUpdate::new());
    make_mut(&mut mock_updater)
      .expect_fill_handshake()
      .times(..)
      .returning(|_| ());
    make_mut(&mut mock_updater)
      .expect_mark_safe()
      .times(..)
      .returning(|| ());
    make_mut(&mut mock_updater)
      .expect_try_load_persisted_config()
      .times(..)
      .returning(|| ());
    make_mut(&mut mock_updater)
      .expect_on_handshake_complete()
      .times(..)
      .returning(|_| ());
    make_mut(&mut mock_updater)
      .expect_try_apply_config()
      .times(..)
      .returning(|_| ApiRequest::default());

    mock_updater
  }
}

fn make_server_pushed_feature_flag_update(flag: &str, value: &str) -> ClientStateUpdate {
  let mut update = ClientStateUpdate::new();
  update.set_set_client_state(client_state_update::SetClientState {
    scope: bd_proto::protos::state::scope::StateScope::FEATURE_FLAG.into(),
    state_key: flag.to_string(),
    state_value: Some(bd_state::string_value(value)).into(),
    ..Default::default()
  });
  update
}

fn make_server_pushed_feature_flag_clear(flag: &str) -> ClientStateUpdate {
  let mut update = ClientStateUpdate::new();
  update.set_clear_client_state(client_state_update::ClearClientState {
    scope: bd_proto::protos::state::scope::StateScope::FEATURE_FLAG.into(),
    state_key: flag.to_string(),
    ..Default::default()
  });
  update
}

async fn wait_for_feature_flag_value(setup: &Setup, key: &str, expected_value: Option<&str>) {
  timeout(1.std_seconds(), async {
    loop {
      let reader = setup.state_store.read().await;
      let matches = expected_value.map_or_else(
        || {
          reader
            .get(bd_state::Scope::FeatureFlagExposure, key)
            .is_none()
        },
        |expected_value| {
          reader
            .get(bd_state::Scope::FeatureFlagExposure, key)
            .is_some_and(|value| value.has_string_value() && value.string_value() == expected_value)
        },
      );

      if matches {
        break;
      }

      drop(reader);
      tokio::task::yield_now().await;
    }
  })
  .await
  .unwrap();
}

#[tokio::test(start_paused = true)]
async fn handshake_metadata_includes_os_version_and_android_manufacturer() {
  let mut setup = Setup::new_with_metadata(Arc::new(TestMetadata {
    platform: Platform::Android,
  }))
  .await;

  let handshake = setup.next_stream(1.seconds()).await.unwrap();

  assert_eq!(
    handshake.static_device_metadata["os_version"].data_type,
    Some(Data_type::StringData("14.4".to_string()))
  );
  assert_eq!(
    handshake.static_device_metadata["_manufacturer"].data_type,
    Some(Data_type::StringData("Google".to_string()))
  );
}

#[tokio::test(start_paused = true)]
async fn handshake_connection_count_starts_at_one() {
  let mut setup = Setup::new().await;

  let handshake = setup.next_stream(1.seconds()).await.unwrap();
  assert_eq!(
    handshake
      .analytics
      .as_ref()
      .unwrap()
      .connection_count_since_process_start,
    1
  );
}

#[tokio::test(start_paused = true)]
async fn handshake_connection_count_only_increments_after_handshake_response() {
  let mut setup = Setup::new().await;

  let first_handshake = setup.next_stream(1.seconds()).await.unwrap();
  assert_eq!(
    first_handshake
      .analytics
      .as_ref()
      .unwrap()
      .connection_count_since_process_start,
    1
  );
  setup
    .error_shutdown(Code::Internal, "some message", None)
    .await;

  let retry_handshake = setup.next_stream(1.seconds()).await.unwrap();
  assert_eq!(
    retry_handshake
      .analytics
      .as_ref()
      .unwrap()
      .connection_count_since_process_start,
    1
  );
  setup.handshake_response(0, None, None).await;
  setup.close_stream().await;

  let post_success_handshake = setup.next_stream(5.seconds()).await.unwrap();
  assert_eq!(
    post_success_handshake
      .analytics
      .as_ref()
      .unwrap()
      .connection_count_since_process_start,
    2
  );
}

#[tokio::test(start_paused = true)]
async fn handshake_metadata_omits_manufacturer_for_non_android() {
  let mut setup = Setup::new_with_metadata(Arc::new(TestMetadata {
    platform: Platform::Apple,
  }))
  .await;

  let handshake = setup.next_stream(1.seconds()).await.unwrap();

  assert_eq!(
    handshake.static_device_metadata["os_version"].data_type,
    Some(Data_type::StringData("14.4".to_string()))
  );
  assert!(
    !handshake
      .static_device_metadata
      .contains_key("_manufacturer")
  );
}

#[tokio::test(start_paused = true)]
async fn api_retry_stream() {
  let mut mock_updater = Arc::new(MockClientConfigurationUpdate::new());
  make_mut(&mut mock_updater)
    .expect_fill_handshake()
    .times(..)
    .returning(|_| ());
  make_mut(&mut mock_updater)
    .expect_try_load_persisted_config()
    .times(..)
    .returning(|| ());
  let mut setup = Setup::new_ex(
    mock_updater.clone(),
    RuntimeUpdate {
      version_nonce: "test".to_string(),
      runtime: Some(bd_test_helpers::runtime::make_proto(vec![
        (
          bd_runtime::runtime::api::DataIdleTimeoutInterval::path(),
          bd_test_helpers::runtime::ValueKind::Int(0),
        ),
        (
          bd_runtime::runtime::retry_backoff::MaxBackoffInterval::path(),
          bd_test_helpers::runtime::ValueKind::Int(70_000),
        ),
      ]))
      .into(),
      ..Default::default()
    }
    .into(),
    None,
    None,
    Arc::new(EmptyMetadata),
  )
  .await;

  // Since the backoff uses random values we have no control over, we loop multiple attempts
  // until it takes over a minute before we get a new stream. This demonstrates that the delay
  // grows past our initial delay of 500ms. We should have cached config marked safe during this
  // process.
  make_mut(&mut mock_updater)
    .expect_mark_safe()
    .once()
    .returning(|| ());
  assert_eq!(
    NetworkQuality::Unknown,
    setup.network_quality_provider.get_network_quality()
  );
  let now = Instant::now();
  while setup.next_stream(1.minutes()).await.is_some() {
    if now + DISCONNECTED_OFFLINE_GRACE_PERIOD > Instant::now() {
      assert_eq!(
        NetworkQuality::Unknown,
        setup.network_quality_provider.get_network_quality()
      );
    } else {
      assert_eq!(
        NetworkQuality::Offline,
        setup.network_quality_provider.get_network_quality()
      );
    }

    setup.close_stream().await;
  }

  // At this point we've verified that we've taken over 60s to get a new stream. Now let a stream
  // finalize the handshake and then verify that it resets the interval after being alive for 1m.

  5.minutes().advance().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());

  make_mut(&mut mock_updater)
    .expect_on_handshake_complete()
    .with(eq(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
    ))
    .once()
    .returning(|_| ());
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;

  61.seconds().sleep().await;
  assert_eq!(
    NetworkQuality::Online,
    setup.network_quality_provider.get_network_quality()
  );
  setup.close_stream().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  assert_eq!(
    NetworkQuality::Unknown,
    setup.network_quality_provider.get_network_quality()
  );
  setup.close_stream().await;

  // Now ramp up the backoff again to 1m, do the handshake and immediate shutdown, and verify the
  // backoff is not reset.
  let now = Instant::now();
  while setup.next_stream(1.minutes()).await.is_some() {
    if now + DISCONNECTED_OFFLINE_GRACE_PERIOD > Instant::now() {
      assert_eq!(
        NetworkQuality::Unknown,
        setup.network_quality_provider.get_network_quality()
      );
    } else {
      assert_eq!(
        NetworkQuality::Offline,
        setup.network_quality_provider.get_network_quality()
      );
    }

    setup.close_stream().await;
  }
  5.minutes().advance().await;
  assert!(setup.next_stream(1.seconds()).await.is_some());
  make_mut(&mut mock_updater)
    .expect_on_handshake_complete()
    .with(eq(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
    ))
    .once()
    .returning(|_| ());
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;
  setup.close_stream().await;
  assert!(setup.next_stream(10.seconds()).await.is_none());
  assert_eq!(
    NetworkQuality::Online,
    setup.network_quality_provider.get_network_quality()
  );
}

#[tokio::test(start_paused = true)]
async fn client_kill() {
  let mut setup = Setup::new().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;

  let runtime_response = ApiResponse {
    response_type: Some(Response_type::RuntimeUpdate(RuntimeUpdate {
      version_nonce: "test".to_string(),
      runtime: Some(bd_test_helpers::runtime::make_proto(vec![(
        bd_runtime::runtime::client_kill::GenericKillDuration::path(),
        bd_test_helpers::runtime::ValueKind::Int(1.days().whole_milliseconds().try_into().unwrap()),
      )]))
      .into(),
      ..Default::default()
    })),
    ..Default::default()
  };
  setup.send_response(runtime_response.clone()).await;

  // Wait for the ACK to make sure the runtime update is processed.
  setup.next_request(1.seconds()).await.unwrap();

  // Restart to make sure we are killed.
  make_mut(&mut setup.config_updater)
    .expect_clear_cached_config()
    .times(1)
    .return_once(|| ());
  setup.restart().await;
  assert!(setup.next_stream(1.seconds()).await.is_none());

  // Advance 12 hours, we should still be killed.
  setup.time_provider.advance(12.hours());
  make_mut(&mut setup.config_updater)
    .expect_clear_cached_config()
    .times(1)
    .return_once(|| ());
  setup.restart().await;
  assert!(setup.next_stream(1.seconds()).await.is_none());

  // Advance another 13 hours, we should come back up.
  setup.time_provider.advance(13.hours());
  setup.restart().await;
  assert!(setup.next_stream(1.seconds()).await.is_some());

  // The client should be killed again after sending down the same config.
  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;
  setup.send_response(runtime_response.clone()).await;
  setup.next_request(1.seconds()).await.unwrap();
  make_mut(&mut setup.config_updater)
    .expect_clear_cached_config()
    .times(1)
    .return_once(|| ());
  setup.restart().await;
  assert!(setup.next_stream(1.seconds()).await.is_none());

  // Change the target domain which without advancing time should allow the client to come up.
  setup.target_domain = "https://api-staging.bitdrift.io:443".to_string();
  setup.restart().await;
  assert!(setup.next_stream(1.seconds()).await.is_some());

  // The client should be killed again after sending down the same config.
  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;
  setup.send_response(runtime_response).await;
  setup.next_request(1.seconds()).await.unwrap();
  make_mut(&mut setup.config_updater)
    .expect_clear_cached_config()
    .times(1)
    .return_once(|| ());
  setup.restart().await;
  assert!(setup.next_stream(1.seconds()).await.is_none());

  // Change the API key which without advancing time should allow the client to come up.
  setup.api_key = "other".to_string();
  setup.restart().await;
  assert!(setup.next_stream(1.seconds()).await.is_some());
}

#[tokio::test(start_paused = true)]
async fn legacy_client_kill_file_is_honored() {
  let mut setup = Setup::new().await;
  assert!(setup.next_stream(1.seconds()).await.is_some());

  let mut hasher = DefaultHasher::new();
  setup.api_key.hash(&mut hasher);
  let kill_file = ClientKillFile {
    api_key_hash: hasher.finish().to_be_bytes().to_vec(),
    kill_until: (setup.time_provider.now() + 1.days()).into_proto(),
    ..Default::default()
  };
  let compressed = write_compressed_protobuf(&kill_file).unwrap();
  tokio::fs::write(
    setup.sdk_directory.path().join("client_kill_until"),
    compressed,
  )
  .await
  .unwrap();

  make_mut(&mut setup.config_updater)
    .expect_clear_cached_config()
    .times(1)
    .return_once(|| ());
  setup.restart().await;
  assert!(setup.next_stream(1.seconds()).await.is_none());
}

#[tokio::test(start_paused = true)]
async fn bad_client_kill_file() {
  let mut setup = Setup::new().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());

  tokio::fs::write(setup.sdk_directory.path().join("client_kill_until"), b"bad")
    .await
    .unwrap();
  setup.restart().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
}

#[tokio::test(start_paused = true)]
async fn data_idle_timeout() {
  let mut setup = Setup::new_ex(
    Setup::make_nice_mock_updater(),
    Some(RuntimeUpdate {
      version_nonce: "test".to_string(),
      runtime: Some(bd_test_helpers::runtime::make_proto(vec![
        (
          bd_runtime::runtime::api::DataIdleTimeoutInterval::path(),
          bd_test_helpers::runtime::ValueKind::Int(
            10.seconds().whole_milliseconds().try_into().unwrap(),
          ),
        ),
        (
          bd_runtime::runtime::api::MinReconnectInterval::path(),
          bd_test_helpers::runtime::ValueKind::Int(
            15.minutes().whole_milliseconds().try_into().unwrap(),
          ),
        ),
      ]))
      .into(),
      ..Default::default()
    }),
    None,
    None,
    Arc::new(EmptyMetadata),
  )
  .await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;

  1.seconds().sleep().await;

  assert_eq!(
    setup.network_quality_provider.get_network_quality(),
    NetworkQuality::Online
  );

  // Now sleep for 11 seconds to trigger the idle timeout.
  tokio::time::advance(11.std_seconds()).await;

  setup
    .collector
    .wait_for_counter_eq(1, "api:data_idle_timeout", labels! {})
    .await;

  assert_eq!(
    setup.network_quality_provider.get_network_quality(),
    NetworkQuality::Unknown
  );

  assert!(setup.next_stream(1.seconds()).await.is_none());

  tokio::time::advance(20.std_minutes()).await;

  assert!(setup.next_stream(1.seconds()).await.is_some());

  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;

  1.seconds().sleep().await;

  assert_eq!(
    setup.network_quality_provider.get_network_quality(),
    NetworkQuality::Online
  );
}

#[tokio::test(start_paused = true)]
async fn data_idle_timeout_fails_to_connect() {
  let mut network_quality = SimpleNetworkQualityProvider::default();
  let mut quality_updates_rx = network_quality.with_update_channel();

  let mut setup = Setup::new_ex(
    Setup::make_nice_mock_updater(),
    Some(RuntimeUpdate {
      version_nonce: "test".to_string(),
      runtime: Some(bd_test_helpers::runtime::make_proto(vec![
        (
          bd_runtime::runtime::api::DataIdleTimeoutInterval::path(),
          bd_test_helpers::runtime::ValueKind::Int(
            10.seconds().whole_milliseconds().try_into().unwrap(),
          ),
        ),
        (
          bd_runtime::runtime::api::MinReconnectInterval::path(),
          bd_test_helpers::runtime::ValueKind::Int(
            15.minutes().whole_milliseconds().try_into().unwrap(),
          ),
        ),
      ]))
      .into(),
      ..Default::default()
    }),
    None,
    Some(network_quality),
    Arc::new(EmptyMetadata),
  )
  .await;

  quality_updates_rx.recv().await.unwrap();
  assert_eq!(
    setup.network_quality_provider.get_network_quality(),
    NetworkQuality::Unknown
  );

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;

  quality_updates_rx.recv().await.unwrap();
  assert_eq!(
    setup.network_quality_provider.get_network_quality(),
    NetworkQuality::Online
  );

  // Now sleep for 11 seconds to trigger the idle timeout.
  tokio::time::advance(11.std_seconds()).await;

  setup
    .collector
    .wait_for_counter_eq(1, "api:data_idle_timeout", labels! {})
    .await;
  quality_updates_rx.recv().await.unwrap();

  // For the first attempt that is held back by the reconnect time we're marking the connectivity
  // status as unknown.
  assert_eq!(
    setup.network_quality_provider.get_network_quality(),
    NetworkQuality::Unknown
  );

  // Now advance 20 minutes so that we can reconnect.
  20.minutes().advance().await;
  setup.time_provider.advance(20.minutes());

  assert!(setup.next_stream(1.seconds()).await.is_some());
  1.minutes().advance().await;
  setup.time_provider.advance(1.minutes());
  setup.close_stream().await;

  quality_updates_rx.recv().await.unwrap();
  assert_eq!(
    setup.network_quality_provider.get_network_quality(),
    NetworkQuality::Offline
  );
}

#[tokio::test(start_paused = true)]
async fn data_idle_timeout_data_resets_timeout() {
  let (idle_timeout_tx, mut idle_timeout_rx) = channel::<()>(1);
  let mut setup = Setup::new_ex(
    Setup::make_nice_mock_updater(),
    Some(RuntimeUpdate {
      version_nonce: "test".to_string(),
      runtime: Some(bd_test_helpers::runtime::make_proto(vec![(
        bd_runtime::runtime::api::DataIdleTimeoutInterval::path(),
        bd_test_helpers::runtime::ValueKind::Int(
          10.seconds().whole_milliseconds().try_into().unwrap(),
        ),
      )]))
      .into(),
      ..Default::default()
    }),
    Some(idle_timeout_tx),
    None,
    Arc::new(EmptyMetadata),
  )
  .await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;

  1.seconds().sleep().await;

  assert_eq!(
    setup.network_quality_provider.get_network_quality(),
    NetworkQuality::Online
  );

  // Now sleep for 8 seconds, which should not be enough to trigger the timeout.
  tokio::time::advance(8.std_seconds()).await;

  setup
    .data_tx
    .send(DataUpload::StatsUpload(
      Tracked::new("test".to_string(), StatsUploadRequest::default()).0,
    ))
    .await
    .unwrap();

  // Make sure we grab the request to ensure the data was processed.
  setup.next_request(1.seconds()).await.unwrap();
  setup.wait_for_pending_requests(true).await;

  // Advancing time by 4 seconds would have triggered the timeout if not for the data sent above.
  tokio::time::advance(4.std_seconds()).await;

  assert!(
    timeout(1.std_seconds(), idle_timeout_rx.recv())
      .await
      .is_err()
  );

  assert_eq!(
    setup.network_quality_provider.get_network_quality(),
    NetworkQuality::Online
  );

  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::StatsUpload(StatsUploadResponse {
        upload_uuid: "test".to_string(),
        ..Default::default()
      })),
      ..Default::default()
    })
    .await;
  setup.wait_for_pending_requests(false).await;

  // Advancing another 7 is enough to trigger the timeout.
  tokio::time::advance(7.std_seconds()).await;

  setup
    .collector
    .wait_for_counter_eq(1, "api:data_idle_timeout", labels! {})
    .await;

  tokio::time::advance(20.std_minutes()).await;

  assert!(setup.next_stream(1.seconds()).await.is_some());

  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;

  1.seconds().sleep().await;

  assert_eq!(
    setup.network_quality_provider.get_network_quality(),
    NetworkQuality::Online
  );
}

#[tokio::test]
async fn preencoded_artifacts_and_chunks_skip_grpc_compression() {
  let mut setup = Setup::new().await;
  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;

  let zlib_upload = UploadArtifactRequest {
    type_id: "workflow_attachment".to_string(),
    contents: vec![b'a'; 1000],
    payload_encoding: ArtifactPayloadEncoding::ARTIFACT_PAYLOAD_ENCODING_ZLIB.into(),
    ..Default::default()
  };
  setup
    .data_tx
    .send(DataUpload::ArtifactUpload(
      Tracked::new("zlib".to_string(), zlib_upload).0,
    ))
    .await
    .unwrap();
  let skipped_frame = setup.send_data_rx.recv().await.unwrap();
  assert_eq!(skipped_frame[0], 0);
  assert_matches!(
    setup.decode(&skipped_frame).unwrap().request_type,
    Some(Request_type::ArtifactUpload(request))
      if request.payload_encoding.enum_value_or_default()
        == ArtifactPayloadEncoding::ARTIFACT_PAYLOAD_ENCODING_ZLIB
  );

  let zlib_command_upload = UploadArtifactRequest {
    type_id: "screenshot".to_string(),
    command_id: Some("command_id".to_string()),
    contents: vec![b'a'; 1000],
    payload_encoding: ArtifactPayloadEncoding::ARTIFACT_PAYLOAD_ENCODING_ZLIB.into(),
    ..Default::default()
  };
  setup
    .data_tx
    .send(DataUpload::ArtifactUpload(
      Tracked::new("zlib-command".to_string(), zlib_command_upload).0,
    ))
    .await
    .unwrap();
  let skipped_frame = setup.send_data_rx.recv().await.unwrap();
  assert_eq!(skipped_frame[0], 0);
  assert_matches!(
    setup.decode(&skipped_frame).unwrap().request_type,
    Some(Request_type::ArtifactUpload(request))
      if request.command_id.as_deref() == Some("command_id")
        && request.payload_encoding.enum_value_or_default()
          == ArtifactPayloadEncoding::ARTIFACT_PAYLOAD_ENCODING_ZLIB
  );

  let (tracked, _response) = TrackedArtifactUpload::new(
    "chunk".into(),
    UploadArtifactRequest {
      logical_bytes: Some(1000),
      chunk_index: Some(0),
      contents: vec![b'a'; 1000],
      ..Default::default()
    },
  );
  setup
    .send_request(DataUpload::ArtifactUpload(tracked))
    .await;
  let skipped_frame = setup.send_data_rx.recv().await.unwrap();
  assert_eq!(skipped_frame[0], 0);
  assert_matches!(
    setup.decode(&skipped_frame).unwrap().request_type,
    Some(Request_type::ArtifactUpload(request)) if request.chunk_index == Some(0)
  );

  let ordinary_upload = UploadArtifactRequest {
    type_id: "client_report".to_string(),
    contents: vec![b'a'; 1000],
    ..Default::default()
  };
  setup
    .data_tx
    .send(DataUpload::ArtifactUpload(
      Tracked::new("ordinary".to_string(), ordinary_upload).0,
    ))
    .await
    .unwrap();
  let compressed_frame = setup.send_data_rx.recv().await.unwrap();
  assert_eq!(compressed_frame[0], 1);
  assert_matches!(
    setup.decode(&compressed_frame).unwrap().request_type,
    Some(Request_type::ArtifactUpload(_))
  );
}

#[tokio::test(start_paused = true)]
async fn data_idle_timeout_data_sent_during_reconnect_timeout() {
  let (idle_timeout_tx, mut idle_timeout_rx) = channel::<()>(1);
  let mut setup = Setup::new_ex(
    Setup::make_nice_mock_updater(),
    Some(RuntimeUpdate {
      version_nonce: "test".to_string(),
      runtime: Some(bd_test_helpers::runtime::make_proto(vec![(
        bd_runtime::runtime::api::DataIdleTimeoutInterval::path(),
        bd_test_helpers::runtime::ValueKind::Int(
          10.seconds().whole_milliseconds().try_into().unwrap(),
        ),
      )]))
      .into(),
      ..Default::default()
    }),
    Some(idle_timeout_tx),
    None,
    Arc::new(EmptyMetadata),
  )
  .await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;

  1.seconds().sleep().await;

  assert_eq!(
    setup.network_quality_provider.get_network_quality(),
    NetworkQuality::Online
  );

  // Now sleep for 8 seconds, which should trigger the reconnect timeout.
  tokio::time::advance(11.std_seconds()).await;

  idle_timeout_rx.recv().await.unwrap();
  setup
    .collector
    .assert_counter_eq(1, "api:data_idle_timeout", BTreeMap::new());

  // Send a data upload during the reconnect timeout period, this should trigger an immediate
  // reconnect.
  setup
    .data_tx
    .send(DataUpload::StatsUpload(
      Tracked::new("test".to_string(), StatsUploadRequest::default()).0,
    ))
    .await
    .unwrap();

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;
  // Make sure the stats upload is processed.
  assert_matches!(
    setup
      .next_request(1.seconds())
      .await
      .unwrap()
      .request_type
      .as_ref()
      .unwrap(),
    Request_type::StatsUpload(_)
  );
}

#[tokio::test(start_paused = true)]
async fn api_retry_stream_runtime_override() {
  let mut setup = Setup::new().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;

  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::RuntimeUpdate(RuntimeUpdate {
        version_nonce: "test".to_string(),
        runtime: Some(bd_test_helpers::runtime::make_proto(vec![(
          bd_runtime::runtime::retry_backoff::MaxBackoffInterval::path(),
          bd_test_helpers::runtime::ValueKind::Int(1000),
        )]))
        .into(),
        ..Default::default()
      })),
      ..Default::default()
    })
    .await;
  setup.next_request(1.seconds()).await.unwrap();

  // Reconnect 10 times, asserting that it never takes more than 1s to connect. This proves that the
  // backoff never exceeds 1.5s, per the runtime override and default 50% randomization.
  for _ in 0 .. 10 {
    setup.close_stream().await;
    setup.wait_for_reconnect_backoff_started().await;
    assert!(setup.next_stream(1501.milliseconds()).await.is_some());
  }
}

#[tokio::test(start_paused = true)]
async fn multiple_handshake_messages_with_error() {
  let mut setup = Setup::new().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  let now = Instant::now();
  setup
    .send_multiple_messages(vec![
      Setup::make_handshake(
        HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
        None,
        None,
      ),
      Setup::make_error_shutdown(Code::Internal, "some message", Some(5.minutes())),
    ])
    .await;

  assert!(setup.next_stream(6.minutes()).await.is_some());
  assert!(now.elapsed() >= 5.minutes());
}

#[tokio::test(start_paused = true)]
async fn handshake_applies_server_pushed_client_state() {
  let mut setup = Setup::new().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());

  let mut handshake = HandshakeResponse {
    configuration_update_status: HANDSHAKE_FLAG_CONFIG_UP_TO_DATE
      | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
    ..Default::default()
  };
  handshake
    .client_state_updates
    .push(make_server_pushed_feature_flag_update(
      "server_flag",
      "enabled",
    ));
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::Handshake(handshake)),
      ..Default::default()
    })
    .await;

  wait_for_feature_flag_value(&setup, "server_flag", Some("enabled")).await;
}

#[tokio::test(start_paused = true)]
async fn configuration_update_applies_and_clears_server_pushed_client_state() {
  let mut setup = Setup::new().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;

  let mut set_update = ConfigurationUpdate::default();
  set_update
    .client_state_updates
    .push(make_server_pushed_feature_flag_update(
      "server_flag",
      "enabled",
    ));
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::ConfigurationUpdate(set_update)),
      ..Default::default()
    })
    .await;

  wait_for_feature_flag_value(&setup, "server_flag", Some("enabled")).await;

  let mut clear_update = ConfigurationUpdate::default();
  clear_update
    .client_state_updates
    .push(make_server_pushed_feature_flag_clear("server_flag"));
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::ConfigurationUpdate(clear_update)),
      ..Default::default()
    })
    .await;

  wait_for_feature_flag_value(&setup, "server_flag", None).await;
}

#[tokio::test(start_paused = true)]
async fn error_response_with_retry_after() {
  let mut setup = Setup::new().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;

  let now = Instant::now();
  setup
    .error_shutdown(Code::Internal, "some message", Some(1.minutes()))
    .await;

  assert!(setup.next_stream(2.minutes()).await.is_some());
  assert!(now.elapsed() >= 1.minutes());

  setup
    .collector
    .assert_counter_eq(1, "api:error_shutdown_total", labels! {});
}

#[tokio::test(start_paused = true)]
async fn error_response_before_handshake() {
  let mut setup = Setup::new().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());

  setup
    .error_shutdown(Code::Internal, "some message", None)
    .await;

  assert!(setup.next_stream(1.seconds()).await.is_some());

  setup
    .collector
    .assert_counter_eq(1, "api:error_shutdown_total", labels! {});
  setup
    .collector
    .assert_counter_eq(1, "api:remote_connect_failure", labels! {});
}

#[tokio::test(start_paused = true)]
async fn rate_limited_response_before_handshake() {
  let mut setup = Setup::new().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());

  let now = Instant::now();
  setup
    .error_shutdown(Code::ResourceExhausted, "rate limited", Some(1.minutes()))
    .await;

  assert!(setup.next_stream(2.minutes()).await.is_some());
  assert!(now.elapsed() >= 1.minutes());
}

#[tokio::test(start_paused = true)]
async fn rate_limited_response_before_handshake_marks_safe() {
  let mut mock_updater = Arc::new(MockClientConfigurationUpdate::new());
  make_mut(&mut mock_updater)
    .expect_fill_handshake()
    .times(..)
    .returning(|_| ());
  make_mut(&mut mock_updater)
    .expect_try_load_persisted_config()
    .times(..)
    .returning(|| ());
  make_mut(&mut mock_updater)
    .expect_mark_safe()
    .times(1 ..)
    .returning(|| ());

  let mut setup = Setup::new_ex(mock_updater, None, None, None, Arc::new(EmptyMetadata)).await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .error_shutdown(Code::ResourceExhausted, "rate limited", Some(1.minutes()))
    .await;

  assert!(setup.next_stream(2.minutes()).await.is_some());
}

#[tokio::test]
async fn flush_buffers_response_forwards_streaming_to_trigger_upload() {
  let mut setup = Setup::new().await;

  assert_matches!(setup.next_stream(1.seconds()).await, Some(_));
  setup.handshake_response(0, None, None).await;

  let streaming = FlushStreaming {
    destination_streaming_buffer_ids: vec!["default".to_string()],
    termination_criteria: vec![TerminationCriterion {
      type_: Some(termination_criterion::Type::LogsCount(
        termination_criterion::LogsCount {
          max_logs_count: 10,
          ..Default::default()
        },
      )),
      ..Default::default()
    }],
    ..Default::default()
  };

  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::FlushBuffers(FlushBuffers {
        buffer_id_list: vec!["trigger".to_string()],
        streaming: MessageField::some(streaming.clone()),
        ..Default::default()
      })),
      ..Default::default()
    })
    .await;

  let trigger_upload = setup.trigger_upload_rx.recv().await.unwrap();
  assert_eq!(trigger_upload.buffer_ids, vec!["trigger".to_string()]);
  assert_eq!(
    trigger_upload.streaming,
    Some(TriggerUploadStreaming {
      destination_buffer_ids: vec!["default".to_string()],
      max_logs_count: Some(10),
    })
  );
  assert_ne!(trigger_upload.session_id, "");
  assert_matches!(
    trigger_upload.source,
    TriggerUploadSource::RemoteCommand(ref id) if !id.is_empty()
  );
}

#[tokio::test]
async fn group_grants_need_only_a_dump_id() {
  let dump_id = Uuid::new_v4().to_string();
  assert_matches!(
    IntentDecision::from(LogsUploadDecision::UploadImmediately(UploadImmediately {
      dump_id: Some(dump_id.clone()),
      ..Default::default()
    })),
    IntentDecision::RecordGroup(grant) if grant.dump_id == dump_id
  );

  let mut setup = Setup::new().await;
  assert_matches!(setup.next_stream(1.seconds()).await, Some(_));
  setup.handshake_response(0, None, None).await;
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::FlushBuffers(FlushBuffers {
        buffer_id_list: vec!["trigger".to_string()],
        dump_id: Some(dump_id.clone()),
        ..Default::default()
      })),
      ..Default::default()
    })
    .await;

  let trigger_upload = tokio::time::timeout(1.std_seconds(), setup.trigger_upload_rx.recv())
    .await
    .unwrap()
    .unwrap();
  assert_eq!(trigger_upload.buffer_ids, ["trigger"]);
  assert!(trigger_upload.streaming.is_none());
  assert_matches!(
    trigger_upload.source,
    TriggerUploadSource::RecordGroup(grant) if grant.dump_id == dump_id
  );
}

fn pending_command_update() -> (
  TrackedDeviceCommandUpdate,
  tokio::sync::oneshot::Receiver<()>,
) {
  let update = DeviceCommandUpdate {
    command_id: Uuid::new_v4().to_string(),
    update_sequence_number: 1,
    update_type: Some(device_command_update::Update_type::Accepted(
      device_command_update::Accepted::default(),
    )),
    ..Default::default()
  };
  TrackedDeviceCommandUpdate::new(update.command_id.clone(), update)
}

#[tokio::test(start_paused = true)]
async fn device_command_retry_is_paced_after_idle() {
  let mut setup = Setup::new().await;
  setup.next_stream(1.seconds()).await.unwrap();
  setup.handshake_response(0, None, None).await;
  assert!(setup.next_request(10.seconds()).await.is_none());
  let (tracked, response) = pending_command_update();
  let update = tracked.payload.clone();
  setup
    .send_request(DataUpload::DeviceCommandUpdate(tracked))
    .await;
  assert_matches!(
    setup.next_request(1.seconds()).await.unwrap().request_type,
    Some(Request_type::DeviceCommandUpdate(request)) if request == update
  );
  assert!(setup.next_request(900.milliseconds()).await.is_none());
  assert_matches!(
    setup.next_request(200.milliseconds()).await.unwrap().request_type,
    Some(Request_type::DeviceCommandUpdate(request)) if request == update
  );
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::DeviceCommandUpdateAck(
        DeviceCommandUpdateAck {
          command_id: update.command_id,
          update_sequence_number: update.update_sequence_number,
          disposition: AckDisposition::DISPOSITION_APPLIED.into(),
          ..Default::default()
        },
      )),
      ..Default::default()
    })
    .await;
  response.await.unwrap();
  assert!(setup.next_request(2.seconds()).await.is_none());
}

#[tokio::test(start_paused = true)]
async fn device_command_retry_keeps_sleep_mode_stream_active_until_acknowledged() {
  let (idle_tx, mut idle_rx) = channel(1);
  let mut setup = Setup::new_ex(
    Setup::make_nice_mock_updater(),
    None,
    Some(idle_tx),
    None,
    Arc::new(EmptyMetadata),
  )
  .await;
  setup.sleep_mode_active.send(true).unwrap();
  setup.next_stream(1.seconds()).await.unwrap();
  setup.handshake_response(0, None, None).await;
  let (tracked, mut response) = pending_command_update();
  let update = tracked.payload.clone();
  setup
    .send_request(DataUpload::DeviceCommandUpdate(tracked))
    .await;
  for _ in 0 .. 21 {
    assert_matches!(
      setup.next_request(1100.milliseconds()).await.unwrap().request_type,
      Some(Request_type::DeviceCommandUpdate(request)) if request == update
    );
  }
  assert_eq!(
    idle_rx.try_recv(),
    Err(tokio::sync::mpsc::error::TryRecvError::Empty)
  );
  assert_eq!(
    response.try_recv(),
    Err(tokio::sync::oneshot::error::TryRecvError::Empty)
  );
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::DeviceCommandUpdateAck(
        DeviceCommandUpdateAck {
          command_id: update.command_id,
          update_sequence_number: update.update_sequence_number,
          disposition: AckDisposition::DISPOSITION_APPLIED.into(),
          ..Default::default()
        },
      )),
      ..Default::default()
    })
    .await;
  response.await.unwrap();
  idle_rx.recv().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn device_command_retry_bypasses_sleep_mode_reconnect_delay() {
  let mut setup = Setup::new().await;
  setup.sleep_mode_active.send(true).unwrap();
  setup.next_stream(1.seconds()).await.unwrap();
  setup.handshake_response(0, None, None).await;
  let (tracked, response) = pending_command_update();
  let update = tracked.payload.clone();
  setup
    .send_request(DataUpload::DeviceCommandUpdate(tracked))
    .await;
  setup.next_request(1.seconds()).await.unwrap();
  setup.close_stream().await;
  setup.next_stream(2.seconds()).await.unwrap();
  setup.handshake_response(0, None, None).await;
  assert_matches!(
    setup.next_request(1.seconds()).await.unwrap().request_type,
    Some(Request_type::DeviceCommandUpdate(request)) if request == update
  );
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::DeviceCommandUpdateAck(
        DeviceCommandUpdateAck {
          command_id: update.command_id,
          update_sequence_number: update.update_sequence_number,
          disposition: AckDisposition::DISPOSITION_APPLIED.into(),
          ..Default::default()
        },
      )),
      ..Default::default()
    })
    .await;
  response.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn command_artifact_acknowledgements_use_standard_upload_results() {
  let mut setup = Setup::new().await;
  setup.next_stream(1.seconds()).await.unwrap();
  setup.handshake_response(0, None, None).await;

  for error in ["temporary failure", ""] {
    let upload_uuid = Uuid::new_v4().to_string();
    let (tracked, response) = Tracked::new(
      upload_uuid.clone(),
      UploadArtifactRequest {
        upload_uuid: upload_uuid.clone(),
        command_id: Some(Uuid::new_v4().to_string()),
        ..Default::default()
      },
    );
    setup
      .data_tx
      .send(DataUpload::ArtifactUpload(tracked))
      .await
      .unwrap();
    assert_matches!(
      setup.next_request(1.seconds()).await.unwrap().request_type,
      Some(Request_type::ArtifactUpload(request)) if request.upload_uuid == upload_uuid
    );
    setup
      .send_response(ApiResponse {
        response_type: Some(Response_type::ArtifactUpload(UploadArtifactResponse {
          upload_uuid,
          error: error.to_string(),
          ..Default::default()
        })),
        ..Default::default()
      })
      .await;
    assert_eq!(response.await.unwrap().error, error);
  }
}

#[tokio::test(start_paused = true)]
async fn device_command_updates_retry_until_acknowledged() {
  let mut setup = Setup::new().await;
  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup.handshake_response(0, None, None).await;

  let updates = vec![
    DeviceCommandUpdate {
      command_id: "0d822f57-92e8-4c43-a65b-e566d385e522".to_string(),
      update_sequence_number: 1,
      update_type: Some(device_command_update::Update_type::Accepted(
        device_command_update::Accepted::default(),
      )),
      ..Default::default()
    },
    DeviceCommandUpdate {
      command_id: "0d822f57-92e8-4c43-a65b-e566d385e522".to_string(),
      update_sequence_number: 2,
      update_type: Some(device_command_update::Update_type::Completed(
        device_command_update::Completed::default(),
      )),
      ..Default::default()
    },
    DeviceCommandUpdate {
      command_id: "7e8d820f-69d2-4ba9-a6da-03b842c84800".to_string(),
      update_sequence_number: 1,
      update_type: Some(device_command_update::Update_type::Failed(
        device_command_update::Failed::default(),
      )),
      ..Default::default()
    },
  ];

  for (index, update) in updates.into_iter().enumerate() {
    let (tracked, response_rx) =
      TrackedDeviceCommandUpdate::new(update.command_id.clone(), update.clone());
    setup
      .data_tx
      .send(DataUpload::DeviceCommandUpdate(tracked))
      .await
      .unwrap();

    assert_matches!(
      setup.next_request(1.seconds()).await.unwrap().request_type,
      Some(Request_type::DeviceCommandUpdate(request)) if request == update
    );

    if index == 0 {
      setup
        .send_response(ApiResponse {
          response_type: Some(Response_type::DeviceCommandUpdateAck(
            DeviceCommandUpdateAck {
              command_id: update.command_id.clone(),
              update_sequence_number: update.update_sequence_number,
              error: "retry".to_string(),
              disposition: AckDisposition::DISPOSITION_RETRYABLE.into(),
              ..Default::default()
            },
          )),
          ..Default::default()
        })
        .await;
      assert_matches!(
        setup.next_request(2.seconds()).await.unwrap().request_type,
        Some(Request_type::DeviceCommandUpdate(request)) if request == update
      );
    }

    setup
      .send_response(ApiResponse {
        response_type: Some(Response_type::DeviceCommandUpdateAck(
          DeviceCommandUpdateAck {
            command_id: update.command_id,
            update_sequence_number: update.update_sequence_number,
            disposition: AckDisposition::DISPOSITION_APPLIED.into(),
            ..Default::default()
          },
        )),
        ..Default::default()
      })
      .await;
    assert!(response_rx.await.is_ok());
  }
}

#[tokio::test(start_paused = true)]
async fn device_command_update_survives_stream_replacement() {
  let mut setup = Setup::new().await;
  setup.next_stream(1.seconds()).await.unwrap();
  setup.handshake_response(0, None, None).await;
  let update = DeviceCommandUpdate {
    command_id: Uuid::new_v4().to_string(),
    update_sequence_number: 1,
    update_type: Some(device_command_update::Update_type::Accepted(
      device_command_update::Accepted::default(),
    )),
    ..Default::default()
  };
  let (tracked, mut response_rx) =
    TrackedDeviceCommandUpdate::new(update.command_id.clone(), update.clone());
  setup
    .data_tx
    .send(DataUpload::DeviceCommandUpdate(tracked))
    .await
    .unwrap();
  assert_matches!(
    setup.next_request(1.seconds()).await.unwrap().request_type,
    Some(Request_type::DeviceCommandUpdate(request)) if request == update
  );
  for _ in 0 .. 3 {
    setup.close_stream().await;
    setup.next_stream(30.seconds()).await.unwrap();
    assert_eq!(
      response_rx.try_recv(),
      Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    );
    setup.handshake_response(0, None, None).await;
    assert_matches!(
      setup.next_request(1.seconds()).await.unwrap().request_type,
      Some(Request_type::DeviceCommandUpdate(request)) if request == update
    );
  }
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::DeviceCommandUpdateAck(
        DeviceCommandUpdateAck {
          command_id: update.command_id,
          update_sequence_number: update.update_sequence_number,
          disposition: AckDisposition::DISPOSITION_APPLIED.into(),
          ..Default::default()
        },
      )),
      ..Default::default()
    })
    .await;
  response_rx.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn device_command_update_received_offline_survives_failed_handshakes() {
  for terminal in [false, true] {
    let (idle_tx, mut idle_rx) = channel(1);
    let mut setup = Setup::new_ex(
      Setup::make_nice_mock_updater(),
      None,
      Some(idle_tx),
      None,
      Arc::new(EmptyMetadata),
    )
    .await;
    setup.sleep_mode_active.send(true).unwrap();
    setup.next_stream(1.seconds()).await.unwrap();
    setup.handshake_response(0, None, None).await;
    idle_rx.recv().await.unwrap();
    let (mut tracked, mut response) = pending_command_update();
    if terminal {
      tracked.payload.update_sequence_number = 2;
      tracked.payload.update_type = Some(device_command_update::Update_type::Completed(
        device_command_update::Completed::default(),
      ));
    }
    let update = tracked.payload.clone();
    setup
      .send_request(DataUpload::DeviceCommandUpdate(tracked))
      .await;
    setup.next_stream(1.seconds()).await.unwrap();
    for _ in 0 .. 2 {
      setup.close_stream().await;
      setup.next_stream(30.seconds()).await.unwrap();
      assert_eq!(
        response.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
      );
    }
    setup.handshake_response(0, None, None).await;
    assert_matches!(
      setup.next_request(1.seconds()).await.unwrap().request_type,
      Some(Request_type::DeviceCommandUpdate(request)) if request == update
    );
    setup
      .send_response(ApiResponse {
        response_type: Some(Response_type::DeviceCommandUpdateAck(
          DeviceCommandUpdateAck {
            command_id: update.command_id,
            update_sequence_number: update.update_sequence_number,
            disposition: AckDisposition::DISPOSITION_APPLIED.into(),
            ..Default::default()
          },
        )),
        ..Default::default()
      })
      .await;
    response.await.unwrap();
  }
}

#[tokio::test(start_paused = true)]
async fn device_command_update_ack_dispositions_preserve_or_retire_original_waiter() {
  for retired in [false, true] {
    let update = DeviceCommandUpdate {
      command_id: Uuid::new_v4().to_string(),
      update_sequence_number: 2,
      ..Default::default()
    };
    let (tracked, mut receiver) =
      TrackedDeviceCommandUpdate::new(update.command_id.clone(), update.clone());
    let mut tracker = DeviceCommandUpdateTracker::default();
    tracker.track_device_command_update(tracked).unwrap();
    let mut ack = DeviceCommandUpdateAck {
      command_id: update.command_id.clone(),
      update_sequence_number: update.update_sequence_number,
      ..Default::default()
    };
    for disposition in [
      AckDisposition::DISPOSITION_RETRYABLE.into(),
      AckDisposition::DISPOSITION_UNSPECIFIED.into(),
      EnumOrUnknown::from_i32(99),
    ] {
      ack.disposition = disposition;
      tracker.resolve_device_command_update(&ack);
      assert_eq!(tracker.pending_updates(), vec![update.clone()]);
      assert_eq!(
        receiver.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
      );
    }
    ack.disposition = if retired {
      AckDisposition::DISPOSITION_RETIRED.into()
    } else {
      AckDisposition::DISPOSITION_APPLIED.into()
    };
    tracker.resolve_device_command_update(&ack);
    assert_eq!(receiver.await.is_ok(), !retired);
    assert_eq!(tracker.retained_update_count(), 0);
    tracker.resolve_device_command_update(&ack);
    assert_eq!(tracker.retained_update_count(), 0);
  }
}

#[tokio::test(start_paused = true)]
async fn device_command_update_waiter_retires_without_a_stream() {
  let update = DeviceCommandUpdate {
    command_id: Uuid::new_v4().to_string(),
    update_sequence_number: 1,
    ..Default::default()
  };
  let (tracked, mut receiver) = TrackedDeviceCommandUpdate::new(update.command_id.clone(), update);
  let tracked = tracked.with_deadline(Instant::now() + std::time::Duration::from_secs(2));
  let mut tracker = DeviceCommandUpdateTracker::default();
  tracker.track_device_command_update(tracked).unwrap();
  tokio::time::advance(std::time::Duration::from_secs(1)).await;
  assert_eq!(
    receiver.try_recv(),
    Err(tokio::sync::oneshot::error::TryRecvError::Empty)
  );
  tokio::time::advance(std::time::Duration::from_secs(1)).await;
  assert_matches!(receiver.await, Err(_));
  assert_eq!(tracker.pending_updates(), vec![]);
  assert_eq!(tracker.retained_update_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn device_command_registry_backpressures_until_local_deadline_and_fences_new_sdk() {
  let state = DeviceCommandState::new();
  let command = DeviceCommandRequest {
    command_id: Uuid::new_v4().to_string().into(),
    sdk_instance_id: state.sdk_instance_id.clone().into(),
    expires_at: Some(protobuf::well_known_types::timestamp::Timestamp {
      seconds: 10,
      ..Default::default()
    })
    .into(),
    ..Default::default()
  };
  for _ in 0 .. MAX_KNOWN_COMMANDS {
    let mut occupied = command.clone();
    occupied.command_id = Uuid::new_v4().to_string().into();
    assert!(state.admit(&occupied));
  }
  assert!(!state.admit(&command));
  assert_eq!(state.known_command_ids().len(), MAX_KNOWN_COMMANDS);
  assert_eq!(
    state.admission_retry_delay(&command),
    Some(DEVICE_COMMAND_RETENTION)
  );
  tokio::time::advance(
    DEVICE_COMMAND_RETENTION
      .checked_sub(std::time::Duration::from_secs(2))
      .unwrap(),
  )
  .await;
  assert!(!state.admit(&command));
  assert_eq!(
    state.admission_retry_delay(&command),
    Some(std::time::Duration::from_secs(2))
  );
  tokio::time::advance(std::time::Duration::from_secs(2)).await;
  assert!(state.admit(&command));
  let deadline = state.deadline(&command.command_id).unwrap();
  assert_eq!(deadline, Instant::now() + DEVICE_COMMAND_RETENTION);
  tokio::time::advance(std::time::Duration::from_secs(1)).await;
  assert!(!state.admit(&command));
  assert_eq!(state.deadline(&command.command_id), Some(deadline));
  assert_eq!(
    state.known_command_ids(),
    vec![command.command_id.to_string()]
  );
  let recreated = DeviceCommandState::new();
  assert_ne!(recreated.sdk_instance_id, state.sdk_instance_id);
  assert!(!recreated.admit(&command));
  assert_eq!(recreated.known_command_ids(), Vec::<String>::new());
  tokio::time::advance(
    DEVICE_COMMAND_RETENTION
      .checked_sub(std::time::Duration::from_secs(1))
      .unwrap(),
  )
  .await;
  assert_eq!(state.known_command_ids(), Vec::<String>::new());
}

#[test]
fn device_command_update_tracker_rejects_excess_without_eviction() {
  let mut tracker = crate::upload::DeviceCommandUpdateTracker::default();
  let mut receivers = vec![];
  for sequence in 0 .. crate::upload::MAX_KNOWN_COMMANDS {
    let update = DeviceCommandUpdate {
      command_id: Uuid::new_v4().to_string(),
      update_sequence_number: u64::try_from(sequence).unwrap(),
      ..Default::default()
    };
    let (tracked, receiver) = TrackedDeviceCommandUpdate::new(update.command_id.clone(), update);
    tracker.track_device_command_update(tracked).unwrap();
    receivers.push(receiver);
  }
  let (excess, mut rejected) =
    TrackedDeviceCommandUpdate::new(Uuid::new_v4().to_string(), DeviceCommandUpdate::default());
  assert_matches!(tracker.track_device_command_update(excess), Err(_));
  assert_eq!(
    tracker.pending_updates().len(),
    crate::upload::MAX_KNOWN_COMMANDS
  );
  assert_eq!(
    rejected.try_recv(),
    Err(tokio::sync::oneshot::error::TryRecvError::Closed)
  );
  for receiver in &mut receivers {
    assert_eq!(
      receiver.try_recv(),
      Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    );
  }
  let mut tracker = crate::upload::DeviceCommandUpdateTracker::default();
  let oversized = DeviceCommandUpdate {
    command_id: "x".repeat(4 * 1024 * 1024),
    ..Default::default()
  };
  let (tracked, _) = TrackedDeviceCommandUpdate::new(String::new(), oversized);
  assert_matches!(tracker.track_device_command_update(tracked), Err(_));
  assert_eq!(tracker.pending_updates(), vec![]);
}

fn command_update_with_result_bytes(bytes: usize) -> DeviceCommandUpdate {
  DeviceCommandUpdate {
    command_id: Uuid::new_v4().to_string(),
    update_sequence_number: 2,
    update_type: Some(device_command_update::Update_type::Completed(
      device_command_update::Completed {
        context: Some(DeviceCommandResultContext {
          fields: [(
            "result".to_string(),
            Data {
              data_type: Some(Data_type::StringData("x".repeat(bytes))),
              ..Default::default()
            },
          )]
          .into(),
          ..Default::default()
        })
        .into(),
        ..Default::default()
      },
    )),
    ..Default::default()
  }
}

#[tokio::test(start_paused = true)]
async fn device_command_update_byte_budget_survives_reconnect_and_backpressures_until_ack() {
  let state = DeviceCommandState::new();
  let mut setup = Setup::new().await;
  setup.next_stream(1.seconds()).await.unwrap();
  setup.handshake_response(0, None, None).await;
  let first = command_update_with_result_bytes(3 * 1024 * 1024);
  let (tracked, response) =
    TrackedDeviceCommandUpdate::new(first.command_id.clone(), first.clone());
  let tracked = tracked.with_byte_budget(&state).await.unwrap();
  setup
    .send_request(DataUpload::DeviceCommandUpdate(tracked))
    .await;
  assert_matches!(
    setup.next_request(1.seconds()).await.unwrap().request_type,
    Some(Request_type::DeviceCommandUpdate(request)) if request == first
  );
  let second = command_update_with_result_bytes(3 * 1024 * 1024);
  let (tracked, mut second_response) =
    TrackedDeviceCommandUpdate::new(second.command_id.clone(), second.clone());
  let mut waiting = Box::pin(tracked.with_byte_budget(&state));
  let pending = poll_fn(|context| Poll::Ready(waiting.as_mut().poll(context))).await;
  assert_matches!(pending, Poll::Pending);
  setup.close_stream().await;
  setup.next_stream(30.seconds()).await.unwrap();
  setup.handshake_response(0, None, None).await;
  assert_matches!(
    setup.next_request(1.seconds()).await.unwrap().request_type,
    Some(Request_type::DeviceCommandUpdate(request)) if request == first
  );
  let pending = poll_fn(|context| Poll::Ready(waiting.as_mut().poll(context))).await;
  assert_matches!(pending, Poll::Pending);
  assert_eq!(
    second_response.try_recv(),
    Err(tokio::sync::oneshot::error::TryRecvError::Empty)
  );
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::DeviceCommandUpdateAck(
        DeviceCommandUpdateAck {
          command_id: first.command_id,
          update_sequence_number: first.update_sequence_number,
          disposition: AckDisposition::DISPOSITION_APPLIED.into(),
          ..Default::default()
        },
      )),
      ..Default::default()
    })
    .await;
  response.await.unwrap();
  setup
    .send_request(DataUpload::DeviceCommandUpdate(waiting.await.unwrap()))
    .await;
  assert_matches!(
    setup.next_request(1.seconds()).await.unwrap().request_type,
    Some(Request_type::DeviceCommandUpdate(request)) if request == second
  );
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::DeviceCommandUpdateAck(
        DeviceCommandUpdateAck {
          command_id: second.command_id,
          update_sequence_number: second.update_sequence_number,
          disposition: AckDisposition::DISPOSITION_APPLIED.into(),
          ..Default::default()
        },
      )),
      ..Default::default()
    })
    .await;
  second_response.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn device_command_oversized_result_becomes_bounded_failure() {
  let update = command_update_with_result_bytes(5 * 1024 * 1024);
  let command_id = update.command_id.clone();
  let sequence = update.update_sequence_number;
  let (tracked, response) = TrackedDeviceCommandUpdate::new(command_id.clone(), update);
  assert!(tracked.payload.compute_size() < 1024);
  assert_eq!(tracked.payload.command_id, command_id);
  assert_eq!(tracked.payload.update_sequence_number, sequence);
  let Some(device_command_update::Update_type::Failed(failed)) =
    tracked.payload.update_type.as_ref()
  else {
    panic!("expected an oversized-result failure");
  };
  assert_eq!(
    failed.failure_message.as_deref(),
    Some("device command result exceeds the 4 MiB update limit")
  );
  let mut setup = Setup::new().await;
  setup.next_stream(1.seconds()).await.unwrap();
  setup.handshake_response(0, None, None).await;
  setup
    .send_request(DataUpload::DeviceCommandUpdate(tracked))
    .await;
  assert_matches!(
    setup.next_request(1.seconds()).await.unwrap().request_type,
    Some(Request_type::DeviceCommandUpdate(update)) if update.command_id == command_id
      && update.update_sequence_number == sequence
      && matches!(update.update_type, Some(device_command_update::Update_type::Failed(_)))
  );
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::DeviceCommandUpdateAck(
        DeviceCommandUpdateAck {
          command_id,
          update_sequence_number: sequence,
          disposition: AckDisposition::DISPOSITION_APPLIED.into(),
          ..Default::default()
        },
      )),
      ..Default::default()
    })
    .await;
  response.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn device_command_update_byte_budget_is_released_on_retirement_expiry_and_teardown() {
  for release in ["retirement", "expiry", "teardown"] {
    let state = DeviceCommandState::new();
    let update = command_update_with_result_bytes(3 * 1024 * 1024);
    let (tracked, response) =
      TrackedDeviceCommandUpdate::new(update.command_id.clone(), update.clone());
    let tracked = tracked
      .with_deadline(Instant::now() + std::time::Duration::from_secs(2))
      .with_byte_budget(&state)
      .await
      .unwrap();
    let mut tracker = DeviceCommandUpdateTracker::default();
    tracker.track_device_command_update(tracked).unwrap();
    let fresh_state = DeviceCommandState::new();
    let fresh = command_update_with_result_bytes(3 * 1024 * 1024);
    let (fresh, fresh_response) = TrackedDeviceCommandUpdate::new(fresh.command_id.clone(), fresh);
    let mut fresh_waiting = Box::pin(fresh.with_byte_budget(&fresh_state));
    let ready = poll_fn(|context| Poll::Ready(fresh_waiting.as_mut().poll(context))).await;
    let Poll::Ready(Ok(fresh)) = ready else {
      panic!("fresh SDK must not inherit occupied byte credits");
    };
    fresh.response_tx.send(()).unwrap();
    fresh_response.await.unwrap();
    let next = command_update_with_result_bytes(3 * 1024 * 1024);
    let (tracked, next_response) = TrackedDeviceCommandUpdate::new(next.command_id.clone(), next);
    let mut waiting = Box::pin(tracked.with_byte_budget(&state));
    let pending = poll_fn(|context| Poll::Ready(waiting.as_mut().poll(context))).await;
    assert_matches!(pending, Poll::Pending);
    match release {
      "retirement" => tracker.resolve_device_command_update(&DeviceCommandUpdateAck {
        command_id: update.command_id,
        update_sequence_number: update.update_sequence_number,
        disposition: AckDisposition::DISPOSITION_RETIRED.into(),
        ..Default::default()
      }),
      "expiry" => tokio::time::advance(std::time::Duration::from_secs(2)).await,
      "teardown" => tracker = DeviceCommandUpdateTracker::default(),
      _ => panic!("unknown credit release mechanism"),
    }
    assert_matches!(response.await, Err(_));
    let tracked = waiting.await.unwrap();
    assert_eq!(tracker.retained_update_count(), 0);
    tracked.response_tx.send(()).unwrap();
    next_response.await.unwrap();
  }
}

#[tokio::test(start_paused = true)]
async fn error_response_with_retry_after_after_handshake_marks_safe() {
  let mut mock_updater = Arc::new(MockClientConfigurationUpdate::new());
  make_mut(&mut mock_updater)
    .expect_fill_handshake()
    .times(..)
    .returning(|_| ());
  make_mut(&mut mock_updater)
    .expect_try_load_persisted_config()
    .times(..)
    .returning(|| ());
  make_mut(&mut mock_updater)
    .expect_on_handshake_complete()
    .times(..)
    .returning(|_| ());
  make_mut(&mut mock_updater)
    .expect_mark_safe()
    .times(1 ..)
    .returning(|| ());

  let mut setup = Setup::new_ex(mock_updater, None, None, None, Arc::new(EmptyMetadata)).await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;

  setup
    .error_shutdown(Code::Internal, "some message", Some(1.minutes()))
    .await;

  assert!(setup.next_stream(2.minutes()).await.is_some());
}

#[tokio::test(start_paused = true)]
async fn retry_after_persists_across_restart() {
  let mut setup = Setup::new().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;

  setup
    .error_shutdown(Code::ResourceExhausted, "rate limited", Some(10.minutes()))
    .await;

  // Ensure the ErrorShutdown has been observed and handled before restart, otherwise this test
  // races with the API task and can restart before the retry window is persisted.
  setup
    .collector
    .wait_for_counter_eq(1, "api:error_shutdown_total", labels! {})
    .await;

  setup.restart().await;

  assert!(setup.next_stream(9.minutes()).await.is_none());
  assert!(setup.next_stream(2.minutes()).await.is_some());
}

#[tokio::test(start_paused = true)]
async fn exponential_backoff_persists_across_restart() {
  let mut setup = Setup::new_ex(
    Setup::make_nice_mock_updater(),
    RuntimeUpdate {
      version_nonce: "test".to_string(),
      runtime: Some(bd_test_helpers::runtime::make_proto(vec![
        (
          bd_runtime::runtime::retry_backoff::InitialBackoffInterval::path(),
          bd_test_helpers::runtime::ValueKind::Int(20_000),
        ),
        (
          bd_runtime::runtime::retry_backoff::MaxBackoffInterval::path(),
          bd_test_helpers::runtime::ValueKind::Int(20_000),
        ),
      ]))
      .into(),
      ..Default::default()
    }
    .into(),
    None,
    None,
    Arc::new(EmptyMetadata),
  )
  .await;

  assert!(setup.next_stream(1.seconds()).await.is_some());

  // Close before handshake to drive reconnect through exponential backoff.
  setup.close_stream().await;
  setup.wait_for_persisted_reconnect_delay().await;

  setup.restart().await;

  // With initial=max=20s and default 0.5 randomization, first retry is in [10s, 30s].
  assert!(setup.next_stream(9.seconds()).await.is_none());
  assert!(setup.next_stream(22.seconds()).await.is_some());
}

#[tokio::test(start_paused = true)]
async fn unauthenticated_response_before_handshake() {
  let mut setup = Setup::new().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());

  make_mut(&mut setup.config_updater)
    .expect_clear_cached_config()
    .times(1)
    .return_once(|| ());
  setup
    .error_shutdown(Code::Unauthenticated, "some message", None)
    .await;

  // The unauthenticated response will kill the client for the default 1 day period. Make sure that
  // we don't reconnect.
  setup.close_stream().await;
  assert!(setup.next_stream(1.seconds()).await.is_none());

  setup
    .collector
    .assert_counter_eq(0, "api:error_shutdown_total", labels! {});

  // Restart to make sure the client is still killed. We should not see any stream requests.
  make_mut(&mut setup.config_updater)
    .expect_clear_cached_config()
    .times(1)
    .return_once(|| ());
  setup.restart().await;
  assert!(setup.next_stream(1.seconds()).await.is_none());

  // Now let's wait a day and make sure the client comes back online.
  setup.time_provider.advance(1.days());
  setup.restart().await;
  assert!(setup.next_stream(1.seconds()).await.is_some());
}

#[tokio::test]
async fn set_stats_upload_request_sent_at_field() {
  let mut setup = Setup::new().await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;

  let (tracked, _) = Tracked::new("123".to_string(), StatsUploadRequest::default());

  let data_upload = DataUpload::StatsUpload(tracked);
  setup.send_request(data_upload).await;

  let next_received_request = setup.next_request(1.seconds()).await.unwrap();
  assert_matches!(next_received_request.request_type, Some(Request_type::StatsUpload(payload))
    if { payload.sent_at == setup.time_provider.now().into_proto() });
}

#[tokio::test(start_paused = true)]
async fn unknown_stats_upload_response_fails_stream() {
  let mut setup = Setup::new_ex(
    Setup::make_nice_mock_updater(),
    Some(RuntimeUpdate {
      version_nonce: "test".to_string(),
      runtime: Some(bd_test_helpers::runtime::make_proto(vec![(
        bd_runtime::runtime::retry_backoff::MaxBackoffInterval::path(),
        bd_test_helpers::runtime::ValueKind::Int(1_000),
      )]))
      .into(),
      ..Default::default()
    }),
    None,
    None,
    Arc::new(EmptyMetadata),
  )
  .await;

  assert!(setup.next_stream(1.seconds()).await.is_some());
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;

  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::StatsUpload(StatsUploadResponse {
        upload_uuid: "unknown".to_string(),
        ..Default::default()
      })),
      ..Default::default()
    })
    .await;

  assert!(setup.next_stream(2.seconds()).await.is_some());
}

#[tokio::test(start_paused = true)]
async fn chunk_progress_cannot_complete_a_whole_file_artifact_upload() {
  for response in [
    UploadArtifactResponse {
      state: ArtifactUploadState::STATE_RECEIVING.into(),
      ..Default::default()
    },
    UploadArtifactResponse {
      state: ArtifactUploadState::STATE_FINALIZED.into(),
      ..Default::default()
    },
    UploadArtifactResponse {
      state: EnumOrUnknown::from_i32(99),
      ..Default::default()
    },
    UploadArtifactResponse {
      received_chunks: vec![1],
      ..Default::default()
    },
  ] {
    let mut setup = Setup::new().await;
    assert!(setup.next_stream(1.seconds()).await.is_some());
    setup
      .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
      .await;
    let (tracked, receiver) = Tracked::new("pending".into(), UploadArtifactRequest::default());
    setup
      .send_request(DataUpload::ArtifactUpload(tracked))
      .await;
    assert_matches!(
      setup.next_request(1.seconds()).await.unwrap().request_type,
      Some(Request_type::ArtifactUpload(_))
    );
    setup
      .send_response(ApiResponse {
        response_type: Some(Response_type::ArtifactUpload(UploadArtifactResponse {
          upload_uuid: "pending".into(),
          ..response
        })),
        ..Default::default()
      })
      .await;
    assert!(receiver.await.is_err());
    setup.wait_for_reconnect_backoff_started().await;
  }
}

#[tokio::test(start_paused = true)]
async fn chunk_acknowledgements_are_typed_and_thin_operations_can_cross_streams() {
  let mut setup = Setup::new().await;
  setup.next_stream(1.seconds()).await.unwrap();
  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;
  let (tracked, response) = TrackedArtifactUpload::new(
    "begin".into(),
    UploadArtifactRequest {
      upload_uuid: "begin".into(),
      logical_bytes: Some(0),
      ..Default::default()
    },
  );
  setup
    .send_request(DataUpload::ArtifactUpload(tracked))
    .await;
  assert_matches!(setup.next_request(1.seconds()).await.unwrap().request_type,
    Some(Request_type::ArtifactUpload(request)) if request.upload_uuid == "begin");
  let ack = UploadArtifactResponse {
    upload_uuid: "begin".into(),
    state: ArtifactUploadState::STATE_RECEIVING.into(),
    ..Default::default()
  };
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::ArtifactUpload(ack.clone())),
      ..Default::default()
    })
    .await;
  assert_eq!(response.await.unwrap(), ack);
  let (tracked, lost_ack) = TrackedArtifactUpload::new(
    "lost-chunk".into(),
    UploadArtifactRequest {
      upload_uuid: "lost-chunk".into(),
      logical_bytes: Some(1),
      chunk_index: Some(0),
      contents: vec![42],
      ..Default::default()
    },
  );
  setup
    .send_request(DataUpload::ArtifactUpload(tracked))
    .await;
  assert_matches!(setup.next_request(1.seconds()).await.unwrap().request_type,
    Some(Request_type::ArtifactUpload(request)) if request.upload_uuid == "lost-chunk");
  setup.close_stream().await;
  setup.wait_for_reconnect_backoff_started().await;
  assert!(lost_ack.await.is_err());
  let (cancelled, cancelled_response) = TrackedArtifactUpload::new(
    "cancelled".into(),
    UploadArtifactRequest {
      upload_uuid: "cancelled".into(),
      logical_bytes: Some(0),
      ..Default::default()
    },
  );
  drop(cancelled_response);
  setup
    .send_request(DataUpload::ArtifactUpload(cancelled))
    .await;
  let (tracked, response) = TrackedArtifactUpload::new(
    "query".into(),
    UploadArtifactRequest {
      upload_uuid: "query".into(),
      logical_bytes: Some(0),
      ..Default::default()
    },
  );
  setup.next_stream(2.seconds()).await.unwrap();
  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;
  assert_matches!(setup.next_request(1.seconds()).await.unwrap().request_type,
    Some(Request_type::ArtifactUpload(request)) if request.upload_uuid == "cancelled");
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::ArtifactUpload(UploadArtifactResponse {
        upload_uuid: "cancelled".into(),
        state: ArtifactUploadState::STATE_RECEIVING.into(),
        ..Default::default()
      })),
      ..Default::default()
    })
    .await;
  setup
    .send_request(DataUpload::ArtifactUpload(tracked))
    .await;
  assert_matches!(setup.next_request(1.seconds()).await.unwrap().request_type,
    Some(Request_type::ArtifactUpload(request)) if request.upload_uuid == "query");
  let ack = UploadArtifactResponse {
    upload_uuid: "query".into(),
    state: ArtifactUploadState::STATE_RECEIVING.into(),
    ..Default::default()
  };
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::ArtifactUpload(ack.clone())),
      ..Default::default()
    })
    .await;
  assert_eq!(response.await.unwrap(), ack);
  let (tracked, response) = TrackedArtifactUpload::new(
    "resume".into(),
    UploadArtifactRequest {
      upload_uuid: "resume".into(),
      logical_bytes: Some(0),
      ..Default::default()
    },
  );
  setup
    .send_request(DataUpload::ArtifactUpload(tracked))
    .await;
  assert_matches!(setup.next_request(1.seconds()).await.unwrap().request_type,
    Some(Request_type::ArtifactUpload(request)) if request.upload_uuid == "resume");
  setup
    .send_response(ApiResponse {
      response_type: Some(Response_type::ArtifactUpload(UploadArtifactResponse {
        upload_uuid: "wrong-correlation".into(),
        state: ArtifactUploadState::STATE_RECEIVING.into(),
        ..Default::default()
      })),
      ..Default::default()
    })
    .await;
  assert!(response.await.is_err());
  setup.wait_for_reconnect_backoff_started().await;
}

#[tokio::test(start_paused = true)]
async fn sleep_mode() {
  let mut setup = Setup::new().await;
  setup.sleep_mode_active.send(true).unwrap();
  assert!(setup.next_stream(1.seconds()).await.unwrap().sleep_mode);
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      Some(StreamSettings {
        ping_interval: 60.seconds().into_proto(),
        ..Default::default()
      }),
      None,
    )
    .await;

  // We should not get a ping request while in sleep mode because we data idle.
  assert!(setup.next_request(61.seconds()).await.is_none());
}

#[tokio::test(start_paused = true)]
async fn opaque_client_state() {
  let mut setup = Setup::new_ex(
    Setup::make_nice_mock_updater(),
    Some(RuntimeUpdate {
      version_nonce: "test".to_string(),
      runtime: Some(bd_test_helpers::runtime::make_proto(vec![(
        bd_runtime::runtime::retry_backoff::BackoffGrowthFactorBasisPoints::path(),
        bd_test_helpers::runtime::ValueKind::Int(1500),
      )]))
      .into(),
      ..Default::default()
    }),
    None,
    None,
    Arc::new(EmptyMetadata),
  )
  .await;
  assert!(
    setup
      .next_stream(1.seconds())
      .await
      .unwrap()
      .opaque_client_state
      .is_none()
  );
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      Some(b"state".to_vec()),
    )
    .await;
  setup.close_stream().await;
  assert_eq!(
    setup
      .next_stream(2.seconds())
      .await
      .unwrap()
      .opaque_client_state,
    Some(b"state".to_vec())
  );
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      Some(b"state2".to_vec()),
    )
    .await;
  setup.close_stream().await;
  assert_eq!(
    setup
      .next_stream(3.seconds())
      .await
      .unwrap()
      .opaque_client_state,
    Some(b"state2".to_vec())
  );
  setup
    .handshake_response(
      HANDSHAKE_FLAG_CONFIG_UP_TO_DATE | HANDSHAKE_FLAG_RUNTIME_UP_TO_DATE,
      None,
      None,
    )
    .await;
  setup.close_stream().await;
  assert!(
    setup
      .next_stream(4.seconds())
      .await
      .unwrap()
      .opaque_client_state
      .is_none()
  );
}

#[tokio::test(start_paused = true)]
async fn labels_changed_during_handshake_and_in_flight_are_not_lost() {
  let mut setup = Setup::new().await;
  let handshake = setup.next_stream(1.seconds()).await.unwrap();
  assert!(
    handshake
      .state_update
      .as_ref()
      .unwrap()
      .labels_update
      .as_ref()
      .unwrap()
      .labels
      .is_empty()
  );
  let production = Labels::from([("channel".to_string(), "production".to_string())]);
  setup.labels_updates.send_replace(production.clone());
  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;
  let request = setup.next_request(1.seconds()).await.unwrap();
  let Some(Request_type::StateUpdate(update)) = request.request_type else {
    panic!("expected state update");
  };
  assert_eq!(
    update.labels_update.as_ref().unwrap().labels,
    production.into_iter().collect()
  );
  setup
    .labels_updates
    .send_replace(Labels::from([("channel".to_string(), "qa".to_string())]));
  setup.set_opaque_entity_id(Some("changed-while-awaiting-ack"));
  setup.labels_updates.send_replace(Labels::new());
  setup.state_update_response().await;
  let request = setup.next_request(1.seconds()).await.unwrap();
  let Some(Request_type::StateUpdate(update)) = request.request_type else {
    panic!("expected cleared labels");
  };
  assert!(update.labels_update.as_ref().unwrap().labels.is_empty());
  assert_eq!(
    update
      .opaque_entity_update
      .as_ref()
      .unwrap()
      .opaque_entity_id
      .as_deref(),
    Some("changed-while-awaiting-ack")
  );
  setup.state_update_response().await;
  assert!(setup.next_request(1.milliseconds()).await.is_none());
}

#[tokio::test(start_paused = true)]
async fn reconnect_and_restart_send_the_current_complete_labels() {
  let mut setup = Setup::new().await;
  setup.next_stream(1.seconds()).await.unwrap();
  let labels = Labels::from([("channel".to_string(), "qa".to_string())]);
  setup.labels_updates.send_replace(labels.clone());
  setup.close_stream().await;
  let handshake = setup
    .next_stream_allowing_state_updates(2.seconds())
    .await
    .unwrap();
  assert_eq!(
    handshake
      .state_update
      .as_ref()
      .unwrap()
      .labels_update
      .as_ref()
      .unwrap()
      .labels,
    labels.clone().into_iter().collect()
  );
  setup.api_task.take().unwrap().abort();
  setup.restart().await;
  let handshake = setup.next_stream(1.seconds()).await.unwrap();
  assert_eq!(
    handshake
      .state_update
      .as_ref()
      .unwrap()
      .labels_update
      .as_ref()
      .unwrap()
      .labels,
    labels.into_iter().collect()
  );
}

#[tokio::test(start_paused = true)]
async fn handshake_includes_opaque_entity_and_current_session() {
  let mut setup = Setup::new().await;
  setup.set_opaque_entity_id(Some("hashed-entity-1"));

  let handshake = setup.next_stream(1.seconds()).await.unwrap();
  let state_update = handshake.state_update.as_ref().unwrap();

  assert_eq!(
    Some("hashed-entity-1"),
    state_update
      .opaque_entity_update
      .as_ref()
      .unwrap()
      .opaque_entity_id
      .as_deref()
  );
  assert_eq!(1, state_update.started_sessions.len());
  assert_eq!(
    setup.session_strategy.session_id().unwrap().as_ref(),
    state_update.started_sessions[0].session_id.as_str()
  );
}

#[tokio::test(start_paused = true)]
async fn reconnect_handshake_picks_up_updated_opaque_entity_id() {
  let mut setup = Setup::new().await;

  let handshake = setup.next_stream(1.seconds()).await.unwrap();
  assert!(
    handshake
      .state_update
      .as_ref()
      .unwrap()
      .opaque_entity_update
      .as_ref()
      .unwrap()
      .opaque_entity_id
      .is_none()
  );

  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;

  setup.set_opaque_entity_id(Some("hashed-entity-2"));
  setup.close_stream().await;

  // The old stream can enqueue a final opaque-entity state update before the close is observed.
  // The reconnect assertion is about the handshake built for the new stream, so skip any
  // intervening state-update frame and inspect the next handshake request.
  let reconnect_handshake = setup
    .next_stream_allowing_state_updates(2.seconds())
    .await
    .unwrap();
  assert_eq!(
    Some("hashed-entity-2"),
    reconnect_handshake
      .state_update
      .as_ref()
      .unwrap()
      .opaque_entity_update
      .as_ref()
      .unwrap()
      .opaque_entity_id
      .as_deref()
  );
}

#[tokio::test(start_paused = true)]
async fn midstream_opaque_entity_updates_are_sent() {
  let mut setup = Setup::new().await;

  setup.next_stream(1.seconds()).await.unwrap();
  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;

  setup.set_opaque_entity_id(Some("hashed-entity-3"));
  let request = setup.next_request(1.seconds()).await.unwrap();
  let Some(Request_type::StateUpdate(state_update)) = request.request_type else {
    panic!("expected state update request, got {request:?}");
  };

  assert_eq!(
    Some("hashed-entity-3"),
    state_update
      .opaque_entity_update
      .as_ref()
      .unwrap()
      .opaque_entity_id
      .as_deref()
  );
  assert_eq!(state_update.started_sessions, [] as [StartedSession; 0]);

  setup.state_update_response().await;
  setup.set_opaque_entity_id(None);
  let request = setup.next_request(1.seconds()).await.unwrap();
  let Some(Request_type::StateUpdate(state_update)) = request.request_type else {
    panic!("expected state update request, got {request:?}");
  };

  assert!(
    state_update
      .opaque_entity_update
      .as_ref()
      .unwrap()
      .opaque_entity_id
      .is_none()
  );
}

#[tokio::test(start_paused = true)]
async fn session_state_update_is_resent_until_acked() {
  let mut setup = Setup::new().await;

  let handshake = setup.next_stream(1.seconds()).await.unwrap();
  let initial_session_id = handshake.state_update.as_ref().unwrap().started_sessions[0]
    .session_id
    .clone();
  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;
  setup.wait_for_cleared_pending_session_update().await;

  setup.session_strategy.start_new_session(None).unwrap();
  let next_session_id = setup.session_strategy.session_id().unwrap();

  let request = setup.next_request(1.seconds()).await.unwrap();
  let Some(Request_type::StateUpdate(state_update)) = request.request_type else {
    panic!("expected state update request, got {request:?}");
  };

  assert_eq!(1, state_update.started_sessions.len());
  assert_eq!(
    next_session_id.as_ref(),
    state_update.started_sessions[0].session_id.as_str()
  );

  setup.close_stream().await;
  let reconnect_handshake = setup.next_stream(2.seconds()).await.unwrap();
  let reconnect_started_sessions = &reconnect_handshake
    .state_update
    .as_ref()
    .unwrap()
    .started_sessions;
  assert_eq!(1, reconnect_started_sessions.len());
  assert_eq!(
    next_session_id.as_ref(),
    reconnect_started_sessions[0].session_id.as_str()
  );
  assert_ne!(initial_session_id, reconnect_started_sessions[0].session_id);

  setup
    .handshake_response(HANDSHAKE_FLAG_CONFIG_UP_TO_DATE, None, None)
    .await;
  setup.state_update_response().await;
}
