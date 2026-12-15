// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use crate::logger::{LoggerArgs, LoggerHolder};
use crate::synthetic_artifact::{ArtifactInput, ProfileParent, ProfileSubmission};
use crate::types::{LogLevel, LogType, RuntimeValueType};
use bd_logger::Block;
use bd_shutdown::real_graceful_shutdown;
use futures::future;
use futures::prelude::*;
use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::path::Path;
use std::process::exit;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tarpc::server::Channel;
use tarpc::tokio_serde::formats::Json;

#[tarpc::service]
pub trait Remote {
  async fn breakpoint();
  async fn stop();
  async fn flush(non_blocking: bool) -> Result<(), String>;
  async fn log(
    log_level: LogLevel,
    log_type: LogType,
    message: String,
    fields: HashMap<String, String>,
    capture_session: bool,
    block: bool,
  );
  async fn process_crash_reports();
  async fn synthetic_reports() -> Result<Vec<ProfileParent>, String>;
  async fn enqueue_synthetic_profile(
    input: ArtifactInput,
    report_ids: Vec<String>,
  ) -> Result<ProfileSubmission, String>;
  async fn get_runtime_value(name: String, value_type: RuntimeValueType) -> String;
  async fn get_api_url() -> String;
  async fn get_current_session_id() -> Option<String>;
  async fn start_new_session();
  async fn set_sleep_mode(enabled: bool);
  async fn set_feature_flag(name: String, variant: Option<String>);
  async fn set_entity_id(entity_id: String);
  async fn set_labels(labels: BTreeMap<String, String>) -> Result<(), String>;
  async fn add_field(key: String, value: String);
  async fn remove_field(key: String);
}

#[derive(Clone)]
struct Server {
  #[allow(unused)]
  addr: SocketAddr,
  api_url: String,
}

async fn spawn(fut: impl Future<Output = ()> + Send + 'static) {
  tokio::spawn(fut);
}

static LOGGER: parking_lot::Mutex<Option<Arc<LoggerHolder>>> = parking_lot::Mutex::new(None);

fn current_logger() -> Option<Arc<LoggerHolder>> {
  LOGGER.lock().clone()
}

fn log_current_session(logger: &LoggerHolder) {
  match logger.current_session_id() {
    Ok(session_id) => {
      log::info!("current session ID: {session_id}");
    },
    Err(e) => {
      log::warn!("failed to load current session ID: {e}");
    },
  }
}

fn log_current_entity(logger: &LoggerHolder) {
  match logger.current_entity_id() {
    Some(entity_id) => {
      log::info!("current entity ID: {entity_id}");
    },
    None => {
      log::info!("current entity ID: <unset>");
    },
  }
}

fn log_previous_session(logger: &LoggerHolder) {
  match logger.previous_process_session_id() {
    Some(session_id) => {
      log::info!("previous session ID: {session_id}");
    },
    None => {
      log::info!("previous session ID: <unset>");
    },
  }
}

fn spawn_session_update_logging(logger: Arc<LoggerHolder>) {
  let mut updates = logger.subscribe_session_updates();
  tokio::spawn(async move {
    while updates.changed().await.is_ok() {
      match logger.try_current_session_id() {
        Ok(session_id) => {
          log::info!("current session ID: {session_id}");
        },
        Err(e) => {
          log::warn!("failed to read current session ID after update: {e}");
        },
      }
    }
  });
}

fn shutdown_logger() {
  if let Some(logger) = LOGGER.lock().take() {
    logger.flush_and_stop();
  }
}

pub async fn start(sdk_directory: &Path, args: &LoggerArgs, port: u16) -> anyhow::Result<()> {
  let startup_started_at = Instant::now();
  let logger = Arc::new(crate::logger::make_logger(sdk_directory, args).await?);
  logger.start();
  log_current_session(logger.as_ref());
  logger.log_sdk_start(startup_started_at.elapsed().try_into().unwrap_or_default());
  log_current_entity(logger.as_ref());
  log_previous_session(logger.as_ref());
  spawn_session_update_logging(logger.clone());
  LOGGER.lock().replace(logger);

  let server_addr = (IpAddr::V6(Ipv6Addr::LOCALHOST), port);
  let mut listener = tarpc::serde_transport::tcp::listen(&server_addr, Json::default).await?;

  listener.config_mut().max_frame_length(usize::MAX);
  let listener = listener
    .filter_map(|r| future::ready(r.ok())) // Ignore accept errors.
    .map(tarpc::server::BaseChannel::with_defaults)
    .map(|channel| {
      let server = Server {
        addr: channel.transport().peer_addr().unwrap(),
        api_url: args.api_url.clone(),
      };
      channel.execute(server.serve()).for_each(spawn)
    })
    // Max 10 channels.
    .buffer_unordered(10)
    .for_each(|()| async {});
  tokio::pin!(listener);

  // Mirror the SDK shutdown flow by racing the server loop against process termination and
  // flushing buffered state before shutting the logger down.
  let should_exit = tokio::select! {
    () = &mut listener => false,
    () = real_graceful_shutdown() => true,
  };

  shutdown_logger();

  if should_exit {
    exit(0);
  }

  Ok(())
}

impl Remote for Server {
  fn synthetic_reports(
    self,
    _: tarpc::context::Context,
  ) -> impl Future<Output = Result<Vec<ProfileParent>, String>> {
    let result = current_logger()
      .ok_or_else(|| "logger is not running".to_string())
      .and_then(|logger| {
        logger
          .synthetic_profiles
          .as_ref()
          .map(|profiles| profiles.reports())
          .ok_or_else(|| {
            "start with --attachment-fixture-directory to enable synthetic artifacts".to_string()
          })
      });
    future::ready(result)
  }

  async fn enqueue_synthetic_profile(
    self,
    _: tarpc::context::Context,
    input: ArtifactInput,
    report_ids: Vec<String>,
  ) -> Result<ProfileSubmission, String> {
    let logger = current_logger().ok_or_else(|| "logger is not running".to_string())?;
    let profiles = logger.synthetic_profiles.as_ref().ok_or_else(|| {
      "start with --attachment-fixture-directory to enable synthetic artifacts".to_string()
    })?;
    profiles
      .submit(input, report_ids)
      .await
      .map_err(|error| error.to_string())
  }

  fn breakpoint(self, _: tarpc::context::Context) -> impl Future<Output = ()> {
    #[allow(unused)]
    if current_logger().is_some() {
      unsafe {
        libc::raise(libc::SIGTRAP);
      }
    }
    future::ready(())
  }

  async fn stop(self, _: tarpc::context::Context) {
    shutdown_logger();
    exit(0);
  }

  async fn flush(self, _: tarpc::context::Context, non_blocking: bool) -> Result<(), String> {
    let logger = current_logger().ok_or_else(|| "logger is not running".to_string())?;
    let handle = logger.logger.lock().new_logger_handle();
    tokio::task::spawn_blocking(move || {
      let block = if non_blocking {
        Block::No
      } else {
        Block::Yes {
          timeout: Duration::from_secs(5),
          poll_callback: None,
        }
      };
      handle.flush_state_with_result(block)
    })
    .await
    .map_err(|error| error.to_string())?
    .map_err(|error| error.to_string())
  }

  fn set_sleep_mode(self, _: tarpc::context::Context, enabled: bool) -> impl Future<Output = ()> {
    if let Some(logger) = current_logger() {
      logger.set_sleep_mode(enabled);
    }
    future::ready(())
  }

  fn log(
    self,
    _: ::tarpc::context::Context,
    log_level: LogLevel,
    log_type: LogType,
    message: String,
    fields: HashMap<String, String>,
    capture_session: bool,
    block: bool,
  ) -> impl Future<Output = ()> {
    if let Some(logger) = current_logger() {
      logger.log(
        log_level.into(),
        log_type.into(),
        message,
        fields,
        capture_session,
        block,
      );
    }
    future::ready(())
  }

  fn process_crash_reports(self, _: ::tarpc::context::Context) -> impl Future<Output = ()> {
    if let Some(logger) = current_logger() {
      logger.process_crash_reports();
    }
    future::ready(())
  }

  fn get_runtime_value(
    self,
    _: ::tarpc::context::Context,
    name: String,
    value_type: RuntimeValueType,
  ) -> impl Future<Output = String> {
    future::ready(current_logger().as_ref().map_or_else(
      || "<unset>".to_owned(),
      |logger| logger.get_runtime_value(&name, value_type),
    ))
  }

  fn get_api_url(self, _: ::tarpc::context::Context) -> impl Future<Output = String> {
    future::ready(self.api_url)
  }

  fn get_current_session_id(
    self,
    _: ::tarpc::context::Context,
  ) -> impl Future<Output = Option<String>> {
    future::ready(
      current_logger().and_then(|logger| match logger.current_session_id() {
        Ok(session_id) => Some(session_id.to_string()),
        Err(e) => {
          log::warn!("failed to get current session ID: {e}");
          None
        },
      }),
    )
  }

  fn start_new_session(self, _: ::tarpc::context::Context) -> impl Future<Output = ()> {
    if let Some(logger) = current_logger() {
      logger.start_new_session();
    }
    future::ready(())
  }

  fn set_feature_flag(
    self,
    _: ::tarpc::context::Context,
    name: String,
    variant: Option<String>,
  ) -> impl Future<Output = ()> {
    if let Some(logger) = current_logger() {
      logger.set_feature_flag(name, variant);
    }
    future::ready(())
  }

  fn set_entity_id(
    self,
    _: ::tarpc::context::Context,
    entity_id: String,
  ) -> impl Future<Output = ()> {
    if let Some(logger) = current_logger() {
      logger.set_entity_id(&entity_id);
      log_current_entity(logger.as_ref());
    }
    future::ready(())
  }

  fn add_field(
    self,
    _: ::tarpc::context::Context,
    key: String,
    value: String,
  ) -> impl Future<Output = ()> {
    if let Some(logger) = current_logger() {
      logger.add_field(key, value);
    }
    future::ready(())
  }

  fn set_labels(
    self,
    _: tarpc::context::Context,
    labels: BTreeMap<String, String>,
  ) -> impl Future<Output = Result<(), String>> {
    let result = current_logger()
      .ok_or_else(|| "logger is not running".to_string())
      .and_then(|logger| {
        logger
          .replace_labels(labels)
          .map_err(|error| error.to_string())
      });
    future::ready(result)
  }

  fn remove_field(self, _: ::tarpc::context::Context, key: String) -> impl Future<Output = ()> {
    if let Some(logger) = current_logger() {
      logger.remove_field(&key);
    }
    future::ready(())
  }
}
