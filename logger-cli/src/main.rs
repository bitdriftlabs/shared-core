// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use crate::cli::{ColorMode, Command, EnableFlag, FieldPairs, Options};
use clap::Parser;
use logger_cli::service::RemoteClient;
use logger_cli::synthetic_artifact::ArtifactInput;
use logger_cli::synthetic_fixture::{FixtureOptions, generate};
use std::env;
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tarpc::tokio_serde::formats::Json;
use tarpc::{client, context};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Registry};

mod cli;
mod fake_crash;
mod stats_observation;

fn reset_sdk_directory(sdk_directory: &Path) -> anyhow::Result<()> {
  if sdk_directory.exists() {
    log::info!(
      "removing existing logger-cli data directory: {}",
      sdk_directory.display()
    );
    std::fs::remove_dir_all(sdk_directory)?;
  }

  std::fs::create_dir_all(sdk_directory)?;
  Ok(())
}

fn resolve_sdk_directory(args: &Options) -> anyhow::Result<PathBuf> {
  if let Some(sdk_directory) = args.sdk_directory.clone() {
    return Ok(sdk_directory);
  }

  let home = env::var("HOME")?;
  Ok(Path::new(&home).join(".local").join("bd-logger-cli"))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
  let args = crate::cli::Options::parse();
  init_tracing(args.log_color);

  match args.command {
    Command::GenerateAttachment(ref cmd) => {
      let manifest = generate(
        &cmd.output,
        &FixtureOptions {
          size_bytes: cmd.size_bytes,
          kind: cmd.kind,
          pattern: cmd.pattern,
          seed: cmd.seed,
        },
      )
      .await?;
      println!("{}", serde_json::to_string(&manifest)?);
    },
    Command::SyntheticReports => {
      with_logger(&args, async |logger| {
        let reports = logger
          .synthetic_reports(context::current())
          .await?
          .map_err(|error| anyhow::anyhow!(error))?;
        println!("{}", serde_json::to_string(&reports)?);
        Ok(())
      })
      .await?;
    },
    Command::EnqueueSyntheticProfile(ref cmd) => {
      with_logger(&args, async |logger| {
        let mut ctx = context::current();
        ctx.deadline = Instant::now() + Duration::from_secs(300);
        let submitted = logger
          .enqueue_synthetic_profile(
            ctx,
            ArtifactInput {
              file: cmd.file.clone(),
              source: cmd.source,
              offset_bytes: cmd.offset_bytes,
              content_type: cmd.content_type.clone(),
            },
            cmd.parent.clone(),
          )
          .await?
          .map_err(|error| anyhow::anyhow!(error))?;
        println!("{}", serde_json::to_string(&submitted)?);
        Ok(())
      })
      .await?;
    },
    Command::EnqueueArtifacts(ref cmd) => {
      let sdk_directory = resolve_sdk_directory(&args)?;
      let report_dir = &sdk_directory.join("reports/new");
      std::fs::create_dir_all(report_dir)?;
      for path in &cmd.path {
        let source_path = Path::new(&path);
        std::fs::copy(
          source_path,
          report_dir.join(source_path.file_name().unwrap()),
        )?;
      }
    },
    Command::EnqueueFakeCrash(ref cmd) => {
      let sdk_directory = resolve_sdk_directory(&args)?;
      let path = fake_crash::write_pending_report(&sdk_directory, cmd)?;
      eprintln!("queued fake crash report: {}", path.display());

      if cmd.upload && !cmd.current_session {
        with_logger(&args, async |logger| {
          logger.process_crash_reports(context::current()).await?;
          Ok(())
        })
        .await?;
      }
    },
    Command::Start(ref cmd) => {
      let logger_args = cmd.clone().try_into()?;
      let sdk_directory = resolve_sdk_directory(&args)?;
      if cmd.clean_data_dir {
        reset_sdk_directory(&sdk_directory)?;
      } else {
        std::fs::create_dir_all(&sdk_directory)?;
      }

      stats_observation::configure(&args, &sdk_directory)?;

      let port = args.port;
      eprintln!("starting server on :{port}");
      logger_cli::service::start(&sdk_directory, &logger_args, port).await?;
    },
    Command::Log(ref cmd) => {
      with_logger(&args, async |logger| {
        logger
          .log(
            context::current(),
            cmd.log_level.clone(),
            cmd.log_type.clone(),
            cmd.message.clone(),
            FieldPairs(cmd.field.clone()).into(),
            cmd.capture_session,
            cmd.block,
          )
          .await?;
        Ok(())
      })
      .await?;
    },
    Command::Flush { non_blocking } => {
      with_logger(&args, async |logger| {
        logger
          .flush(context::current(), non_blocking)
          .await?
          .map_err(|error| anyhow::anyhow!(error))
      })
      .await?;
    },
    Command::NewSession => {
      with_logger(&args, async |logger| {
        logger.start_new_session(context::current()).await?;
        let session_url = get_current_session_url(&logger).await?;
        eprintln!("new session: {session_url}");
        Ok(())
      })
      .await?;
    },
    Command::Timeline => {
      with_logger(&args, async |logger| {
        let session_url = get_current_session_url(&logger).await?;
        std::process::Command::new("open")
          .arg(session_url)
          .output()?;
        Ok(())
      })
      .await?;
    },
    Command::Trap => {
      with_logger(&args, async |logger| {
        logger.breakpoint(context::current()).await?;
        Ok(())
      })
      .await?;
    },
    Command::UploadArtifacts => {
      with_logger(&args, async |logger| {
        logger.process_crash_reports(context::current()).await?;
        Ok(())
      })
      .await?;
    },
    Command::SetSleepMode(ref cmd) => {
      with_logger(&args, async |logger| {
        logger
          .set_sleep_mode(context::current(), cmd.enabled == EnableFlag::On)
          .await?;
        Ok(())
      })
      .await?;
    },
    Command::PrintRuntimeValue(ref cmd) => {
      with_logger(&args, async |logger| {
        let name = cmd.name.clone();
        eprintln!(
          "{name}: {}",
          logger
            .get_runtime_value(context::current(), name.clone(), cmd.type_)
            .await?,
        );
        Ok(())
      })
      .await?;
    },
    Command::SetFeatureFlag(ref cmd) => {
      with_logger(&args, async |logger| {
        logger
          .set_feature_flag(context::current(), cmd.name.clone(), cmd.variant.clone())
          .await?;
        Ok(())
      })
      .await?;
    },
    Command::SetEntityId(ref cmd) => {
      with_logger(&args, async |logger| {
        logger
          .set_entity_id(context::current(), cmd.entity_id.clone())
          .await?;
        Ok(())
      })
      .await?;
    },
    Command::SetLabels(ref cmd) => {
      let labels = cmd.label_map()?;
      with_logger(&args, async |logger| {
        logger
          .set_labels(context::current(), labels)
          .await?
          .map_err(|error| anyhow::anyhow!(error))
      })
      .await?;
    },
    Command::AddField(ref cmd) => {
      with_logger(&args, async |logger| {
        logger
          .add_field(context::current(), cmd.key.clone(), cmd.value.clone())
          .await?;
        Ok(())
      })
      .await?;
    },
    Command::RemoveField(ref cmd) => {
      with_logger(&args, async |logger| {
        logger
          .remove_field(context::current(), cmd.key.clone())
          .await?;
        Ok(())
      })
      .await?;
    },
    Command::Stop => {
      let addr = format!("{}:{}", args.host, args.port);
      let mut transport = tarpc::serde_transport::tcp::connect(addr, Json::default);
      transport.config_mut().max_frame_length(usize::MAX);
      let client = RemoteClient::new(client::Config::default(), transport.await?).spawn();

      client.stop(context::current()).await?;
    },
  }

  Ok(())
}

async fn with_logger<F>(args: &Options, f: F) -> anyhow::Result<()>
where
  F: AsyncFnOnce(RemoteClient) -> anyhow::Result<()>,
{
  let addr = format!("{}:{}", args.host, args.port);
  let mut transport = tarpc::serde_transport::tcp::connect(addr, Json::default);
  transport.config_mut().max_frame_length(usize::MAX);
  let logger = RemoteClient::new(client::Config::default(), transport.await?).spawn();
  f(logger).await?;
  Ok(())
}

async fn get_current_session_id(logger: &RemoteClient) -> anyhow::Result<String> {
  logger
    .get_current_session_id(context::current())
    .await?
    .ok_or_else(|| anyhow::anyhow!("current session ID is unavailable"))
}

async fn get_current_session_url(logger: &RemoteClient) -> anyhow::Result<String> {
  let session_id = get_current_session_id(logger).await?;
  get_session_url(logger, &session_id).await
}

async fn get_session_url(logger: &RemoteClient, session_id: &str) -> anyhow::Result<String> {
  let api_url = logger.get_api_url(context::current()).await?;
  let base_url = api_url.replace("api.", "timeline.");
  Ok(format!("{base_url}/session/{session_id}"))
}

fn init_tracing(color_mode: ColorMode) {
  // Default to terminal-aware logging so redirected output stays machine-readable,
  // while still allowing explicit overrides for interactive use.
  let stderr = tracing_subscriber::fmt::layer()
    .with_writer(std::io::stderr)
    .with_ansi(ansi_enabled(color_mode))
    .with_line_number(true)
    .with_thread_ids(true)
    .compact();

  let filter = EnvFilter::new(
    std::env::var("RUST_LOG")
      .as_deref()
      .unwrap_or("info,tarpc=error"),
  );

  Registry::default().with(filter).with(stderr).init();
}

fn ansi_enabled(color_mode: ColorMode) -> bool {
  match color_mode {
    ColorMode::Always => true,
    ColorMode::Never => false,
    ColorMode::Auto => std::io::stderr().is_terminal() && env::var_os("NO_COLOR").is_none(),
  }
}
