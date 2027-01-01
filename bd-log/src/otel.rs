// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

#[cfg(test)]
#[path = "./otel_test.rs"]
mod tests;

use crate::otel_reload::{Exporters, RoutingTracer};
use crate::server_capture::UnparentedSpan;
use crate::span_export::ExportControl;
use crate::{DEFAULT_FILTER_RULES, OtelSpanState, RegistryLayer};
use anyhow::anyhow;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
use opentelemetry::trace::{SpanContext, TraceContextExt, TracerProvider as _};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::runtime::{Tokio, TokioCurrentThread};
use opentelemetry_sdk::trace::span_processor_with_async_runtime::BatchSpanProcessor;
use opentelemetry_sdk::trace::{Sampler, SdkTracer, SdkTracerProvider, SpanExporter};
use std::fmt;
use std::sync::Arc;
use tokio::runtime::{Handle, RuntimeFlavor};
#[doc(hidden)]
pub use tracing as __tracing;
use tracing::span::Id;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::Registry;
use tracing_subscriber::registry::LookupSpan as _;

pub const OTEL_TARGET: &str = "bd_log::otel";
pub const TRACEPARENT_HEADER: &str = "traceparent";
pub const TRACESTATE_HEADER: &str = "tracestate";

//
// TraceContextHeaders
//

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TraceContextHeaders {
  pub traceparent: String,
  pub tracestate: Option<String>,
}

impl TraceContextHeaders {
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.traceparent.is_empty() && self.tracestate.as_deref().unwrap_or_default().is_empty()
  }
}

//
// TraceContextHeadersInjector
//

struct TraceContextHeadersInjector<'a> {
  headers: &'a mut TraceContextHeaders,
}

impl Injector for TraceContextHeadersInjector<'_> {
  fn set(&mut self, key: &str, value: String) {
    match key {
      TRACEPARENT_HEADER => self.headers.traceparent = value,
      TRACESTATE_HEADER => self.headers.tracestate = Some(value),
      _ => {},
    }
  }
}

//
// TraceContextHeadersExtractor
//

struct TraceContextHeadersExtractor<'a> {
  headers: &'a TraceContextHeaders,
}

impl Extractor for TraceContextHeadersExtractor<'_> {
  fn get(&self, key: &str) -> Option<&str> {
    match key {
      TRACEPARENT_HEADER if !self.headers.traceparent.is_empty() => Some(&self.headers.traceparent),
      TRACESTATE_HEADER => self.headers.tracestate.as_deref(),
      _ => None,
    }
  }

  fn keys(&self) -> Vec<&str> {
    let mut keys = vec![];

    if !self.headers.traceparent.is_empty() {
      keys.push(TRACEPARENT_HEADER);
    }

    if self.headers.tracestate.is_some() {
      keys.push(TRACESTATE_HEADER);
    }

    keys
  }
}

fn trace_context_propagator() -> TraceContextPropagator {
  TraceContextPropagator::new()
}

fn remote_span_context(headers: &TraceContextHeaders) -> Option<SpanContext> {
  if headers.traceparent.is_empty() {
    return None;
  }

  let extracted_context =
    trace_context_propagator().extract(&TraceContextHeadersExtractor { headers });
  let span_context = extracted_context.span().span_context().clone();

  span_context.is_valid().then_some(span_context)
}

#[must_use]
pub fn current_trace_context_headers() -> Option<TraceContextHeaders> {
  let current_context = opentelemetry::Context::current();
  let span_context = current_context.span().span_context().clone();

  if !span_context.is_valid() {
    return None;
  }

  let mut headers = TraceContextHeaders::default();
  trace_context_propagator().inject_context(
    &current_context,
    &mut TraceContextHeadersInjector {
      headers: &mut headers,
    },
  );

  if headers.traceparent.is_empty() {
    return None;
  }

  Some(headers)
}

#[must_use]
pub fn current_trace_request_id() -> Option<String> {
  let span_context = opentelemetry::Context::current()
    .span()
    .span_context()
    .clone();

  if !span_context.is_valid() {
    return None;
  }

  Some(format!(
    "{}-{}",
    span_context.trace_id(),
    span_context.span_id()
  ))
}

#[must_use]
pub fn set_remote_parent(span: &tracing::Span, headers: &TraceContextHeaders) -> bool {
  let Some(span_context) = remote_span_context(headers) else {
    return false;
  };

  let recording = span.with_subscriber(|(id, dispatch)| {
    dispatch.downcast_ref::<Exporters>().is_none()
      || dispatch
        .downcast_ref::<Registry>()
        .and_then(|registry| registry.span(id))
        .is_some_and(|span| {
          span
            .extensions()
            .get::<OtelSpanState>()
            .is_some_and(|state| {
              state
                .managed
                .as_ref()
                .is_none_or(|managed| managed.recording)
            })
        })
  });
  if recording != Some(true) {
    return false;
  }
  span
    .set_parent(opentelemetry::Context::new().with_remote_span_context(span_context))
    .is_ok()
}

//
// LogOutput
//

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum LogOutput {
  Stdout,
  #[default]
  Stderr,
}

//
// OtelLayer
//

/// A direct-to-OTEL tracing layer paired with its owning SDK tracer provider.
///
/// Construct via [`build_batch_otel_layer`] inside an [`OtelSink`] implementation so `bd-log`
/// retains ownership of target routing, reload safety, and conditional export control.
pub struct OtelLayer {
  pub(crate) tracer: SdkTracer,
  pub(crate) runtime: Option<Handle>,
  pub(crate) provider: SdkTracerProvider,
  pub(crate) control: ExportControl,
}

//
// OtelLayerOptions
//

/// SDK tracer provider configuration passed to [`build_batch_otel_layer`].
#[derive(Clone, Debug)]
pub struct OtelLayerOptions {
  pub tracer_name: String,
  pub resource: Resource,
  pub max_attributes_per_span: u32,
  pub max_events_per_span: u32,
}

//
// OtelSink
//

/// Pluggable OpenTelemetry collector sink installed by [`crate::SwapLogger`].
///
/// Concrete exporter transports (such as OTLP gRPC/HTTP in `bd-log-otlp`) implement this trait
/// outside `bd-log` so library crates using the tracing facade do not pull in exporter transports.
pub trait OtelSink: Send + Sync + fmt::Debug {
  fn mirror_to_output(&self) -> bool {
    false
  }

  fn build_layer(&self) -> anyhow::Result<OtelLayer>;
}

//
// LogConfig
//

#[derive(Clone, Debug)]
pub struct LogConfig {
  pub log_filter: String,
  pub output: LogOutput,
  pub ansi: bool,
  pub otel: Option<Arc<dyn OtelSink>>,
  pub server_policy: Option<Arc<dyn crate::server_capture::Policy>>,
}

impl LogConfig {
  #[must_use]
  pub fn with_otel(mut self, sink: impl OtelSink + 'static) -> Self {
    self.otel = Some(Arc::new(sink));
    self
  }
}

impl Default for LogConfig {
  fn default() -> Self {
    Self {
      log_filter: std::env::var("RUST_LOG").unwrap_or_else(|_| DEFAULT_FILTER_RULES.to_string()),
      output: LogOutput::Stderr,
      ansi: std::env::var("BD_LOG_ANSI").is_ok(),
      otel: None,
      server_policy: None,
    }
  }
}

pub(crate) fn is_direct_otel_target(metadata: &tracing::Metadata<'_>) -> bool {
  metadata.target() == OTEL_TARGET
}

pub(crate) fn is_not_direct_otel_target(metadata: &tracing::Metadata<'_>) -> bool {
  !is_direct_otel_target(metadata)
}

#[doc(hidden)]
#[must_use]
#[inline]
pub fn current_span_is_direct_otel() -> bool {
  tracing::Span::current()
    .metadata()
    .is_some_and(is_direct_otel_target)
}

/// Whether a span records `OTel` data or has a workflow close observation. Unlike
/// `Span::is_disabled`, this accounts for routing decisions made after tracing creates the span.
#[must_use]
pub fn span_is_recorded(span: &tracing::Span) -> bool {
  span_records(span, true)
}

/// Whether a span can supply an `OTel` parent ID. An observation-only span cannot.
#[must_use]
pub fn span_is_traced(span: &tracing::Span) -> bool {
  span_records(span, false)
}

fn span_records(span: &tracing::Span, include_observation: bool) -> bool {
  if !span.metadata().is_some_and(is_direct_otel_target) {
    return false;
  }
  span
    .with_subscriber(|(id, dispatch)| {
      let registered = dispatch
        .downcast_ref::<Registry>()
        .and_then(|registry| registry.span(id));
      if let Some(registered) = registered
        && let Some(state) = registered.extensions().get::<crate::OtelSpanState>()
      {
        return (include_observation && state.observation.is_some())
          || state
            .managed
            .as_ref()
            .is_none_or(|managed| managed.recording);
      }
      // Local and fixture layers may not attach routing state. An exporter-managed
      // pipeline does; don't treat a direct span opened before installation as admitted.
      dispatch.downcast_ref::<Exporters>().is_none()
    })
    .unwrap_or(false)
}

/// Resolve a conditional span's parent before evaluating its fields. The outer option controls
/// creation; the inner option is the explicit parent, or `None` for a standalone span.
#[doc(hidden)]
#[must_use]
pub fn if_parent_span_parent(
  callsite: &str,
  module: &str,
  effective_name: Option<&str>,
) -> Option<Option<Id>> {
  tracing::dispatcher::get_default(|dispatch| {
    // Inspect the current span without cloning a tracing handle just to check its routing.
    let current = dispatch.current_span();
    // Ordinary logging spans are transparent. Stop at the nearest OTel parent, even if it
    // is pending or disabled: don't bypass it and attach to a more distant recording span.
    let parent = current
      .id()
      .and_then(|id| dispatch.downcast_ref::<Registry>()?.span(id))
      .and_then(|span| {
        span
          .scope()
          .find(|span| is_direct_otel_target(span.metadata()))
      });
    if let Some(parent) = &parent
      && parent.extensions().get::<OtelSpanState>().map_or_else(
        // Local and fixture spans can lack exporter state. Once an exporter is installed,
        // a pre-install span is not an admitted parent and must take the policy preflight.
        || {
          dispatch
            .downcast_ref::<Exporters>()
            .and_then(Exporters::current)
            .is_none()
        },
        |state| {
          state
            .managed
            .as_ref()
            .is_none_or(crate::ManagedSpan::allows_child)
        },
      )
    {
      return Some(Some(parent.id()));
    }
    let generation = dispatch
      .downcast_ref::<Exporters>()
      .and_then(Exporters::current);
    let policy = generation
      .as_ref()
      .map(|generation| generation.control())
      .or_else(|| dispatch.downcast_ref::<ExportControl>())
      .and_then(ExportControl::server_policy);
    match policy?.unparented_span(callsite, module, effective_name) {
      UnparentedSpan::Skip => None,
      UnparentedSpan::StartRoot => Some(None),
      // An observation-only span keeps its logical ancestry so it can read scope fields.
      UnparentedSpan::Observe => Some(parent.map(|parent| parent.id())),
    }
  })
}

pub(crate) fn global_filter_rules(base_rules: &str, enable_direct_otel: bool) -> String {
  if !enable_direct_otel {
    return base_rules.to_string();
  }

  if base_rules.is_empty() {
    format!("{OTEL_TARGET}=trace")
  } else {
    // Force the dedicated OTEL target through the global gate so it reaches the collector even
    // when the ordinary log filter is narrower.
    format!("{base_rules},{OTEL_TARGET}=trace")
  }
}

/// Build a direct-to-OTEL [`OtelLayer`] backed by an async Tokio batch span processor.
pub fn build_batch_otel_layer<E>(
  exporter: E,
  options: OtelLayerOptions,
) -> anyhow::Result<OtelLayer>
where
  E: SpanExporter + 'static,
{
  let runtime_flavor = active_tokio_runtime_flavor()?;
  let control = ExportControl::default();
  let provider_builder = SdkTracerProvider::builder()
    // Async OTLP exporters run Tokio work and need a Tokio-backed processor instead of
    // the SDK's default dedicated thread, which has no reactor.
    .with_sampler(Sampler::AlwaysOn)
    .with_max_attributes_per_span(options.max_attributes_per_span)
    .with_max_events_per_span(options.max_events_per_span)
    .with_resource(options.resource);
  let provider = match runtime_flavor {
    RuntimeFlavor::CurrentThread => {
      // The upstream async batch processor blocks during shutdown. On a current-thread runtime it
      // must move its background work to a separate thread or shutdown can deadlock.
      let processor = BatchSpanProcessor::builder(exporter, TokioCurrentThread).build();
      provider_builder
        .with_span_processor(control.processor(processor))
        .build()
    },
    RuntimeFlavor::MultiThread => {
      let processor = BatchSpanProcessor::builder(exporter, Tokio).build();
      provider_builder
        .with_span_processor(control.processor(processor))
        .build()
    },
    other => {
      return Err(anyhow!(
        "unsupported tokio runtime flavor for OTEL batch exporter: {other:?}"
      ));
    },
  };
  Ok(OtelLayer {
    tracer: provider.tracer(options.tracer_name),
    provider,
    control,
    runtime: Some(Handle::current()),
  })
}

fn active_tokio_runtime_flavor() -> anyhow::Result<RuntimeFlavor> {
  Ok(Handle::try_current()?.runtime_flavor())
}

pub(crate) fn build_direct_otel_layer(exporters: Arc<Exporters>) -> RegistryLayer {
  crate::box_capturing_otel_layer(
    tracing_opentelemetry::layer()
      .with_tracer(RoutingTracer(exporters.clone()))
      .with_level(true)
      .with_location(false)
      .with_threads(false)
      .with_target(false),
    exporters,
  )
}

#[macro_export]
macro_rules! otel_span {
  ($level:expr, $name:expr) => {
    tracing::span!(target: $crate::OTEL_TARGET, $level, $name)
  };
  ($level:expr, $name:expr, $($fields:tt)*) => {
    tracing::span!(target: $crate::OTEL_TARGET, $level, $name, $($fields)*)
  };
}

/// Create a child when the parent admits tracing. Otherwise, the span stays off unless
/// selected by a workflow for standalone capture or observation.
#[macro_export]
macro_rules! otel_span_if_parent {
  ($level:expr, $name:expr $(, $($fields:tt)*)?) => {
    $crate::otel_span_if_parent!(@route None, $level, $name $(, $($fields)*)?)
  };
  (@route $effective:expr, $level:expr, $name:expr $(, $($fields:tt)*)?) => {{
    if let Some(parent) = $crate::otel::if_parent_span_parent($name, module_path!(), $effective) {
      $crate::otel::__tracing::span!(
        target: $crate::OTEL_TARGET,
        parent: parent,
        $level,
        $name,
        bd_log.if_parent = $crate::otel::__tracing::field::Empty
        $(, $($fields)*)?
      )
    } else {
      $crate::otel::__tracing::Span::none()
    }
  }};
}

#[macro_export]
macro_rules! otel_debug_span_if_parent {
  ($name:expr) => {
    $crate::otel_span_if_parent!(tracing::Level::DEBUG, $name)
  };
  ($name:expr, $($fields:tt)*) => {
    $crate::otel_span_if_parent!(tracing::Level::DEBUG, $name, $($fields)*)
  };
}

#[macro_export]
macro_rules! otel_info_span_if_parent {
  (effective: $effective:expr, $name:expr, $($fields:tt)*) => {{
    let effective = $effective;
    $crate::otel_span_if_parent!(
      @route Some(effective), tracing::Level::INFO, $name, otel.name = effective, $($fields)*
    )
  }};

  ($name:expr) => {
    $crate::otel_span_if_parent!(tracing::Level::INFO, $name)
  };
  ($name:expr, $($fields:tt)*) => {
    $crate::otel_span_if_parent!(tracing::Level::INFO, $name, $($fields)*)
  };
}

#[macro_export]
macro_rules! otel_debug_span {
  ($name:expr) => {
    $crate::otel_span!(tracing::Level::DEBUG, $name)
  };
  ($name:expr, $($fields:tt)*) => {
    $crate::otel_span!(tracing::Level::DEBUG, $name, $($fields)*)
  };
}

#[macro_export]
macro_rules! otel_info_span {
  ($name:expr) => {
    $crate::otel_span!(tracing::Level::INFO, $name)
  };
  ($name:expr, $($fields:tt)*) => {
    $crate::otel_span!(tracing::Level::INFO, $name, $($fields)*)
  };
}

#[macro_export]
macro_rules! otel_warn_span {
  ($name:expr) => {
    $crate::otel_span!(tracing::Level::WARN, $name)
  };
  ($name:expr, $($fields:tt)*) => {
    $crate::otel_span!(tracing::Level::WARN, $name, $($fields)*)
  };
}

#[macro_export]
macro_rules! otel_error_span {
  ($name:expr) => {
    $crate::otel_span!(tracing::Level::ERROR, $name)
  };
  ($name:expr, $($fields:tt)*) => {
    $crate::otel_span!(tracing::Level::ERROR, $name, $($fields)*)
  };
}

#[macro_export]
macro_rules! otel_event {
  ($level:expr, $($fields:tt)*) => {
    tracing::event!(target: $crate::OTEL_TARGET, $level, $($fields)*)
  };
}

#[macro_export]
macro_rules! otel_trace {
  ($($fields:tt)*) => {
    $crate::otel_event!(tracing::Level::TRACE, $($fields)*)
  };
}

#[macro_export]
macro_rules! otel_debug {
  ($($fields:tt)*) => {
    $crate::otel_event!(tracing::Level::DEBUG, $($fields)*)
  };
}

#[macro_export]
macro_rules! otel_info {
  ($($fields:tt)*) => {
    $crate::otel_event!(tracing::Level::INFO, $($fields)*)
  };
}

#[macro_export]
macro_rules! otel_warn {
  ($($fields:tt)*) => {
    $crate::otel_event!(tracing::Level::WARN, $($fields)*)
  };
}

#[macro_export]
macro_rules! otel_error {
  ($($fields:tt)*) => {
    $crate::otel_event!(tracing::Level::ERROR, $($fields)*)
  };
}
