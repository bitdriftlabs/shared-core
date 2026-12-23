// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

#[cfg(test)]
#[path = "./otel_test.rs"]
mod tests;

pub use crate::conditional_export::TraceCaptureLimits;
use crate::conditional_export::{CaptureGroup, ExportControl};
use crate::otel_reload::{Exporters, RoutingTracer};
use crate::server_capture::UnparentedSpan;
use crate::{DEFAULT_FILTER_RULES, OtelSpanState, RegistryLayer};
use anyhow::anyhow;
use opentelemetry::propagation::{Extractor, Injector, TextMapPropagator};
use opentelemetry::trace::{SpanContext, TraceContextExt, TracerProvider as _};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::runtime::{Tokio, TokioCurrentThread};
use opentelemetry_sdk::trace::span_processor_with_async_runtime::BatchSpanProcessor;
use opentelemetry_sdk::trace::{Sampler, SdkTracer, SdkTracerProvider, SpanExporter};
use std::fmt::{self, Display};
use std::future::Future;
use std::ops::Deref;
use std::sync::Arc;
use tokio::runtime::{Handle, RuntimeFlavor};
#[doc(hidden)]
pub use tracing as __tracing;
use tracing::Instrument as _;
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

// Used by the legacy error-only capture helper, which uses tracing's implicit parent.
#[doc(hidden)]
#[must_use]
#[inline]
pub fn current_span_is_direct_otel() -> bool {
  tracing::Span::current()
    .metadata()
    .is_some_and(is_direct_otel_target)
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

//
// ConditionalTrace
//

// TODO(server-workflows): Migrate error-only capture callers to workflows once they can express
// the same completion/cancellation contract. Keep this independent routing until that migration.
/// An independently retained local capture whose decision applies to its controlled child spans.
/// Clones share one decision. Dropping the last handle without a decision discards the capture.
/// Only the existing dedicated OTEL target is recorded; ordinary library spans stay excluded.
/// Propagate a tracing parent handle to detached tasks so their membership is registered before
/// lazy SDK span creation. Trace parentage does not determine local capture ownership.
#[derive(Clone, Debug)]
pub struct ConditionalTrace {
  span: tracing::Span,
  decision: Arc<CaptureDecision>,
  has_ambient_parent: bool,
}

//
// CaptureDecision
//

#[derive(Debug)]
struct CaptureDecision(Option<CaptureGroup>);

impl Drop for CaptureDecision {
  fn drop(&mut self) {
    if let Some(group) = &self.0 {
      group.decide(false);
    }
  }
}

impl ConditionalTrace {
  /// Register a newly created, unstarted capture span with no tracing parent.
  /// The OTEL parent is set separately so nested captures keep independent ownership.
  /// Prefer `otel_span_on_error!` for capture creation.
  #[doc(hidden)]
  #[must_use]
  pub fn new(span: tracing::Span, limits: TraceCaptureLimits) -> Self {
    let has_ambient_parent = current_span_is_direct_otel();
    let parent_context = if has_ambient_parent {
      tracing::Span::current().context()
    } else {
      opentelemetry::Context::new()
    };
    let group = span
      .with_subscriber(|(id, dispatch)| {
        let generation = dispatch
          .downcast_ref::<Registry>()?
          .span(id)?
          .extensions()
          .get::<OtelSpanState>()
          .map(|state| state.generation.clone());
        generation
          .as_ref()
          .map(|generation| generation.control())
          .or_else(|| dispatch.downcast_ref::<ExportControl>())?
          .register_root(&span, limits)
      })
      .flatten();
    if let Some(group) = &group {
      let _ = span.set_parent(parent_context.with_value(group.clone()));
    }
    Self {
      span,
      decision: Arc::new(CaptureDecision(group)),
      has_ambient_parent,
    }
  }

  /// Whether the entered parent at capture creation was a direct `OTel` span.
  #[must_use]
  pub fn has_ambient_parent(&self) -> bool {
    self.has_ambient_parent
  }

  /// Retain the complete local group when its spans close. The first decision is final.
  pub fn retain(&self) {
    self.decide(true);
  }

  fn decide(&self, retain: bool) {
    if let Some(group) = &self.decision.0 {
      group.decide(retain);
    }
  }
}

impl Deref for ConditionalTrace {
  type Target = tracing::Span;

  fn deref(&self) -> &Self::Target {
    &self.span
  }
}

/// Instrument a Result-returning future and export its local trace only on the final error.
/// Cancellation leaves the span suppressed. The span must be created with `otel_span_on_error!`.
pub fn instrument_on_error<F, T, E>(
  future: F,
  span: ConditionalTrace,
) -> impl Future<Output = Result<T, E>>
where
  F: Future<Output = Result<T, E>>,
  E: Display,
{
  instrument_with_retention(future, span, false)
}

/// Export final errors, selected successes, and completed operations with a direct OTEL parent.
/// Parent eligibility uses the legacy direct-parent check at capture creation; cancellation
/// remains suppressed in every case.
pub fn instrument_on_error_or_sample<F, T, E>(
  future: F,
  span: ConditionalTrace,
  retain_on_success: bool,
) -> impl Future<Output = Result<T, E>>
where
  F: Future<Output = Result<T, E>>,
  E: Display,
{
  let retain_on_success = retain_on_success || span.has_ambient_parent();
  instrument_with_retention(future, span, retain_on_success)
}

fn instrument_with_retention<F, T, E>(
  future: F,
  span: ConditionalTrace,
  retain_on_success: bool,
) -> impl Future<Output = Result<T, E>>
where
  F: Future<Output = Result<T, E>>,
  E: Display,
{
  let cancellation = CaptureDecision(span.decision.0.clone());
  async move {
    let result = future.instrument(span.span.clone()).await;
    if let Err(error) = &result {
      let description: String = error.to_string().chars().take(1_024).collect();
      span.record("otel.status_code", "ERROR");
      span.record("otel.status_description", description.as_str());
    }
    span.decide(result.is_err() || retain_on_success);
    drop(cancellation);
    result
  }
}

/// Create an independently retained capture beneath the current direct OTEL parent, or a trace root
/// when no such parent exists. It intentionally keeps the legacy direct-parent check.
/// Use `otel::instrument_on_error` to decide retention from the operation's final Result.
/// Local debug lifecycle output can still display suppressed spans; only collector export is gated.
/// Use `limits: TraceCaptureLimits { ... }` before the name to override the default buffer limits.
#[macro_export]
macro_rules! otel_span_on_error {
  (limits: $limits:expr, $name:expr $(, $($fields:tt)*)?) => {{
    let span = $crate::otel::__tracing::span!(
      target: $crate::OTEL_TARGET,
      parent: None,
      $crate::otel::__tracing::Level::INFO,
      $name,
      bd_log.conditional = $crate::otel::__tracing::field::Empty,
      otel.status_code = $crate::otel::__tracing::field::Empty,
      otel.status_description = $crate::otel::__tracing::field::Empty
      $(, $($fields)*)?
    );
    $crate::otel::ConditionalTrace::new(span, $limits)
  }};
  ($name:expr $(, $($fields:tt)*)?) => {{
    $crate::otel_span_on_error!(
      limits: $crate::otel::TraceCaptureLimits::default(),
      $name $(, $($fields)*)?
    )
  }};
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
