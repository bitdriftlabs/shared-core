// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! `bd-log` installs a single `tracing` subscriber stack that can drive two different outputs:
//! a local human-readable formatter and, when configured, an OTEL span exporter.
//!
//! The routing rules are easier to reason about if you separate them into three pieces:
//!
//! 1. The global filter, which comes from `RUST_LOG` by default or from [`LogConfig::log_filter`].
//! 2. The local formatter layer, which writes compact logs to stderr by default or to stdout when
//!    [`LogConfig::output`] is set to [`LogOutput::Stdout`].
//! 3. The optional OTEL layer, which only receives spans and events emitted on [`OTEL_TARGET`].
//!
//! Ordinary `log` macros are bridged into `tracing` through `LogTracer`, so `log::info!`,
//! ordinary `tracing` events, and `#[tracing::instrument]` spans all go through the same
//! subscriber stack and are filtered by the same top-level rules.
//!
//! With the default configuration (`SwapLogger::initialize()`):
//!
//! - `RUST_LOG` controls which events reach the subscriber. If `RUST_LOG` is unset, the crate uses
//!   `DEFAULT_FILTER_RULES`.
//! - Output goes to stderr.
//! - ANSI color is disabled unless `BD_LOG_ANSI` is set.
//! - Set `BD_LOG_DEBUG_DIRECT_OTEL_SPANS=1` to emit local `new`/`close` span lifecycle lines for
//!   OTEL-targeted spans. This is intended for local debugging and test runs.
//! - No OTEL exporter is installed, so every event that passes the filter only goes to the local
//!   formatter.
//!
//! With OTEL disabled, spans or events emitted with the helper macros in [`otel`] are not treated
//! specially unless `BD_LOG_DEBUG_DIRECT_OTEL_SPANS` is set. They still use the dedicated target
//! name, but they only follow the normal local output path and are filtered like any other target.
//! When `BD_LOG_DEBUG_DIRECT_OTEL_SPANS` is set, `bd-log` also widens the global filter with
//! `bd_log::otel=trace` so those spans are visible locally even if `RUST_LOG` would not normally
//! match that target.
//!
//! With OTEL enabled (`LogConfig { otel: Some(..), .. }`):
//!
//! - The OTEL layer receives only items whose target is [`OTEL_TARGET`].
//! - The global filter is widened with `bd_log::otel=trace` so direct-to-OTEL spans are not
//!   accidentally dropped just because the ordinary `RUST_LOG` filter is narrower.
//! - All non-OTEL-targeted logs still follow the normal `log_filter` rules and only go to the local
//!   formatter.
//!
//! `mirror_to_output` controls whether OTEL-targeted items are also written to the local output:
//!
//! - `mirror_to_output = false`: direct-to-OTEL spans and events go only to the OTEL exporter and
//!   are hidden from stdout or stderr.
//! - `mirror_to_output = true`: direct-to-OTEL spans and events go to both the OTEL exporter and
//!   the local formatter.
//!
//! `BD_LOG_DEBUG_DIRECT_OTEL_SPANS` is separate from `mirror_to_output`: it only prints OTEL-
//! targeted span lifecycle records locally, and it works even when no OTEL exporter is configured.
//!
//! Initialization is intentionally two-stage. Call [`SwapLogger::initialize`] early if you want
//! local stderr logging during startup, then call [`SwapLogger::initialize_with_config`] or
//! [`SwapLogger::configure`] later once real config has loaded. The second call does not install a
//! second global subscriber; it reloads the active filter and layer set in place so output routing
//! can change from "local only" to "local plus OTEL" safely.
//!
//! [`SwapLogger::swap`] is narrower than reconfiguration: it only updates the active filter string.
//! It does not change the output destination or attach or detach the OTEL exporter.

#[cfg(test)]
#[path = "./lib_test.rs"]
mod tests;

pub mod otel;
mod otel_reload;
pub mod server_capture;
mod span_export;
#[doc(hidden)]
pub mod test;

use anyhow::anyhow;
pub use otel::{
  LogConfig,
  LogOutput,
  OTEL_TARGET,
  OtelLayer,
  OtelLayerOptions,
  OtelSink,
  TRACEPARENT_HEADER,
  TRACESTATE_HEADER,
  TraceContextHeaders,
  current_trace_context_headers,
  current_trace_request_id,
  set_remote_parent,
};
use otel_reload::{Exporters, Generation};
use server_capture::{
  CloseAction,
  CloseFilter,
  ClosingGuard,
  EventOutput,
  FieldLimits,
  FieldVisitor,
  Fields,
  ManagedSpan,
  ObservationRule,
  ObservationScope,
  Policy,
  RootContext,
  RoutingName,
  SpanObservation,
  SpanParent,
  SpanRoute,
  with_event_name,
};
use span_export::ExportControl;
use std::cell::OnceCell;
use std::collections::HashSet;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex};
use std::{fmt, io};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::Interest;
use tracing::{Event, Metadata};
use tracing_subscriber::field::RecordFields;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::fmt::FormatFields;
use tracing_subscriber::fmt::format::{Compact, DefaultFields, FmtSpan, Writer};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::registry::SpanRef;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer, Registry};

const DEFAULT_FILTER_RULES: &str = "info,aws_config=warn,aws_smithy_http_tower=warn";
pub const DEBUG_DIRECT_OTEL_SPANS_ENV: &str = "BD_LOG_DEBUG_DIRECT_OTEL_SPANS";

type RegistryLayer = Box<dyn Layer<Registry> + Send + Sync + 'static>;
type ReloadFilterFn = Box<dyn FnMut(EnvFilter) -> anyhow::Result<()> + Send>;
type ReloadLayersFn = Box<dyn FnMut(Vec<RegistryLayer>) -> anyhow::Result<()> + Send>;
type ConsoleFmtLayer = tracing_subscriber::fmt::Layer<
  Registry,
  DefaultFields,
  tracing_subscriber::fmt::format::Format<Compact>,
  ConsoleWriter,
>;
type MetadataPredicate = fn(&Metadata<'_>) -> bool;
use std::any::TypeId;

// The local debug-only OTEL span view uses a second fmt layer alongside the normal output layer.
// `tracing-subscriber` stores formatted span fields in extensions keyed by the formatter type, so
// if both layers use `DefaultFields` they will append into the same stored field buffer. That is
// what caused the duplicated `foo=... foo=...` output on synthesized close events. Give the debug
// layer its own field formatter type so its cached fields are isolated from the normal fmt layer.
#[derive(Debug, Default)]
struct DirectOtelDebugFields(DefaultFields);

impl<'writer> FormatFields<'writer> for DirectOtelDebugFields {
  fn format_fields<R: RecordFields>(&self, writer: Writer<'writer>, fields: R) -> fmt::Result {
    self.0.format_fields(writer, fields)
  }
}

//
// ConsoleWriter
//

// Keep the console writer type stable so the fmt layer builder can be shared across stdout and
// stderr. This lets the output destination change during reload without duplicating the rest of
// the formatter configuration.
#[derive(Clone, Copy, Debug)]
enum ConsoleWriter {
  Stdout,
  Stderr,
}

enum ConsoleWriterGuard {
  Stdout(io::Stdout),
  Stderr(io::Stderr),
}

impl io::Write for ConsoleWriterGuard {
  fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
    match self {
      Self::Stdout(writer) => writer.write(buf),
      Self::Stderr(writer) => writer.write(buf),
    }
  }

  fn flush(&mut self) -> io::Result<()> {
    match self {
      Self::Stdout(writer) => writer.flush(),
      Self::Stderr(writer) => writer.flush(),
    }
  }
}

impl<'writer> tracing_subscriber::fmt::writer::MakeWriter<'writer> for ConsoleWriter {
  type Writer = ConsoleWriterGuard;

  fn make_writer(&'writer self) -> Self::Writer {
    match self {
      Self::Stdout => ConsoleWriterGuard::Stdout(io::stdout()),
      Self::Stderr => ConsoleWriterGuard::Stderr(io::stderr()),
    }
  }
}

fn console_writer(output: LogOutput) -> ConsoleWriter {
  match output {
    LogOutput::Stdout => ConsoleWriter::Stdout,
    LogOutput::Stderr => ConsoleWriter::Stderr,
  }
}

//
// TargetedLayer
//

// `tracing-subscriber` cannot safely reload a freshly-constructed `Filtered` layer because the
// replacement never gets a new `FilterId`. See tokio-rs/tracing#1629 for the concrete panic and
// tokio-rs/tracing#2101 for the upstream API limitation that makes this hard to fix before a
// breaking release. We still want per-layer routing, so keep the routing predicate inside an
// ordinary layer instead of relying on `.with_filter(...)`.
//
// This is intentionally small and mechanical: it delegates the lifecycle methods only for spans
// and events whose metadata matched the predicate at creation time. The marker stored in span
// extensions makes later callbacks cheap and avoids re-checking the span target string on every
// enter/exit/record/close path.
struct TargetedLayer<L, Marker> {
  inner: L,
  predicate: MetadataPredicate,
  marker: PhantomData<fn() -> Marker>,
  exporters: Option<Arc<Exporters>>,
  console_policy: Option<Arc<dyn Policy>>,
}

struct SpanRouteMarker<Marker>(PhantomData<fn() -> Marker>);

struct DirectOtelRoute;
struct NonDirectOtelRoute;
struct MirroredConsoleRoute;
struct DebugConsoleRoute;

impl<L, Marker> TargetedLayer<L, Marker> {
  fn new(inner: L, predicate: MetadataPredicate) -> Self {
    Self {
      inner,
      predicate,
      marker: PhantomData,
      exporters: None,
      console_policy: None,
    }
  }

  fn event_output(&self, event: &Event<'_>, ctx: &Context<'_, Registry>) -> EventOutput {
    let generation = self
      .exporters
      .as_ref()
      .and_then(|exporters| exporters.current());
    let export_policy = generation
      .as_ref()
      .and_then(|generation| generation.control().server_policy());
    let Some(policy) = export_policy.or_else(|| {
      self
        .console_policy
        .as_deref()
        .filter(|_| otel::is_direct_otel_target(event.metadata()))
    }) else {
      return EventOutput::Forward;
    };
    // Only the exporter layer evaluates workflows and releases captures. Mirrored console
    // output consults the same routing policy without running actions a second time.
    let mut scope = || {
      ctx.event_span(event).and_then(|span| {
        span
          .scope()
          .find_map(|ancestor| {
            let extensions = ancestor.extensions();
            let state = extensions.get::<OtelSpanState>()?;
            Some(
              state
                .managed
                .as_ref()
                .and_then(|managed| managed.scope.clone()),
            )
          })
          .flatten()
      })
    };
    let mut fields = || {
      let mut fields = Fields::new();
      event.record(&mut FieldVisitor::new(
        &mut fields,
        policy.field_limits().max_string_bytes,
      ));
      fields
    };
    with_event_name(event, |name| {
      if export_policy.is_some() {
        policy.event(name, &mut fields, &mut scope)
      } else {
        policy.event_output(name)
      }
    })
  }
}

struct OtelParent {
  generation: Arc<Generation>,
  kind: SpanParent,
  managed: Option<ManagedSpan>,
}

impl OtelParent {
  fn resolve(parent: &SpanRef<'_, Registry>) -> Option<Self> {
    parent.scope().find_map(|ancestor| {
      let extensions = ancestor.extensions();
      let state = extensions.get::<OtelSpanState>()?;
      Some(Self {
        generation: state.generation.clone(),
        kind: if state
          .managed
          .as_ref()
          .is_none_or(|managed| managed.recording)
        {
          SpanParent::Recording
        } else {
          SpanParent::Suppressed
        },
        managed: state.managed.as_ref().map(|managed| ManagedSpan {
          recording: managed.allows_child(),
          scope: managed.scope.clone(),
          root: false,
        }),
      })
    })
  }
}

#[derive(Default)]
struct SpanDecision {
  managed: Option<ManagedSpan>,
  observation: Option<SpanObservation>,
  scope: Option<Arc<ObservationScope>>,
  filter: Option<Arc<dyn CloseFilter>>,
}

/// Managed ancestry wins over root defaults. A close filter selects only its own span.
fn plan_span(
  policy: Option<&dyn Policy>,
  attrs: &Attributes<'_>,
  parent: Option<OtelParent>,
  observation_parent: Option<&SpanRef<'_, Registry>>,
) -> SpanDecision {
  let metadata = attrs.metadata();
  let parent_kind = parent
    .as_ref()
    .map_or(SpanParent::Absent, |parent| parent.kind);
  let has_otel_parent = parent_kind != SpanParent::Absent;
  let managed = parent.and_then(|parent| parent.managed);

  // Empty, static call-site markers carry a default without exporting an OTel attribute.
  let if_parent = metadata.fields().field("bd_log.if_parent").is_some();
  let local_default = if if_parent || metadata.fields().field("bd_log.default_off").is_some() {
    Some(false)
  } else {
    metadata.fields().field("bd_log.default_on").map(|_| true)
  };
  // An inherited span gets one capture owner, even when a second workflow targets its
  // call site. Observation is still planned independently.
  // TODO(server-workflows): Support nested retention/release separately from OTel parentage.
  // Define how an early subtree release avoids duplicate export and handles a buffered parent
  // that may never export before allowing a child policy to acquire its own buffer.
  let inherit_parent = if_parent && (managed.is_some() || has_otel_parent);
  let inherits = managed.is_some() || inherit_parent;
  let Some(policy) = policy else {
    let managed = managed.or_else(|| {
      (!inherits && local_default == Some(false)).then_some(ManagedSpan {
        recording: false,
        scope: None,
        root: true,
      })
    });
    return SpanDecision {
      managed,
      ..SpanDecision::default()
    };
  };
  let limits = OnceCell::new();
  let limits = || *limits.get_or_init(|| policy.field_limits());
  let root_scope = OnceCell::new();
  let root_scope_ref = || root_scope.get_or_init(|| make_observation_scope(attrs, None, limits()));
  let plan = policy.span_plan(
    metadata.name(),
    Some(RootContext {
      module: metadata.module_path(),
      local_default,
      parent: parent_kind,
      inherits,
      if_parent,
      fields: &|| root_scope_ref().fields.clone(),
    }),
  );
  let retain_context = policy.retains_root_context()
    && !metadata.fields().is_empty()
    && !inherit_parent
    && (local_default.is_some() || (!has_otel_parent && managed.is_none()));
  let (managed, filter) = match plan.route {
    SpanRoute::Filter(filter) => (managed, Some(filter)),
    _ if inherits => (managed, None),
    SpanRoute::Export => (None, None),
    SpanRoute::Disable => (
      Some(ManagedSpan {
        recording: false,
        scope: None,
        root: true,
      }),
      None,
    ),
    SpanRoute::Capture(scope) => (
      Some(ManagedSpan {
        recording: true,
        scope: Some(scope),
        root: true,
      }),
      None,
    ),
  };
  let observation = plan
    .observations
    .as_deref()
    .and_then(|rules| start_span_observation(rules, attrs, observation_parent, limits()));
  // Retain root context for policies deployed while the connection is already open.
  // Managed captures share this field view rather than recording the root twice.
  let capture_root = managed
    .as_ref()
    .is_some_and(|managed| managed.root && managed.scope.is_some());
  let scope = if retain_context || (capture_root && root_scope.get().is_some()) {
    Some(root_scope_ref().clone())
  } else {
    plan
      .scope_fields
      .map(|keys| make_observation_scope(attrs, Some(keys), limits()))
  };
  SpanDecision {
    managed,
    observation,
    scope,
    filter,
  }
}

fn make_observation_scope(
  attrs: &Attributes<'_>,
  keys: Option<Arc<HashSet<String>>>,
  limits: FieldLimits,
) -> Arc<ObservationScope> {
  let scope = Arc::new(ObservationScope::new(keys));
  attrs.record(&mut FieldVisitor::selected(
    Arc::make_mut(&mut scope.fields.lock()),
    scope.keys.as_deref(),
    limits.max_string_bytes,
    if scope.keys.is_some() {
      limits.max_scope_fields
    } else {
      limits.max_root_fields
    },
  ));
  scope
}

fn start_span_observation(
  rules: &[Arc<ObservationRule>],
  attrs: &Attributes<'_>,
  parent: Option<&SpanRef<'_, Registry>>,
  limits: FieldLimits,
) -> Option<SpanObservation> {
  let mut name = RoutingName("otel.name", None);
  attrs.record(&mut name);
  let name = name.1.unwrap_or_else(|| attrs.metadata().name().to_owned());
  let rule = rules
    .iter()
    .find(|rule| rule.span_name.as_deref() == Some(name.as_str()))
    .or_else(|| rules.iter().find(|rule| rule.span_name.is_none()))?;
  let scope = rule.scope_name.as_ref().and_then(|scope_name| {
    let span = parent?
      .scope()
      .find(|span| span.metadata().name() == scope_name)?;
    span.extensions().get::<OtelSpanState>()?.scope.clone()
  });
  let mut fields = Fields::new();
  attrs.record(&mut FieldVisitor::selected(
    &mut fields,
    Some(&rule.span_fields),
    limits.max_string_bytes,
    limits.max_observation_fields,
  ));
  Some(SpanObservation::new(name, rule.clone(), scope, fields))
}

// One registry entry per direct OTel span. This also marks an unmanaged span as a
// boundary so routing can stop at it rather than walking the rest of the trace.
struct OtelSpanState {
  generation: Arc<Generation>,
  managed: Option<ManagedSpan>,
  observation: Option<SpanObservation>,
  scope: Option<Arc<ObservationScope>>,
  filter: Option<Arc<dyn CloseFilter>>,
}

impl<L, Marker> Layer<Registry> for TargetedLayer<L, Marker>
where
  L: Layer<Registry>,
  Marker: 'static,
{
  fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, Registry>) {
    if !(self.predicate)(attrs.metadata()) {
      return;
    }

    let parent = self.exporters.as_ref().and_then(|_| {
      if attrs.is_contextual() {
        ctx.lookup_current()
      } else {
        attrs.parent().and_then(|id| ctx.span(id))
      }
    });
    let otel_parent = parent.as_ref().and_then(OtelParent::resolve);
    // Keep a trace's callbacks and buffered children on the provider that started it.
    // Only a new trace chooses the current exporter generation.
    let generation = self.exporters.as_ref().and_then(|exporters| {
      otel_parent.as_ref().map_or_else(
        || exporters.current(),
        |parent| Some(parent.generation.clone()),
      )
    });
    if self.exporters.is_some() && generation.is_none() {
      return;
    }
    if let Some(span) = ctx.span(id) {
      let policy = generation
        .as_ref()
        .and_then(|generation| generation.control().server_policy());
      let SpanDecision {
        managed,
        observation,
        scope,
        filter,
      } = if generation.is_some() {
        // The macro opens a separate OTel trace when the entered parent is pending.
        // Observation still needs that logical ancestor's fields.
        let logical_parent = (attrs.is_root()
          && attrs.fields().field("bd_log.if_parent").is_some())
        .then(|| ctx.lookup_current())
        .flatten();
        plan_span(
          policy,
          attrs,
          otel_parent,
          parent.as_ref().or(logical_parent.as_ref()),
        )
      } else {
        SpanDecision::default()
      };

      let mut extensions = span.extensions_mut();
      if let Some(generation) = &generation {
        let recording = managed.as_ref().is_none_or(|managed| managed.recording);
        extensions.insert(OtelSpanState {
          generation: generation.clone(),
          managed,
          observation,
          scope,
          filter,
        });
        if !recording {
          return;
        }
      }
      extensions.insert(SpanRouteMarker::<Marker>(PhantomData));
    }

    drop(parent);
    if let Some(generation) = generation {
      generation.building(|| self.inner.on_new_span(attrs, id, ctx));
    } else {
      self.inner.on_new_span(attrs, id, ctx);
    }
  }

  fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, Registry>) {
    let Some(span) = ctx.span(id) else { return };
    let (routed, scope, has_observation, managed, generation) = {
      let extensions = span.extensions();
      let routed = extensions.get::<SpanRouteMarker<Marker>>().is_some();
      let state = self
        .exporters
        .as_ref()
        .and_then(|_| extensions.get::<OtelSpanState>());
      state.map_or((routed, None, false, None, None), |state| {
        let managed = state
          .managed
          .as_ref()
          .filter(|managed| routed && managed.root)
          .and_then(|managed| managed.scope.clone());
        (
          routed,
          state.scope.clone(),
          state.observation.is_some(),
          managed,
          Some(state.generation.clone()),
        )
      })
    };
    if (scope.is_some() || has_observation || managed.is_some())
      && let Some(policy) = generation
        .as_ref()
        .and_then(|generation| generation.control().server_policy())
    {
      let limits = policy.field_limits();
      if let Some(scope) = scope {
        values.record(&mut FieldVisitor::selected(
          Arc::make_mut(&mut scope.fields.lock()),
          scope.keys.as_deref(),
          limits.max_string_bytes,
          if scope.keys.is_some() {
            limits.max_scope_fields
          } else {
            limits.max_root_fields
          },
        ));
      }
      if has_observation
        && let Some(observation) = span
          .extensions_mut()
          .get_mut::<OtelSpanState>()
          .and_then(|state| state.observation.as_mut())
      {
        values.record(&mut FieldVisitor::selected(
          &mut observation.fields,
          Some(&observation.rule.span_fields),
          limits.max_string_bytes,
          limits.max_observation_fields,
        ));
      }
      if let Some(scope) = managed {
        scope.root_updated();
      }
    }
    drop(span);
    if routed {
      self.inner.on_record(id, values, ctx);
    }
  }

  fn on_follows_from(&self, id: &Id, follows: &Id, ctx: Context<'_, Registry>) {
    if span_matches_route::<Marker>(&ctx, id) {
      self.inner.on_follows_from(id, follows, ctx);
    }
  }

  fn on_event(&self, event: &Event<'_>, ctx: Context<'_, Registry>) {
    if (self.predicate)(event.metadata()) && self.event_output(event, &ctx) == EventOutput::Forward
    {
      self.inner.on_event(event, ctx);
    }
  }

  fn on_enter(&self, id: &Id, ctx: Context<'_, Registry>) {
    if span_matches_route::<Marker>(&ctx, id) {
      self.inner.on_enter(id, ctx);
    }
  }

  fn on_exit(&self, id: &Id, ctx: Context<'_, Registry>) {
    if span_matches_route::<Marker>(&ctx, id) {
      self.inner.on_exit(id, ctx);
    }
  }

  fn on_close(&self, id: Id, ctx: Context<'_, Registry>) {
    let Some(span) = ctx.span(&id) else { return };
    let (routed, generation, observed, action) = {
      let extensions = span.extensions();
      let routed = extensions.get::<SpanRouteMarker<Marker>>().is_some();
      let state = self
        .exporters
        .as_ref()
        .and_then(|_| extensions.get::<OtelSpanState>());
      let generation = state.map(|state| state.generation.clone());
      let observed = state.is_some_and(|state| state.observation.is_some());
      let action = state.filter(|_| routed).and_then(|state| {
        if let Some(filter) = &state.filter {
          return Some(CloseAction::Filter {
            filter: filter.clone(),
            scope: state
              .managed
              .as_ref()
              .and_then(|managed| managed.scope.clone()),
          });
        }
        let managed = state.managed.as_ref()?;
        Some(CloseAction::Buffer {
          scope: managed.scope.clone()?,
          root: managed.root,
        })
      });
      (routed, generation, observed, action)
    };
    let control = generation.as_ref().map(|generation| generation.control());
    let policy = control.and_then(ExportControl::server_policy);
    let mut observed = if observed {
      let observation = span
        .extensions_mut()
        .get_mut::<OtelSpanState>()
        .and_then(|state| state.observation.take());
      observation
        .zip(policy)
        .map(|(mut observation, policy)| observation.close(policy.field_limits().max_scope_fields))
    } else {
      None
    };
    drop(span);
    if routed {
      let closing = control
        .zip(action)
        .map(|(control, action)| ClosingGuard::enter(control, action, &mut observed));
      self.inner.on_close(id, ctx);
      observed = observed.or_else(|| closing.and_then(ClosingGuard::finish));
    }
    if let Some((observed, policy)) = observed.zip(policy) {
      policy.span_closed(&observed.0, &observed.1);
    }
  }

  unsafe fn downcast_raw(&self, id: TypeId) -> Option<*const ()> {
    if id == TypeId::of::<Self>() {
      Some(std::ptr::from_ref(self).cast())
    } else if id == TypeId::of::<Exporters>() && self.exporters.is_some() {
      self
        .exporters
        .as_deref()
        .map(|exporters| std::ptr::from_ref(exporters).cast())
    } else {
      unsafe { self.inner.downcast_raw(id) }
    }
  }
}

fn span_matches_route<Marker: 'static>(ctx: &Context<'_, Registry>, id: &Id) -> bool {
  ctx
    .span(id)
    .is_some_and(|span| span.extensions().get::<SpanRouteMarker<Marker>>().is_some())
}

pub(crate) fn box_direct_otel_layer<L>(inner: L) -> RegistryLayer
where
  L: Layer<Registry> + Send + Sync + 'static,
{
  TargetedLayer::<L, DirectOtelRoute>::new(inner, otel::is_direct_otel_target).boxed()
}

pub(crate) fn box_capturing_otel_layer<L>(inner: L, exporters: Arc<Exporters>) -> RegistryLayer
where
  L: Layer<Registry> + Send + Sync + 'static,
{
  let mut layer = TargetedLayer::<L, DirectOtelRoute>::new(inner, otel::is_direct_otel_target);
  layer.exporters = Some(exporters);
  layer.boxed()
}

fn box_non_direct_otel_layer<L>(inner: L) -> RegistryLayer
where
  L: Layer<Registry> + Send + Sync + 'static,
{
  TargetedLayer::<L, NonDirectOtelRoute>::new(inner, otel::is_not_direct_otel_target).boxed()
}

//
// ReloadableLayerStack
//

// Only console layers are swapped. The installed OTel layer supplies downcast references for
// the entire lifetime of the subscriber; exporter generations switch behind that stable bridge.
#[derive(Clone)]
struct ReloadableLayerStackHandle {
  layers: Arc<parking_lot::RwLock<Vec<RegistryLayer>>>,
}

struct ReloadableLayerStack {
  otel: RegistryLayer,
  layers: Arc<parking_lot::RwLock<Vec<RegistryLayer>>>,
}

impl ReloadableLayerStack {
  fn new(
    layers: Vec<RegistryLayer>,
    exporters: Arc<Exporters>,
  ) -> (Self, ReloadableLayerStackHandle) {
    let layers = Arc::new(parking_lot::RwLock::new(layers));

    (
      Self {
        otel: otel::build_direct_otel_layer(exporters),
        layers: layers.clone(),
      },
      ReloadableLayerStackHandle { layers },
    )
  }
}

impl ReloadableLayerStackHandle {
  fn reload(&self, layers: Vec<RegistryLayer>) {
    *self.layers.write() = layers;
  }
}

impl Layer<Registry> for ReloadableLayerStack {
  fn on_layer(&mut self, subscriber: &mut Registry) {
    for layer in self.layers.write().iter_mut() {
      layer.on_layer(subscriber);
    }
  }

  fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
    let mut interest = self.otel.register_callsite(metadata);

    for next in self
      .layers
      .read()
      .iter()
      .map(|layer| layer.register_callsite(metadata))
    {
      if next.is_always() {
        interest = Interest::always();
      } else if next.is_sometimes() && interest.is_never() {
        interest = Interest::sometimes();
      }
    }

    interest
  }

  fn enabled(&self, metadata: &Metadata<'_>, ctx: Context<'_, Registry>) -> bool {
    self
      .layers
      .read()
      .iter()
      .all(|layer| layer.enabled(metadata, ctx.clone()))
  }

  fn event_enabled(&self, event: &Event<'_>, ctx: Context<'_, Registry>) -> bool {
    self
      .layers
      .read()
      .iter()
      .all(|layer| layer.event_enabled(event, ctx.clone()))
  }

  fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, Registry>) {
    for layer in self.layers.read().iter() {
      layer.on_new_span(attrs, id, ctx.clone());
    }
    self.otel.on_new_span(attrs, id, ctx);
  }

  fn on_record(&self, id: &Id, values: &Record<'_>, ctx: Context<'_, Registry>) {
    for layer in self.layers.read().iter() {
      layer.on_record(id, values, ctx.clone());
    }
    self.otel.on_record(id, values, ctx);
  }

  fn on_follows_from(&self, id: &Id, follows: &Id, ctx: Context<'_, Registry>) {
    for layer in self.layers.read().iter() {
      layer.on_follows_from(id, follows, ctx.clone());
    }
    self.otel.on_follows_from(id, follows, ctx);
  }

  fn on_event(&self, event: &Event<'_>, ctx: Context<'_, Registry>) {
    for layer in self.layers.read().iter() {
      layer.on_event(event, ctx.clone());
    }
    self.otel.on_event(event, ctx);
  }

  fn on_enter(&self, id: &Id, ctx: Context<'_, Registry>) {
    for layer in self.layers.read().iter() {
      layer.on_enter(id, ctx.clone());
    }
    self.otel.on_enter(id, ctx);
  }

  fn on_exit(&self, id: &Id, ctx: Context<'_, Registry>) {
    for layer in self.layers.read().iter() {
      layer.on_exit(id, ctx.clone());
    }
    self.otel.on_exit(id, ctx);
  }

  fn on_close(&self, id: Id, ctx: Context<'_, Registry>) {
    for layer in self.layers.read().iter() {
      layer.on_close(id.clone(), ctx.clone());
    }
    self.otel.on_close(id, ctx);
  }

  unsafe fn downcast_raw(&self, id: TypeId) -> Option<*const ()> {
    if id == TypeId::of::<Self>() {
      Some(std::ptr::from_ref(self).cast())
    } else {
      unsafe { self.otel.downcast_raw(id) }
    }
  }
}

//
// LoggerState
//

#[derive(Default)]
struct LoggerState {
  reload_filter: Option<ReloadFilterFn>,
  reload_layers: Option<ReloadLayersFn>,
  exporters: Option<Arc<Exporters>>,
  server_policy: Option<Arc<dyn Policy>>,
  direct_otel_enabled: bool,
}

//
// SwapLogger
//

// An implementation of log:Log which allows for atomically swapping the underlying implementation.
#[derive(Default)]
pub struct SwapLogger {
  state: Mutex<LoggerState>,
}

impl SwapLogger {
  const fn new() -> Self {
    Self {
      state: Mutex::new(LoggerState {
        reload_filter: None,
        reload_layers: None,
        exporters: None,
        server_policy: None,
        direct_otel_enabled: false,
      }),
    }
  }

  // Get the static instance of the logger.
  fn get() -> &'static Self {
    static LOGGER: SwapLogger = SwapLogger::new();

    &LOGGER
  }

  // Initialize the logger to the default. This can only be called once and should be called as
  // early as possible in the program.
  pub fn initialize() {
    let config = LogConfig::default();
    Self::initialize_with_config(&config).unwrap();
  }

  // Initialize the logger with explicit output and OTEL configuration. If the logger has already
  // been installed, this reloads the active configuration in place so callers can initialize
  // stderr logging early and attach OTEL later once config has loaded.
  pub fn initialize_with_config(config: &LogConfig) -> anyhow::Result<()> {
    Self::configure(config)
  }

  // Install the logger once, or reload the active configuration if it is already installed.
  pub fn configure(config: &LogConfig) -> anyhow::Result<()> {
    if Self::get().state.lock().unwrap().reload_filter.is_some() {
      Self::reload_config(config)
    } else {
      Self::install(config)
    }
  }

  fn install(config: &LogConfig) -> anyhow::Result<()> {
    let direct_otel_enabled = direct_otel_output_enabled(config);
    let (filter, reload_handle) = tracing_subscriber::reload::Layer::new(EnvFilter::new(
      otel::global_filter_rules(&config.log_filter, direct_otel_enabled),
    ));
    let exporters = Arc::new(Exporters::default());
    exporters.replace(build_exporter(config)?);
    let (layers, layers_handle) =
      ReloadableLayerStack::new(build_console_layers(config), exporters.clone());

    Registry::default().with(layers).with(filter).try_init()?;

    {
      let mut state = Self::get().state.lock().unwrap();
      state.reload_filter = Some(Box::new(move |filter| {
        reload_handle.reload(filter)?;
        Ok(())
      }));
      state.reload_layers = Some(Box::new(move |layers| {
        layers_handle.reload(layers);
        Ok(())
      }));
      state.exporters = Some(exporters);
      state.server_policy.clone_from(&config.server_policy);
      state.direct_otel_enabled = direct_otel_enabled;
    }

    Self::update_log_max_level(&config.log_filter);

    Ok(())
  }

  fn reload_config(config: &LogConfig) -> anyhow::Result<()> {
    let direct_otel_enabled = direct_otel_output_enabled(config);
    let layers = build_console_layers(config);
    let next_exporter = build_exporter(config)?;
    let filter = EnvFilter::new(otel::global_filter_rules(
      &config.log_filter,
      direct_otel_enabled,
    ));

    let old_policy = {
      let mut state = Self::get().state.lock().unwrap();
      state
        .reload_layers
        .as_mut()
        .ok_or_else(|| anyhow!("logger has not been initialized"))?(layers)?;
      state
        .reload_filter
        .as_mut()
        .ok_or_else(|| anyhow!("logger has not been initialized"))?(filter)?;

      state.direct_otel_enabled = direct_otel_enabled;
      if let Some(exporters) = &state.exporters {
        exporters.replace(next_exporter);
      }
      std::mem::replace(&mut state.server_policy, config.server_policy.clone())
    };

    Self::update_log_max_level(&config.log_filter);

    if let Some(old_policy) = old_policy
      && !config.server_policy.as_ref().is_some_and(|new| {
        Arc::ptr_eq(&old_policy, new)
          || old_policy
            .lifecycle_id()
            .is_some_and(|id| new.lifecycle_id() == Some(id))
      })
    {
      old_policy.shutdown();
    }

    Ok(())
  }

  // Swap in a new logger with the provided RUST_LOG string.
  pub fn swap(new_rust_log: &str) -> anyhow::Result<()> {
    let mut state = Self::get().state.lock().unwrap();
    let filter = EnvFilter::new(otel::global_filter_rules(
      new_rust_log,
      state.direct_otel_enabled,
    ));
    state
      .reload_filter
      .as_mut()
      .ok_or_else(|| anyhow!("logger has not been initialized"))?(filter)?;

    Self::update_log_max_level(new_rust_log);

    Ok(())
  }

  // Flush and stop the OTEL exporter if one was installed.
  pub fn shutdown() -> anyhow::Result<()> {
    let (generations, policy) = {
      let mut state = Self::get().state.lock().unwrap();
      let generations = state
        .exporters
        .as_ref()
        .map_or_else(Vec::new, |exporters| exporters.detach_live());
      (generations, state.server_policy.take())
    };
    if let Some(policy) = policy {
      policy.shutdown();
    }

    // Shutdown can block while the processors drain. Try every provider even if one fails.
    let mut first_error = None;
    for generation in generations {
      if let Err(error) = generation.shutdown() {
        first_error.get_or_insert(error);
      }
    }
    first_error.map_or(Ok(()), Err)
  }

  fn update_log_max_level(filter_rules: &str) {
    let filter = EnvFilter::new(filter_rules);
    let max_level = filter.max_level_hint().unwrap_or(LevelFilter::TRACE);
    log::set_max_level(tracing_log::AsLog::as_log(&max_level));
  }
}

#[must_use]
pub fn direct_otel_span_debug_enabled() -> bool {
  std::env::var_os(DEBUG_DIRECT_OTEL_SPANS_ENV).is_some()
}

fn direct_otel_output_enabled(config: &LogConfig) -> bool {
  config.otel.is_some() || direct_otel_span_debug_enabled()
}

fn build_console_layers(config: &LogConfig) -> Vec<RegistryLayer> {
  let mut layers = vec![build_output_layer(config)];
  if direct_otel_span_debug_enabled() {
    layers.push(build_direct_otel_debug_layer(config));
  }
  layers
}

fn build_exporter(config: &LogConfig) -> anyhow::Result<Option<OtelLayer>> {
  config
    .otel
    .as_ref()
    .map(|sink| {
      let exporter = sink.build_layer()?;
      if let Some(policy) = &config.server_policy {
        exporter.control.set_server_policy(policy.clone());
      }
      Ok(exporter)
    })
    .transpose()
}

fn build_console_fmt_layer(config: &LogConfig) -> ConsoleFmtLayer {
  tracing_subscriber::fmt::layer()
    .with_writer(console_writer(config.output))
    .with_ansi(config.ansi)
    .with_line_number(true)
    .with_thread_ids(true)
    .compact()
}

fn build_direct_otel_debug_layer(config: &LogConfig) -> RegistryLayer {
  // Keep the debug-only span view isolated from the ordinary output layer: separate cached field
  // storage avoids duplicated attributes in the synthesized `new`/`close` events.
  let mut layer = TargetedLayer::<_, DebugConsoleRoute>::new(
    build_console_fmt_layer(config)
      .fmt_fields(DirectOtelDebugFields::default())
      .with_span_events(FmtSpan::NEW | FmtSpan::CLOSE),
    otel::is_direct_otel_target,
  );
  layer.console_policy.clone_from(&config.server_policy);
  layer.boxed()
}

fn build_output_layer(config: &LogConfig) -> RegistryLayer {
  let exclude_direct_otel = config
    .otel
    .as_ref()
    .is_some_and(|otel| !otel.mirror_to_output());
  let layer = build_console_fmt_layer(config);

  if exclude_direct_otel {
    box_non_direct_otel_layer(layer)
  } else if let Some(policy) = &config.server_policy {
    let mut layer = TargetedLayer::<_, MirroredConsoleRoute>::new(layer, |_| true);
    layer.console_policy = Some(policy.clone());
    layer.boxed()
  } else {
    layer.boxed()
  }
}
