// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

use crate::server_capture::{
  CloseFilter,
  EventOutput,
  FieldValue,
  Fields,
  ObservationFields,
  ObservationRule,
  Policy,
  RootContext,
  Scope,
  SpanParent,
  SpanPlan,
  SpanRoute,
  UnparentedSpan,
};
use crate::span_export::ExportControl;
use crate::test::TestExporter;
use crate::{Exporters, LogConfig, OtelLayer, OtelSink, ReloadableLayerStack, otel};
use opentelemetry::Context as OtelContext;
use opentelemetry::trace::{Span as _, Tracer as _, TracerProvider as _};
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{
  BatchConfigBuilder,
  BatchSpanProcessor,
  Sampler,
  SdkTracerProvider,
  SimpleSpanProcessor,
  Span as SdkSpan,
  SpanData,
  SpanProcessor,
};
use parking_lot::Mutex;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::{EnvFilter, Registry};

fn sink(processor: impl SpanProcessor + 'static) -> OtelLayer {
  let control = ExportControl::default();
  let provider = SdkTracerProvider::builder()
    .with_span_processor(control.processor(processor))
    .build();
  OtelLayer {
    tracer: provider.tracer("pipeline-test"),
    provider,
    control,
    runtime: None,
  }
}

#[derive(Debug)]
struct DummyOtelSink;

impl OtelSink for DummyOtelSink {
  fn build_layer(&self) -> anyhow::Result<OtelLayer> {
    unreachable!("pipeline test builds its own in-memory OTEL layer")
  }
}

pub fn two_stage_otel(future: impl Future<Output = ()>) -> Vec<SpanData> {
  let initial = LogConfig::default();
  let configured = LogConfig::default().with_otel(DummyOtelSink);
  let exporters = std::sync::Arc::new(Exporters::default());
  let (layer_stack, layers_handle) =
    ReloadableLayerStack::new(crate::build_console_layers(&initial), exporters.clone());
  let (filter, filter_handle) =
    tracing_subscriber::reload::Layer::new(EnvFilter::new(otel::global_filter_rules(
      &initial.log_filter,
      crate::direct_otel_output_enabled(&initial),
    )));
  let subscriber = Registry::default().with(layer_stack).with(filter);
  let exporter = TestExporter::default();
  let control = ExportControl::default();
  let provider = SdkTracerProvider::builder()
    .with_sampler(Sampler::AlwaysOn)
    .with_max_attributes_per_span(16)
    .with_span_processor(control.processor(SimpleSpanProcessor::new(exporter.clone())))
    .build();
  let otel_layer = OtelLayer {
    tracer: provider.tracer("bd-log-pipeline-test"),
    provider: provider.clone(),
    control,
    runtime: None,
  };

  // Keep the entire runtime and all its spans inside this registry's synchronous scope.
  // No global logger, provider, or propagator is installed or reconfigured by this fixture.
  tracing::subscriber::with_default(subscriber, || {
    let runtime = tokio::runtime::Builder::new_current_thread()
      .enable_all()
      .build()
      .unwrap();
    exporters.replace(Some(otel_layer));
    layers_handle.reload(crate::build_console_layers(&configured));
    filter_handle
      .reload(EnvFilter::new(otel::global_filter_rules(
        &configured.log_filter,
        crate::direct_otel_output_enabled(&configured),
      )))
      .unwrap();
    runtime.block_on(future);
    drop(runtime);
    provider.force_flush().unwrap();
    provider.shutdown().unwrap();
  });

  exporter.exported_spans()
}

#[test]
fn exporter_replacement_keeps_live_and_lazy_span_ownership() {
  use opentelemetry::trace::TraceContextExt as _;
  use tracing_opentelemetry::OpenTelemetrySpanExt as _;

  let old = TestExporter::default();
  let new = TestExporter::default();
  let exporters = std::sync::Arc::new(Exporters::default());
  let (layers, _) = ReloadableLayerStack::new(Vec::new(), exporters.clone());
  tracing::subscriber::with_default(Registry::default().with(layers), || {
    exporters.replace(Some(sink(SimpleSpanProcessor::new(old.clone()))));
    let live = crate::otel_info_span!("live");
    assert!(!live.is_disabled());
    let trace_id = live.context().span().span_context().trace_id();
    let lazy = crate::otel_info_span!("lazy");
    exporters.replace(Some(sink(SimpleSpanProcessor::new(new.clone()))));
    assert!(lazy.context().span().span_context().is_valid());
    live.in_scope(|| drop(crate::otel_info_span_if_parent!("late-child")));
    drop(lazy);
    drop(live);
    drop(crate::otel_info_span!("new"));

    assert_eq!(new.exported_spans().len(), 1);
    assert_eq!(new.exported_spans()[0].name, "new");
    let old_spans = old.exported_spans();
    assert_eq!(old_spans.len(), 3);
    let live = old_spans.iter().find(|span| span.name == "live").unwrap();
    assert_eq!(trace_id, live.span_context.trace_id());
    let child = old_spans
      .iter()
      .find(|span| span.name == "late-child")
      .unwrap();
    assert_eq!(child.parent_span_id, live.span_context.span_id());
    assert_eq!(child.span_context.trace_id(), trace_id);
    assert!(
      old_spans
        .iter()
        .flat_map(|span| &span.attributes)
        .all(|attribute| attribute.key.as_str() != "bd_log.provider_generation")
    );
  });
}

#[test]
fn pre_install_parent_does_not_bypass_child_preflight() {
  let exporter = TestExporter::default();
  let sink = sink(SimpleSpanProcessor::new(exporter.clone()));
  sink
    .control
    .set_server_policy(Arc::new(ProbePolicy::default()));
  let exporters = Arc::new(Exporters::default());
  let (layers, _) = ReloadableLayerStack::new(Vec::new(), exporters.clone());
  tracing::subscriber::with_default(Registry::default().with(layers), || {
    let parent = crate::otel_info_span!("pre-install");
    assert!(!parent.is_disabled());
    assert!(!otel::span_is_recorded(&parent));
    assert!(!otel::span_is_traced(&parent));
    parent.in_scope(|| {
      assert!(!crate::otel_info_span_if_parent!("local-child").is_disabled());
      exporters.replace(Some(sink));
      assert!(!otel::span_is_recorded(&parent));
      assert!(!otel::span_is_traced(&parent));
      let ordinary = tracing::info_span!("ordinary");
      assert!(!ordinary.is_disabled());
      assert!(!otel::span_is_recorded(&ordinary));
      assert!(!otel::span_is_traced(&ordinary));

      let evaluated = std::cell::Cell::new(false);
      let child = crate::otel_info_span_if_parent!(
        "skipped-child",
        value = {
          evaluated.set(true);
          42
        }
      );
      assert!(child.is_disabled());
      assert!(!evaluated.get());
    });
  });
  assert_eq!(exporter.exported_spans(), []);
}

#[test]
fn shutdown_drains_current_and_retired_generations() {
  fn batch(exporter: TestExporter) -> BatchSpanProcessor {
    BatchSpanProcessor::builder(exporter)
      .with_batch_config(
        BatchConfigBuilder::default()
          .with_scheduled_delay(Duration::from_secs(3_600))
          .build(),
      )
      .build()
  }

  let old = TestExporter::default();
  let current = TestExporter::default();
  let exporters = Arc::new(Exporters::default());
  let (layers, _) = ReloadableLayerStack::new(Vec::new(), exporters.clone());
  tracing::subscriber::with_default(Registry::default().with(layers), || {
    exporters.replace(Some(sink(batch(old.clone()))));
    let retired = crate::otel_info_span!("retired-live");
    retired.in_scope(|| drop(crate::otel_info_span!("queued-old")));
    exporters.replace(Some(sink(batch(current.clone()))));
    let live = crate::otel_info_span!("current-live");
    live.in_scope(|| drop(crate::otel_info_span!("queued-current")));

    let generations = exporters.detach_live();
    assert_eq!(generations.len(), 2);
    assert!(exporters.current().is_none());
    for generation in generations {
      generation.shutdown().unwrap();
    }
    drop(retired);
    drop(live);
    assert_eq!(old.exported_spans().len(), 1);
    assert_eq!(old.exported_spans()[0].name, "queued-old");
    assert_eq!(current.exported_spans().len(), 1);
    assert_eq!(current.exported_spans()[0].name, "queued-current");
  });
}

#[derive(Default, Debug)]
struct ProbeScope {
  completed: Mutex<Vec<(String, bool)>>,
  blocks_children: bool,
}

impl Scope for ProbeScope {
  fn root_updated(&self) {}

  fn captures_children(&self) -> bool {
    !self.blocks_children
  }

  fn can_release_on(&self, _: &str) -> bool {
    false
  }

  fn event_scope(&self, _: &str, _: &Fields, _: bool, _: bool) -> Option<Arc<Fields>> {
    None
  }

  fn complete(
    &self,
    span: SpanData,
    root: bool,
    _: Arc<dyn SpanProcessor>,
    _: Option<(Fields, Fields)>,
  ) {
    self.completed.lock().push((span.name.into_owned(), root));
  }
}

struct ProbeFilter(Arc<Mutex<Vec<ObservationFields>>>);

impl CloseFilter for ProbeFilter {
  fn keep(
    &self,
    span: &SpanData,
    observed: Option<ObservationFields>,
    _: Option<&dyn Scope>,
  ) -> bool {
    self.0.lock().push(observed.unwrap());
    span.name == "keep-filtered"
  }
}

#[derive(Default, Debug)]
struct ProbePolicy {
  scope: Arc<ProbeScope>,
  observations: Arc<Mutex<Vec<ObservationFields>>>,
  suppressed_actions: AtomicUsize,
}

impl Policy for ProbePolicy {
  fn span_plan(&self, name: &str, root: Option<RootContext<'_>>) -> SpanPlan {
    let route = match name {
      "managed" => SpanRoute::Capture(self.scope.clone()),
      "disabled" | "disabled-parent" | "preflight-operation" => SpanRoute::Disable,
      "child-of-pending" => {
        assert!(root.unwrap().parent == SpanParent::Recording);
        SpanRoute::Export
      },
      "child-of-disabled" => {
        assert!(root.unwrap().parent == SpanParent::Suppressed);
        SpanRoute::Export
      },
      "keep-filtered" | "drop-filtered" => {
        SpanRoute::Filter(Arc::new(ProbeFilter(self.observations.clone())))
      },
      "admitted-child" => {
        assert!(root.unwrap().inherits);
        SpanRoute::Disable
      },
      _ => SpanRoute::Export,
    };
    SpanPlan {
      route,
      observations: matches!(
        name,
        "disabled" | "keep-filtered" | "drop-filtered" | "preflight-operation"
      )
      .then(|| {
        Arc::from([Arc::new(ObservationRule {
          span_name: (name == "preflight-operation").then(|| "observed-operation".to_owned()),
          span_fields: ["outcome".to_owned()].into(),
          scope_fields: ["tenant".to_owned()].into(),
          scope_name: Some("ancestor".to_owned()),
        })])
      }),
      scope_fields: (name == "ancestor").then(|| Arc::new(["tenant".to_owned()].into())),
    }
  }

  fn unparented_span(
    &self,
    callsite: &str,
    _: &str,
    effective_name: Option<&str>,
  ) -> UnparentedSpan {
    if callsite == "preflight-operation" && effective_name == Some("observed-operation") {
      UnparentedSpan::Observe
    } else {
      UnparentedSpan::Skip
    }
  }

  fn span_closed(&self, fields: &Fields, scope: &Fields) {
    self
      .observations
      .lock()
      .push((fields.clone(), scope.clone()));
  }

  fn event(
    &self,
    name: &str,
    fields: &mut dyn FnMut() -> Fields,
    _: &mut dyn FnMut() -> Option<Arc<dyn Scope>>,
  ) -> EventOutput {
    if name == "hidden" {
      assert_eq!(fields().get("value"), Some(&FieldValue::Unsigned(7)));
      self.suppressed_actions.fetch_add(1, Ordering::Relaxed);
    }
    self.event_output(name)
  }

  fn event_output(&self, name: &str) -> EventOutput {
    if name == "hidden" {
      EventOutput::Suppress
    } else {
      EventOutput::Forward
    }
  }
}

struct ConsoleEvents(Arc<AtomicUsize>);

impl tracing_subscriber::Layer<Registry> for ConsoleEvents {
  fn on_event(&self, _: &tracing::Event<'_>, _: Context<'_, Registry>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

#[test]
fn policy_routes_capture_observation_and_output_independently() {
  let exporter = TestExporter::default();
  let sink = sink(SimpleSpanProcessor::new(exporter.clone()));
  let policy = Arc::new(ProbePolicy::default());
  sink.control.set_server_policy(policy.clone());
  let exporters = Arc::new(Exporters::default());
  exporters.replace(Some(sink));
  let console_events = Arc::new(AtomicUsize::new(0));
  let mut console = crate::TargetedLayer::<_, crate::MirroredConsoleRoute>::new(
    ConsoleEvents(console_events.clone()),
    otel::is_direct_otel_target,
  );
  console.console_policy = Some(policy.clone());
  let (layers, _) = ReloadableLayerStack::new(vec![Box::new(console)], exporters);
  tracing::subscriber::with_default(Registry::default().with(layers), || {
    let ancestor =
      crate::otel_info_span!("ancestor", tenant = tracing::field::Empty, excluded = true);
    ancestor.in_scope(|| {
      let disabled =
        crate::otel_info_span!("disabled", outcome = tracing::field::Empty, excluded = true);
      disabled.record("outcome", "ok");
      assert!(otel::span_is_recorded(&disabled));
      assert!(!otel::span_is_traced(&disabled));
      ancestor.record("tenant", "late");
      drop(disabled);
      drop(crate::otel_info_span_if_parent!("admitted-child"));
      crate::otel_info!(event.name = "hidden", value = 7_u64);
      crate::otel_info!(event.name = "visible");
    });
    drop(ancestor);
    let managed = crate::otel_info_span!("managed");
    managed.in_scope(|| drop(crate::otel_info_span_if_parent!("managed-child")));
    drop(managed);
  });

  let observations = policy.observations.lock();
  let [(fields, scope)] = observations.as_slice() else {
    panic!("expected one disabled span observation, got {observations:?}");
  };
  assert_eq!(
    fields.get("span_name"),
    Some(&FieldValue::String("disabled".to_owned()))
  );
  assert_eq!(
    fields.get("outcome"),
    Some(&FieldValue::String("ok".to_owned()))
  );
  assert!(!fields.contains_key("excluded"));
  assert_eq!(
    scope,
    &Fields::from([("tenant", FieldValue::String("late".to_owned()))])
  );
  assert_eq!(
    *policy.scope.completed.lock(),
    [
      ("managed-child".to_owned(), false),
      ("managed".to_owned(), true)
    ]
  );
  assert_eq!(policy.suppressed_actions.load(Ordering::Relaxed), 1);
  assert_eq!(console_events.load(Ordering::Relaxed), 1);
  let spans = exporter.exported_spans();
  assert_eq!(
    spans
      .iter()
      .map(|span| span.name.as_ref())
      .collect::<Vec<_>>(),
    ["admitted-child", "ancestor"]
  );
  assert_eq!(spans[1].events.len(), 1);
  assert!(spans[1].events[0].attributes.iter().any(|attribute| {
    attribute.key.as_str() == "event.name" && attribute.value.as_str() == "visible"
  }));
}

#[test]
fn pending_parent_records_but_does_not_admit_children() {
  let exporter = TestExporter::default();
  let sink = sink(SimpleSpanProcessor::new(exporter.clone()));
  let policy = Arc::new(ProbePolicy {
    scope: Arc::new(ProbeScope {
      blocks_children: true,
      ..ProbeScope::default()
    }),
    ..ProbePolicy::default()
  });
  sink.control.set_server_policy(policy.clone());
  let exporters = Arc::new(Exporters::default());
  exporters.replace(Some(sink));
  let (layers, _) = ReloadableLayerStack::new(Vec::new(), exporters);
  tracing::subscriber::with_default(Registry::default().with(layers), || {
    let pending = crate::otel_info_span!("managed");
    pending.in_scope(|| {
      assert!(crate::otel_info_span_if_parent!("not-admitted").is_disabled());
      assert!(!otel::span_is_traced(&crate::otel_info_span!(
        "child-of-pending"
      )));
    });
    crate::otel_info_span!("disabled-parent").in_scope(|| {
      assert!(!otel::span_is_traced(&crate::otel_info_span!(
        "child-of-disabled"
      )));
    });
  });
  assert_eq!(
    *policy.scope.completed.lock(),
    [("managed".to_owned(), true)]
  );
  assert_eq!(exporter.exported_spans(), []);
}

#[test]
fn close_filter_routes_children_and_consumes_each_observation_once() {
  let exporter = TestExporter::default();
  let sink = sink(SimpleSpanProcessor::new(exporter.clone()));
  let policy = Arc::new(ProbePolicy::default());
  sink.control.set_server_policy(policy.clone());
  let exporters = Arc::new(Exporters::default());
  exporters.replace(Some(sink));
  let (layers, _) = ReloadableLayerStack::new(Vec::new(), exporters);
  tracing::subscriber::with_default(Registry::default().with(layers), || {
    crate::otel_info_span!("managed").in_scope(|| {
      drop(crate::otel_info_span_if_parent!(
        "keep-filtered",
        outcome = "kept"
      ));
      drop(crate::otel_info_span_if_parent!(
        "drop-filtered",
        outcome = "dropped"
      ));
    });
  });
  let spans = exporter.exported_spans();
  assert_eq!(spans.len(), 1);
  assert_eq!(spans[0].name, "keep-filtered");
  assert_eq!(
    *policy.scope.completed.lock(),
    [("managed".to_owned(), true)]
  );
  let observations = policy.observations.lock();
  assert_eq!(observations.len(), 2);
  for ((fields, _), outcome) in observations.iter().zip(["kept", "dropped"]) {
    assert_eq!(
      fields.get("outcome"),
      Some(&FieldValue::String(outcome.to_owned()))
    );
  }
}

#[test]
fn effective_name_reaches_parentless_observation_preflight() {
  let exporter = TestExporter::default();
  let sink = sink(SimpleSpanProcessor::new(exporter.clone()));
  let policy = Arc::new(ProbePolicy::default());
  sink.control.set_server_policy(policy.clone());
  let exporters = Arc::new(Exporters::default());
  exporters.replace(Some(sink));
  let (layers, _) = ReloadableLayerStack::new(Vec::new(), exporters);
  tracing::subscriber::with_default(Registry::default().with(layers), || {
    let span = crate::otel_info_span_if_parent!(
      effective: "observed-operation", "preflight-operation", outcome = tracing::field::Empty
    );
    assert!(otel::span_is_recorded(&span));
    assert!(!otel::span_is_traced(&span));
    span.record("outcome", "complete");
  });
  assert_eq!(exporter.exported_spans(), []);
  let observations = policy.observations.lock();
  assert_eq!(observations.len(), 1);
  assert_eq!(
    observations[0].0.get("span_name"),
    Some(&FieldValue::String("observed-operation".to_owned()))
  );
  assert_eq!(
    observations[0].0.get("outcome"),
    Some(&FieldValue::String("complete".to_owned()))
  );
}

#[derive(Debug)]
struct ReentrantStart {
  other: Arc<Mutex<Option<SdkSpan>>>,
  downstream: SimpleSpanProcessor<TestExporter>,
}

impl SpanProcessor for ReentrantStart {
  fn on_start(&self, _: &mut SdkSpan, _: &OtelContext) {
    let other = self.other.lock().take();
    if let Some(mut other) = other {
      other.end();
    }
  }

  fn on_end(&self, span: SpanData) {
    self.downstream.on_end(span);
  }

  fn force_flush(&self) -> OTelSdkResult {
    self.downstream.force_flush()
  }

  fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
    self.downstream.shutdown_with_timeout(timeout)
  }
}

#[test]
fn nested_sdk_close_cannot_consume_the_outer_filter() {
  let exporter = TestExporter::default();
  let other = Arc::new(Mutex::new(None));
  let layer = sink(ReentrantStart {
    other: other.clone(),
    downstream: SimpleSpanProcessor::new(exporter.clone()),
  });
  let policy = Arc::new(ProbePolicy::default());
  layer.control.set_server_policy(policy.clone());
  let unrelated = layer.tracer.start("unrelated");
  *other.lock() = Some(unrelated);
  let exporters = Arc::new(Exporters::default());
  exporters.replace(Some(layer));
  let (layers, _) = ReloadableLayerStack::new(Vec::new(), exporters);
  tracing::subscriber::with_default(Registry::default().with(layers), || {
    // Never enter this span: the bridge builds it in on_close while the filter is armed.
    drop(crate::otel_info_span!("drop-filtered", outcome = "dropped"));
  });

  let spans = exporter.exported_spans();
  assert_eq!(spans.len(), 1);
  assert_eq!(spans[0].name, "unrelated");
  let observations = policy.observations.lock();
  assert_eq!(observations.len(), 1);
  assert_eq!(
    observations[0].0.get("span_name"),
    Some(&FieldValue::String("drop-filtered".to_owned()))
  );
}
