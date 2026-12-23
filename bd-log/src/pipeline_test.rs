// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

use crate::conditional_export::ExportControl;
use crate::server_capture::{
  EventOutput,
  FieldValue,
  Fields,
  ObservationRule,
  Policy,
  RootContext,
  Scope,
  SpanPlan,
  SpanRoute,
};
use crate::test::TestExporter;
use crate::{Exporters, LogConfig, OtelLayer, OtelSink, ReloadableLayerStack, otel};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::{
  BatchConfigBuilder,
  BatchSpanProcessor,
  Sampler,
  SdkTracerProvider,
  SimpleSpanProcessor,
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
    let retained = live.in_scope(|| {
      drop(crate::otel_info_span_if_parent!("late-child"));
      drop(crate::otel_span_on_error!("discarded-conditional"));
      crate::otel_span_on_error!("late-conditional")
    });
    retained.retain();
    drop(retained);
    drop(lazy);
    drop(live);
    drop(crate::otel_info_span!("new"));

    assert_eq!(new.exported_spans().len(), 1);
    assert_eq!(new.exported_spans()[0].name, "new");
    let old_spans = old.exported_spans();
    assert_eq!(old_spans.len(), 4);
    let live = old_spans.iter().find(|span| span.name == "live").unwrap();
    assert_eq!(trace_id, live.span_context.trace_id());
    for name in ["late-child", "late-conditional"] {
      let child = old_spans.iter().find(|span| span.name == name).unwrap();
      assert_eq!(child.parent_span_id, live.span_context.span_id());
      assert_eq!(child.span_context.trace_id(), trace_id);
    }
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
    parent.in_scope(|| {
      assert!(!crate::otel_info_span_if_parent!("local-child").is_disabled());
      exporters.replace(Some(sink));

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
struct ProbeScope(Mutex<Vec<(String, bool)>>);

impl Scope for ProbeScope {
  fn root_updated(&self) {}

  fn captures_children(&self) -> bool {
    true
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
    self.0.lock().push((span.name.into_owned(), root));
  }
}

#[derive(Default, Debug)]
struct ProbePolicy {
  scope: Arc<ProbeScope>,
  observations: Mutex<Vec<(Fields, Fields)>>,
  suppressed_actions: AtomicUsize,
}

impl Policy for ProbePolicy {
  fn span_plan(&self, name: &str, root: Option<RootContext<'_>>) -> SpanPlan {
    let route = match name {
      "managed" => SpanRoute::Capture(self.scope.clone()),
      "disabled" => SpanRoute::Disable,
      "legacy-failure" | "legacy-success" | "admitted-child" => {
        assert!(root.is_none());
        SpanRoute::Disable
      },
      _ => SpanRoute::Export,
    };
    SpanPlan {
      route,
      observations: (name == "disabled").then(|| {
        Arc::from([Arc::new(ObservationRule {
          span_name: None,
          span_fields: ["outcome".to_owned()].into(),
          scope_fields: ["tenant".to_owned()].into(),
          scope_name: Some("ancestor".to_owned()),
        })])
      }),
      scope_fields: (name == "ancestor").then(|| Arc::new(["tenant".to_owned()].into())),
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
    crate::otel_span_on_error!("legacy-failure").retain();
    drop(crate::otel_span_on_error!("legacy-success"));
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
    *policy.scope.0.lock(),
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
    ["admitted-child", "ancestor", "legacy-failure"]
  );
  assert_eq!(spans[1].events.len(), 1);
  assert!(spans[1].events[0].attributes.iter().any(|attribute| {
    attribute.key.as_str() == "event.name" && attribute.value.as_str() == "visible"
  }));
}
