// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

use crate::conditional_export::ExportControl;
use crate::test::TestExporter;
use crate::{Exporters, LogConfig, OtelLayer, OtelSink, ReloadableLayerStack, otel};
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider, SimpleSpanProcessor, SpanData};
use std::future::Future;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::{EnvFilter, Registry};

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

  fn sink(exporter: &TestExporter) -> OtelLayer {
    let control = ExportControl::default();
    let provider = SdkTracerProvider::builder()
      .with_span_processor(control.processor(SimpleSpanProcessor::new(exporter.clone())))
      .build();
    OtelLayer {
      tracer: provider.tracer("reload-test"),
      provider,
      control,
      runtime: None,
    }
  }

  let old = TestExporter::default();
  let new = TestExporter::default();
  let exporters = std::sync::Arc::new(Exporters::default());
  let (layers, _) = ReloadableLayerStack::new(Vec::new(), exporters.clone());
  tracing::subscriber::with_default(Registry::default().with(layers), || {
    exporters.replace(Some(sink(&old)));
    let live = crate::otel_info_span!("live");
    assert!(!live.is_disabled());
    let trace_id = live.context().span().span_context().trace_id();
    let lazy = crate::otel_info_span!("lazy");
    exporters.replace(Some(sink(&new)));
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
    assert!(
      old_spans
        .iter()
        .flat_map(|span| &span.attributes)
        .all(|attribute| attribute.key.as_str() != "bd_log.provider_generation")
    );
  });
}
