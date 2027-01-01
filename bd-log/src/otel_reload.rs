// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! Owns exporter generations without replacing the tracing bridge. A tracing span pins
//! its generation until close, including when `OTel` activates its builder outside a layer
//! callback.

use crate::otel::OtelLayer;
use crate::server_capture::ClosingGuard;
use crate::span_export::ExportControl;
use opentelemetry::trace::{SpanBuilder, Tracer};
use opentelemetry::{Context, KeyValue, Value};
use opentelemetry_sdk::error::OTelSdkError;
use opentelemetry_sdk::trace::{SdkTracerProvider, Span as SdkSpan};
use parking_lot::RwLock;
use std::borrow::Cow;
use std::cell::Cell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Weak};

const GENERATION_KEY: &str = "bd_log.provider_generation";
thread_local! {
  static BUILDING_GENERATION: Cell<i64> = const { Cell::new(0) };
}

#[derive(Default)]
pub struct Exporters {
  current: RwLock<Option<Arc<Generation>>>,
  generations: RwLock<HashMap<i64, Weak<Generation>>>,
  next: AtomicI64,
}

pub struct Generation {
  id: i64,
  exporters: Weak<Exporters>,
  sink: Option<OtelLayer>,
}

impl Exporters {
  pub fn replace(self: &Arc<Self>, sink: Option<OtelLayer>) -> Option<Arc<Generation>> {
    let next = sink.map(|sink| {
      let id = self.next.fetch_add(1, Ordering::Relaxed) + 1;
      let generation = Arc::new(Generation {
        id,
        exporters: Arc::downgrade(self),
        sink: Some(sink),
      });
      self
        .generations
        .write()
        .insert(id, Arc::downgrade(&generation));
      generation
    });
    std::mem::replace(&mut *self.current.write(), next)
  }

  pub fn current(&self) -> Option<Arc<Generation>> {
    self.current.read().clone()
  }

  /// Disable the current exporter and pin every generation still in use for shutdown.
  /// Keep the weak registry intact: closing a lazy span may still need to resolve its builder.
  /// The logger serializes this with exporter replacement.
  pub(crate) fn detach_live(&self) -> Vec<Arc<Generation>> {
    let current = self.current.write().take();
    let live = self
      .generations
      .read()
      .values()
      .filter_map(Weak::upgrade)
      .collect();
    drop(current);
    live
  }
}

impl Generation {
  fn sink(&self) -> &OtelLayer {
    self.sink.as_ref().expect("live OTel exporter")
  }

  pub fn control(&self) -> &ExportControl {
    &self.sink().control
  }

  pub fn provider(&self) -> &SdkTracerProvider {
    &self.sink().provider
  }

  pub(crate) fn shutdown(&self) -> anyhow::Result<()> {
    match self.provider().shutdown() {
      Ok(()) | Err(OTelSdkError::AlreadyShutdown) => Ok(()),
      Err(error) => Err(error.into()),
    }
  }

  pub fn building(&self, build: impl FnOnce()) {
    struct Restore(i64);
    impl Drop for Restore {
      fn drop(&mut self) {
        BUILDING_GENERATION.set(self.0);
      }
    }
    let _restore = Restore(BUILDING_GENERATION.replace(self.id));
    build();
  }
}

impl Drop for Generation {
  fn drop(&mut self) {
    if let Some(exporters) = self.exporters.upgrade() {
      exporters.generations.write().remove(&self.id);
    }
    // The final span of a retired generation may close on a Tokio worker. Draining a batch
    // processor is blocking; don't wait on that worker (especially on a current-thread runtime).
    // TODO: Once the last span closes, this drain is best effort and logger shutdown does not
    // join it. Track and await these drains if live exporter replacement becomes routine.
    if let Some(sink) = self.sink.take()
      && let Some(runtime) = sink.runtime.clone()
    {
      runtime.spawn_blocking(move || drop(sink));
    }
  }
}

pub struct RoutingTracer(pub Arc<Exporters>);

impl Tracer for RoutingTracer {
  type Span = SdkSpan;

  fn span_builder<T: Into<Cow<'static, str>>>(&self, name: T) -> SpanBuilder {
    SpanBuilder::from_name(name)
      .with_attributes([KeyValue::new(GENERATION_KEY, BUILDING_GENERATION.get())])
  }

  fn build_with_context(&self, mut builder: SpanBuilder, parent: &Context) -> Self::Span {
    // The bridge appends tracing attributes after the marker. Remove it before the SDK
    // applies its attribute limit or exposes the data to a processor.
    let marker = builder
      .attributes
      .as_mut()
      .expect("routed OTel builder")
      .remove(0);
    let Value::I64(id) = marker.value else {
      unreachable!("invalid OTel provider generation")
    };
    let generation = self
      .0
      .generations
      .read()
      .get(&id)
      .and_then(Weak::upgrade)
      .expect("tracing span pins its OTel exporter");
    // A lazy span may be built during on_close. A sampler or on_start callback can end
    // another span on this provider; restore the pending close only after the build returns.
    let _closing = ClosingGuard::suspend();
    generation.sink().tracer.build_with_context(builder, parent)
  }
}
