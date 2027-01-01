// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! Workflow routing at the boundary of the `OTel` span processor.

use crate::server_capture::{CloseAction, Policy, take_closing_span};
use opentelemetry::trace::Status;
use opentelemetry::{Array, Context, KeyValue, StringValue, Value};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{Span as SdkSpan, SpanData, SpanProcessor};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

#[derive(Clone, Debug, Default)]
pub struct ExportControl(Arc<OnceLock<Arc<dyn Policy>>>);

impl ExportControl {
  pub(crate) fn set_server_policy(&self, policy: Arc<dyn Policy>) {
    let _ = self.0.set(policy);
  }

  pub(crate) fn server_policy(&self) -> Option<&dyn Policy> {
    self.0.get().map(Arc::as_ref)
  }

  pub(crate) fn same_provider(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }

  pub(crate) fn processor<P: SpanProcessor + 'static>(
    &self,
    inner: P,
  ) -> ExportControlledSpanProcessor<P> {
    ExportControlledSpanProcessor {
      inner: Arc::new(inner),
      control: self.clone(),
    }
  }
}

pub fn estimated_span_bytes(span: &SpanData) -> usize {
  let attribute_bytes = |attributes: &[KeyValue]| {
    attributes
      .iter()
      .map(|attribute| {
        64_usize
          .saturating_add(attribute.key.as_str().len())
          .saturating_add(value_bytes(&attribute.value))
      })
      .fold(0, usize::saturating_add)
  };
  let status_bytes = match &span.status {
    Status::Error { description } => description.len(),
    _ => 0,
  };
  512_usize
    .saturating_add(span.name.len())
    .saturating_add(status_bytes)
    .saturating_add(attribute_bytes(&span.attributes))
    .saturating_add(
      span
        .events
        .iter()
        .map(|event| {
          128_usize
            .saturating_add(event.name.len())
            .saturating_add(attribute_bytes(&event.attributes))
        })
        .fold(0, usize::saturating_add),
    )
    .saturating_add(
      span
        .links
        .iter()
        .map(|link| 128_usize.saturating_add(attribute_bytes(&link.attributes)))
        .fold(0, usize::saturating_add),
    )
}

fn value_bytes(value: &Value) -> usize {
  match value {
    Value::Bool(_) | Value::I64(_) | Value::F64(_) => 8,
    Value::String(value) => value.as_str().len(),
    Value::Array(Array::Bool(values)) => values.capacity(),
    Value::Array(Array::I64(values)) => values.capacity().saturating_mul(size_of::<i64>()),
    Value::Array(Array::F64(values)) => values.capacity().saturating_mul(size_of::<f64>()),
    Value::Array(Array::String(values)) => values.iter().map(|value| value.as_str().len()).fold(
      values.capacity().saturating_mul(size_of::<StringValue>()),
      usize::saturating_add,
    ),
    _ => usize::MAX,
  }
}

/// Applies workflow routing before the downstream processor queues a completed span.
#[derive(Debug)]
pub struct ExportControlledSpanProcessor<P> {
  inner: Arc<P>,
  control: ExportControl,
}

impl<P: SpanProcessor + 'static> SpanProcessor for ExportControlledSpanProcessor<P> {
  fn on_start(&self, span: &mut SdkSpan, context: &Context) {
    self.inner.on_start(span, context);
  }

  fn on_end(&self, span: SpanData) {
    match take_closing_span(&self.control) {
      Some((CloseAction::Buffer { scope, root }, observed)) => {
        scope.complete(span, root, self.inner.clone(), observed);
      },
      Some((CloseAction::Filter { filter, scope }, observed)) => {
        if filter.keep(&span, observed, scope.as_deref()) {
          self.inner.on_end(span);
        }
      },
      None => self.inner.on_end(span),
    }
  }

  // Export policy changes only on_end. Preserve downstream flush, shutdown and resource handling;
  // those operations do not decide whether still-active candidate spans should be retained.
  fn force_flush(&self) -> OTelSdkResult {
    self.inner.force_flush()
  }

  fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
    self.inner.shutdown_with_timeout(timeout)
  }

  fn set_resource(&mut self, resource: &Resource) {
    // Resource setup precedes span creation, so no buffered span can own this processor yet.
    Arc::get_mut(&mut self.inner)
      .expect("processor cannot be shared during resource setup")
      .set_resource(resource);
  }
}
