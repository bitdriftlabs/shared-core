// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! OTLP collector sink for `bd-log`.
//!
//! Kept in its own crate so libraries depending on `bd-log` for tracing macros, context
//! propagation, and test trace capture do not transitively pull in `opentelemetry-otlp`
//! (`reqwest`, `tonic`, `prost`, etc.).

use anyhow::anyhow;
use bd_log::otel::{OtelLayer, OtelLayerOptions, OtelSink, build_batch_otel_layer};
use http::{HeaderMap, HeaderName, HeaderValue};
use opentelemetry::KeyValue;
use opentelemetry_otlp::tonic_types::metadata::MetadataMap;
use opentelemetry_otlp::{
  Protocol,
  SpanExporter,
  WithExportConfig,
  WithHttpConfig,
  WithTonicConfig,
};
use opentelemetry_sdk::Resource;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

//
// OtelCollectorProtocol
//

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum OtelCollectorProtocol {
  #[default]
  Grpc,
  HttpBinary,
}

impl OtelCollectorProtocol {
  const fn export_protocol(self) -> Protocol {
    match self {
      Self::Grpc => Protocol::Grpc,
      Self::HttpBinary => Protocol::HttpBinary,
    }
  }
}

//
// OtelCollectorConfig
//

#[derive(Clone, Debug)]
pub struct OtelCollectorConfig {
  pub endpoint: String,
  pub protocol: OtelCollectorProtocol,
  pub service_name: String,
  pub tracer_name: String,
  pub headers: BTreeMap<String, String>,
  pub resource_attributes: BTreeMap<String, String>,
  pub timeout: Duration,
  pub mirror_to_output: bool,
  pub max_attributes_per_span: u32,
  pub max_events_per_span: u32,
}

impl OtelCollectorConfig {
  pub fn new(service_name: impl Into<String>, endpoint: impl Into<String>) -> Self {
    let service_name = service_name.into();

    Self {
      endpoint: endpoint.into(),
      protocol: OtelCollectorProtocol::Grpc,
      tracer_name: service_name.clone(),
      service_name,
      headers: BTreeMap::new(),
      resource_attributes: BTreeMap::new(),
      timeout: Duration::from_secs(3),
      mirror_to_output: false,
      max_attributes_per_span: 16,
      max_events_per_span: 64,
    }
  }

  #[must_use]
  pub fn into_sink(self) -> Arc<dyn OtelSink> {
    Arc::new(self)
  }
}

impl OtelSink for OtelCollectorConfig {
  fn mirror_to_output(&self) -> bool {
    self.mirror_to_output
  }

  fn build_layer(&self) -> anyhow::Result<OtelLayer> {
    let exporter = build_span_exporter(self)?;
    let options = OtelLayerOptions {
      tracer_name: self.tracer_name.clone(),
      resource: build_resource(self),
      max_attributes_per_span: self.max_attributes_per_span,
      max_events_per_span: self.max_events_per_span,
    };

    build_batch_otel_layer(exporter, options)
  }
}

fn build_span_exporter(config: &OtelCollectorConfig) -> anyhow::Result<SpanExporter> {
  match config.protocol {
    OtelCollectorProtocol::Grpc => {
      let mut builder = SpanExporter::builder()
        .with_tonic()
        .with_endpoint(config.endpoint.clone())
        .with_timeout(config.timeout);

      if !config.headers.is_empty() {
        builder = builder.with_metadata(build_tonic_metadata(&config.headers)?);
      }

      builder.build().map_err(Into::into)
    },
    OtelCollectorProtocol::HttpBinary => SpanExporter::builder()
      .with_http()
      .with_protocol(config.protocol.export_protocol())
      .with_endpoint(config.endpoint.clone())
      .with_timeout(config.timeout)
      .with_headers(
        config
          .headers
          .clone()
          .into_iter()
          .collect::<HashMap<_, _>>(),
      )
      .build()
      .map_err(Into::into),
  }
}

fn build_resource(config: &OtelCollectorConfig) -> Resource {
  let mut attributes = Vec::with_capacity(config.resource_attributes.len() + 1);
  attributes.push(KeyValue::new("service.name", config.service_name.clone()));
  attributes.extend(
    config
      .resource_attributes
      .iter()
      .map(|(key, value)| KeyValue::new(key.clone(), value.clone())),
  );

  Resource::builder_empty()
    .with_attributes(attributes)
    .build()
}

fn build_tonic_metadata(headers: &BTreeMap<String, String>) -> anyhow::Result<MetadataMap> {
  let mut header_map = HeaderMap::with_capacity(headers.len());
  for (key, value) in headers {
    let header_name = HeaderName::from_bytes(key.as_bytes())
      .map_err(|error| anyhow!("invalid OTEL header name {key}: {error}"))?;
    let header_value = HeaderValue::from_str(value)
      .map_err(|error| anyhow!("invalid OTEL header value for {key}: {error}"))?;
    header_map.insert(header_name, header_value);
  }

  Ok(MetadataMap::from_headers(header_map))
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn defaults_match_expected_collector_settings() {
    let config = OtelCollectorConfig::new("svc", "http://127.0.0.1:4317");
    assert_eq!(config.service_name, "svc");
    assert_eq!(config.tracer_name, "svc");
    assert_eq!(config.endpoint, "http://127.0.0.1:4317");
    assert_eq!(config.protocol, OtelCollectorProtocol::Grpc);
    assert_eq!(config.timeout, Duration::from_secs(3));
    assert!(!config.mirror_to_output);
    assert_eq!(config.max_attributes_per_span, 16);
    assert_eq!(config.max_events_per_span, 64);
  }

  #[test]
  fn tonic_metadata_rejects_invalid_headers() {
    let mut bad_name = BTreeMap::new();
    bad_name.insert("bad header".to_string(), "ok".to_string());
    assert!(build_tonic_metadata(&bad_name).is_err());

    let mut bad_value = BTreeMap::new();
    bad_value.insert("x-test".to_string(), "bad\nvalue".to_string());
    assert!(build_tonic_metadata(&bad_value).is_err());

    let mut valid = BTreeMap::new();
    valid.insert("x-test".to_string(), "value".to_string());
    let metadata = build_tonic_metadata(&valid).unwrap();
    assert_eq!(
      metadata.get("x-test").and_then(|v| v.to_str().ok()),
      Some("value")
    );
  }

  #[test]
  fn build_layer_rejects_missing_tokio_runtime() {
    let mut config = OtelCollectorConfig::new("svc", "http://127.0.0.1:4318/v1/traces");
    config.protocol = OtelCollectorProtocol::HttpBinary;
    assert!(config.build_layer().is_err());
  }

  #[tokio::test]
  async fn build_layer_succeeds_for_grpc_and_http_binary() {
    let grpc = OtelCollectorConfig::new("svc", "http://127.0.0.1:4317");
    assert!(grpc.build_layer().is_ok());

    let mut http_bin = OtelCollectorConfig::new("svc", "http://127.0.0.1:4318/v1/traces");
    http_bin.protocol = OtelCollectorProtocol::HttpBinary;
    http_bin
      .headers
      .insert("x-api-key".to_string(), "secret".to_string());
    http_bin
      .resource_attributes
      .insert("deployment.environment".to_string(), "test".to_string());
    assert!(http_bin.build_layer().is_ok());
  }
}
