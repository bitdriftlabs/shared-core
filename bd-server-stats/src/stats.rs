// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

#[cfg(test)]
#[path = "./stats_test.rs"]
mod stats_test;

use bd_stats_common::{DynCounter, Id};
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use parking_lot::Mutex;
use prometheus::core::Collector as PromCollector;
use prometheus::proto::{MetricFamily, MetricType};
use prometheus::{
  Counter,
  CounterVec,
  Encoder,
  Histogram,
  HistogramOpts,
  HistogramVec,
  IntCounter,
  IntCounterVec,
  IntGauge,
  IntGaugeVec,
  Opts,
  Registry,
  TextEncoder,
  opts,
  register_counter_vec_with_registry,
  register_counter_with_registry,
  register_histogram_vec_with_registry,
  register_histogram_with_registry,
  register_int_counter_vec_with_registry,
  register_int_counter_with_registry,
  register_int_gauge_vec_with_registry,
  register_int_gauge_with_registry,
};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

// TODO(mattklein123): Potentially add a mechanism to remove unused label variants in long lived
//                     processes. It's unclear if this will ever actually be an issue in practice.

//
// LabelTracker
//

// The maximum number of labels that a label tracker will store. This is arbitrary and can be
// tuned later.
const MAX_LABELS: u64 = 1000;

// Tracks a set of labels to guard against unlimited cardinality explosion.
struct LabelTracker {
  // Using DashMap vs. DashSet to get access to the entry() API.
  labels: DashMap<String, ()>,
  label_count: AtomicU64,
  max_labels: u64,
  label_overflow: IntCounter,
}

impl LabelTracker {
  // Create a new label tracker with a maximum label count.
  fn new(max_labels: u64, registry: &Registry) -> Arc<Self> {
    Arc::new(Self {
      labels: DashMap::new(),
      label_count: AtomicU64::new(0),
      max_labels,
      #[allow(clippy::ignored_unit_patterns)]
      label_overflow: register_int_counter_with_registry!(
        "stats:label_tracker:label_overflow",
        "-",
        registry
      )
      .unwrap(),
    })
  }

  // Track the requested labels to make sure that we don't explode cardinality accidentally. This
  // either return the passed in labels or return a set of fallback labels to use.
  fn track_labels<'a>(
    &self,
    label_names: &[&str],
    label_provider: &'a dyn LabelProvider,
  ) -> Vec<&'a str> {
    let provided_labels = label_provider.labels();
    debug_assert_eq!(
      label_names.len(),
      provided_labels.len(),
      "{label_names:?} does not match length {provided_labels:?}",
    );

    let mut use_fallback_labels = false;
    for (index, label_name) in label_names.iter().enumerate() {
      let final_label = concat_string::concat_string!(label_name, "_", provided_labels[index]);
      if let Entry::Vacant(entry) = self.labels.entry(final_label) {
        // See if there is space. This is not exact as we check the load only which can race, but
        // it's close enough.
        if self.label_count.load(Ordering::Relaxed) < self.max_labels {
          entry.insert(());
          self.label_count.fetch_add(1, Ordering::Relaxed);
        } else {
          use_fallback_labels = true;
          self.label_overflow.inc();
          break;
        }
      }
    }

    if use_fallback_labels {
      return vec!["label_overflow"; provided_labels.len()];
    }
    provided_labels
  }
}

//
// LabeledMetricBuilder
//

// Facilitates building labeled metrics with less parameter passing.
pub struct LabeledMetricBuilder {
  label_tracker: Arc<LabelTracker>,
  scope: Scope,
  label_names: Arc<Vec<&'static str>>,
}

impl LabeledMetricBuilder {
  // Create a new labeled counter with a specific name.
  #[must_use]
  pub fn build_counter(&self, name: &str) -> LabeledMetric<IntCounterVec> {
    self.build_generic(name, |name: &str| {
      IntCounterVec::new(
        Opts::new(self.scope.metric_name(name), "-"),
        &self.label_names,
      )
      .unwrap()
    })
  }

  // Create a new labeled floating-point counter with a specific name.
  #[must_use]
  pub fn build_float_counter(&self, name: &str) -> LabeledMetric<CounterVec> {
    self.build_generic(name, |name: &str| {
      CounterVec::new(
        Opts::new(self.scope.metric_name(name), "-"),
        &self.label_names,
      )
      .unwrap()
    })
  }

  // Create a new labeled gauge with a specific name.
  #[must_use]
  pub fn build_gauge(&self, name: &str) -> LabeledMetric<IntGaugeVec> {
    self.build_generic(name, |name: &str| {
      IntGaugeVec::new(
        Opts::new(self.scope.metric_name(name), "-"),
        &self.label_names,
      )
      .unwrap()
    })
  }

  // Common helper for building a histogram.
  fn build_histogram_helper(
    &self,
    name: &str,
    buckets: Option<&[f64]>,
  ) -> LabeledMetric<HistogramVec> {
    self.build_generic(name, |name: &str| {
      let mut histogram_opts = HistogramOpts::new(self.scope.metric_name(name), "-");
      if let Some(buckets) = buckets {
        histogram_opts = histogram_opts.buckets(buckets.to_vec());
      }
      HistogramVec::new(histogram_opts, &self.label_names).unwrap()
    })
  }

  // Create a new labeled histogram with a specific name and with specified buckets.
  #[must_use]
  pub fn build_histogram_with_buckets(
    &self,
    name: &str,
    buckets: &[f64],
  ) -> LabeledMetric<HistogramVec> {
    self.build_histogram_helper(name, Some(buckets))
  }

  // Create a new labeled histogram with a specific name.
  #[must_use]
  pub fn build_histogram(&self, name: &str) -> LabeledMetric<HistogramVec> {
    self.build_histogram_helper(name, None)
  }

  // Helper for building and registering a labeled metric.
  fn build_generic<
    MetricVecType: Clone + PromCollector + 'static,
    CreateFunc: Fn(&str) -> MetricVecType,
  >(
    &self,
    name: &str,
    create: CreateFunc,
  ) -> LabeledMetric<MetricVecType> {
    let metric_vec = create(name);

    self
      .scope
      .collector
      .inner
      .registry
      .register(Box::new(metric_vec.clone()))
      .unwrap();

    LabeledMetric {
      label_tracker: self.label_tracker.clone(),
      label_names: self.label_names.clone(),
      metric: metric_vec,
    }
  }
}

//
// LabeledMetric
//

// A metric with a specific set of label names that can produce late initialized labeled stats.
#[derive(Clone)]
pub struct LabeledMetric<MetricVecType: Clone> {
  label_tracker: Arc<LabelTracker>,
  label_names: Arc<Vec<&'static str>>,
  metric: MetricVecType,
}

impl<MetricVecType: Clone> LabeledMetric<MetricVecType> {
  // Create a new late initialized metric for later use.
  #[must_use]
  pub fn new_metric<MetricType>(&self) -> LateInitializedMetric<MetricVecType, MetricType> {
    LateInitializedMetric {
      labeled_metric: self.clone(),
      real_metric: None,
    }
  }
}

pub type LabeledCounter = LabeledMetric<IntCounterVec>;
pub type LabeledFloatCounter = LabeledMetric<CounterVec>;
pub type LabeledGauge = LabeledMetric<IntGaugeVec>;
pub type LabeledHistogram = LabeledMetric<HistogramVec>;

//
// LabelProvider
//

// Trait to provide labels to a LateInitializedMetric.
pub trait LabelProvider: Send + Sync {
  // Returns the current set of label names. The length of the vector and the order must match
  // that used to create the LabeledMetric.
  fn labels(&self) -> Vec<&str>;
}

impl LabelProvider for String {
  fn labels(&self) -> Vec<&str> {
    vec![self]
  }
}

impl LabelProvider for &str {
  fn labels(&self) -> Vec<&str> {
    vec![*self]
  }
}

impl LabelProvider for Vec<&str> {
  fn labels(&self) -> Vec<&str> {
    self.clone()
  }
}

//
// GetMetricWithLabels
//

// Trait to wrap with_label_values() for each prometheus metric vec type.
pub trait GetMetricWithLabels<MetricType> {
  fn with_label_values(&self, labels: &[&str]) -> MetricType;
}

impl GetMetricWithLabels<IntCounter> for IntCounterVec {
  fn with_label_values(&self, labels: &[&str]) -> IntCounter {
    self.with_label_values(labels)
  }
}

impl GetMetricWithLabels<Counter> for CounterVec {
  fn with_label_values(&self, labels: &[&str]) -> Counter {
    self.with_label_values(labels)
  }
}

impl GetMetricWithLabels<IntGauge> for IntGaugeVec {
  fn with_label_values(&self, labels: &[&str]) -> IntGauge {
    self.with_label_values(labels)
  }
}

impl GetMetricWithLabels<Histogram> for HistogramVec {
  fn with_label_values(&self, labels: &[&str]) -> Histogram {
    self.with_label_values(labels)
  }
}

//
// LateInitializedMetric
//

// This is a metric backed by a LabeledMetric that has its real stat initialized on first use.
// This allows the labels to be provided at that time, since labels may not be known at
// initialization time.
pub struct LateInitializedMetric<MetricVecType: Clone, MetricType> {
  labeled_metric: LabeledMetric<MetricVecType>,
  real_metric: Option<MetricType>,
}

impl<MetricVecType: Clone + GetMetricWithLabels<MetricType>, MetricType>
  LateInitializedMetric<MetricVecType, MetricType>
{
  // Get the metric. Labels will be initialized on first use. Note that re-initialization is
  // not currently performed if the labels change for some reason.
  pub fn get(&mut self, label_provider: &dyn LabelProvider) -> &MetricType {
    self.real_metric.get_or_insert_with(|| {
      let final_labels = self
        .labeled_metric
        .label_tracker
        .track_labels(&self.labeled_metric.label_names, label_provider);

      self.labeled_metric.metric.with_label_values(&final_labels)
    })
  }
}

pub type LateInitializedCounter = LateInitializedMetric<IntCounterVec, IntCounter>;
pub type LateInitializedFloatCounter = LateInitializedMetric<CounterVec, Counter>;
pub type LateInitializedGauge = LateInitializedMetric<IntGaugeVec, IntGauge>;
pub type LateInitializedHistogram = LateInitializedMetric<HistogramVec, Histogram>;

//
// CounterWrapper
//

#[derive(Debug)]
pub struct CounterWrapper(IntCounter);

impl CounterWrapper {
  #[must_use]
  pub fn make_dyn(counter: IntCounter) -> DynCounter {
    Arc::new(Self(counter))
  }
}

impl bd_stats_common::Counter for CounterWrapper {
  fn inc(&self) {
    self.0.inc_by(1);
  }

  fn inc_by(&self, value: u64) {
    self.0.inc_by(value);
  }
}

//
// Scope
//

// Named metrics scope used to create metrics.
#[derive(Clone)]
#[allow(clippy::struct_field_names)]
pub struct Scope {
  name: String,
  collector: Collector,
  labels: HashMap<String, String>,
}

const SEP: &str = ":";

impl Scope {
  // Create final labels from both scope labels and input labels.
  fn final_labels(&self, labels: HashMap<String, String>) -> HashMap<String, String> {
    let mut new_labels = self.labels.clone();
    new_labels.extend(labels);
    new_labels
  }

  // Create a sub-scope.
  #[must_use]
  pub fn scope(&self, extend: &str) -> Self {
    self.scope_with_labels(extend, HashMap::new())
  }

  // Create a sub-scope with a set of fixed labels.
  #[must_use]
  pub fn scope_with_labels(&self, extend: &str, labels: HashMap<String, String>) -> Self {
    let name = if extend.is_empty() {
      self.name.clone()
    } else {
      self.metric_name(extend)
    };

    Self {
      name,
      collector: self.collector.clone(),
      labels: self.final_labels(labels),
    }
  }

  // Create a new labeled metric builder.
  #[must_use]
  pub fn labeled_metric_builder(&self, label_names: &[&'static str]) -> LabeledMetricBuilder {
    LabeledMetricBuilder {
      label_tracker: self.collector.inner.label_tracker.clone(),
      scope: self.clone(),
      label_names: Arc::new(label_names.to_vec()),
    }
  }

  // Create a new counter with scope labels.
  #[must_use]
  pub fn counter(&self, name: &str) -> IntCounter {
    self.counter_with_labels(name, HashMap::new())
  }

  pub fn counter_checked(&self, name: &str) -> anyhow::Result<IntCounter> {
    self.counter_with_labels_checked(name, HashMap::new())
  }

  // Create a new counter with scope and provided labels.
  #[must_use]
  pub fn counter_with_labels(&self, name: &str, labels: HashMap<String, String>) -> IntCounter {
    self.counter_with_labels_checked(name, labels).unwrap()
  }

  pub fn counter_with_labels_checked(
    &self,
    name: &str,
    labels: HashMap<String, String>,
  ) -> anyhow::Result<IntCounter> {
    let name = self.metric_name(name);
    let labels = self.final_labels(labels);
    Ok(
      match self
        .collector
        .inner
        .counters
        .entry(Id::new(name.clone(), labels.clone().into_iter().collect()))
      {
        Entry::Occupied(entry) => entry.get().clone(),
        Entry::Vacant(entry) => {
          let opts = opts!(name, "-").const_labels(labels);
          let counter = register_int_counter_with_registry!(opts, self.collector.inner.registry)?;
          entry.insert(counter).value().clone()
        },
      },
    )
  }

  // Create a new counter vec that can be used to produce labeled counters. This does not use
  // any scope labels. Only the provided labels are used.
  #[must_use]
  pub fn counter_vec(&self, name: &str, labels: &[&str]) -> IntCounterVec {
    self.counter_vec_checked(name, labels).unwrap()
  }

  pub fn counter_vec_checked(&self, name: &str, labels: &[&str]) -> anyhow::Result<IntCounterVec> {
    let id = VecId {
      name: self.metric_name(name),
      label_names: labels.iter().map(|&s| s.to_string()).collect(),
    };
    Ok(match self.collector.inner.counter_vecs.entry(id) {
      Entry::Occupied(entry) => entry.get().clone(),
      Entry::Vacant(entry) => {
        let counter = register_int_counter_vec_with_registry!(
          self.metric_name(name),
          "-",
          labels,
          self.collector.inner.registry
        )?;
        entry.insert(counter).value().clone()
      },
    })
  }

  // Create a new floating-point counter with scope labels.
  #[must_use]
  pub fn float_counter(&self, name: &str) -> Counter {
    self.float_counter_with_labels(name, HashMap::new())
  }

  pub fn float_counter_checked(&self, name: &str) -> anyhow::Result<Counter> {
    self.float_counter_with_labels_checked(name, HashMap::new())
  }

  // Create a new floating-point counter with scope and provided labels.
  #[must_use]
  pub fn float_counter_with_labels(&self, name: &str, labels: HashMap<String, String>) -> Counter {
    self
      .float_counter_with_labels_checked(name, labels)
      .unwrap()
  }

  pub fn float_counter_with_labels_checked(
    &self,
    name: &str,
    labels: HashMap<String, String>,
  ) -> anyhow::Result<Counter> {
    let name = self.metric_name(name);
    let labels = self.final_labels(labels);
    Ok(
      match self
        .collector
        .inner
        .float_counters
        .entry(Id::new(name.clone(), labels.clone().into_iter().collect()))
      {
        Entry::Occupied(entry) => entry.get().clone(),
        Entry::Vacant(entry) => {
          let opts = opts!(name, "-").const_labels(labels);
          let counter = register_counter_with_registry!(opts, self.collector.inner.registry)?;
          entry.insert(counter).value().clone()
        },
      },
    )
  }

  // Create a new floating-point counter vec that can be used to produce labeled counters. This
  // does not use scope labels. Only the provided labels are used.
  #[must_use]
  pub fn float_counter_vec(&self, name: &str, labels: &[&str]) -> CounterVec {
    self.float_counter_vec_checked(name, labels).unwrap()
  }

  pub fn float_counter_vec_checked(
    &self,
    name: &str,
    labels: &[&str],
  ) -> anyhow::Result<CounterVec> {
    let id = VecId {
      name: self.metric_name(name),
      label_names: labels.iter().map(|&label| label.to_string()).collect(),
    };
    Ok(match self.collector.inner.float_counter_vecs.entry(id) {
      Entry::Occupied(entry) => entry.get().clone(),
      Entry::Vacant(entry) => {
        let counter = register_counter_vec_with_registry!(
          self.metric_name(name),
          "-",
          labels,
          self.collector.inner.registry
        )?;
        entry.insert(counter).value().clone()
      },
    })
  }

  // Create a new gauge with scope labels.
  #[must_use]
  pub fn gauge(&self, name: &str) -> IntGauge {
    let name = self.metric_name(name);
    self
      .collector
      .inner
      .gauges
      .entry(Id::new(
        name.clone(),
        self.labels.clone().into_iter().collect(),
      ))
      .or_insert_with(|| {
        let opts = opts!(name, "-").const_labels(self.labels.clone());
        #[allow(clippy::ignored_unit_patterns)]
        register_int_gauge_with_registry!(opts, self.collector.inner.registry).unwrap()
      })
      .clone()
  }

  // Create a new gauge vec that can be used to produce labeled counters.
  #[must_use]
  pub fn gauge_vec(&self, name: &str, labels: &[&str]) -> IntGaugeVec {
    #[allow(clippy::ignored_unit_patterns)]
    register_int_gauge_vec_with_registry!(
      self.metric_name(name),
      "-",
      labels,
      self.collector.inner.registry
    )
    .unwrap()
  }

  // Create a new histogram with scope labels.
  #[must_use]
  pub fn histogram(&self, name: &str) -> Histogram {
    self.histogram_ex(name, None)
  }

  fn histogram_ex(&self, name: &str, buckets: Option<&[f64]>) -> Histogram {
    let name = self.metric_name(name);
    self
      .collector
      .inner
      .histograms
      .entry(Id::new(
        name.clone(),
        self.labels.clone().into_iter().collect(),
      ))
      .or_insert_with(|| {
        let mut histogram_opts = HistogramOpts::new(name, "-");
        histogram_opts = histogram_opts.const_labels(self.labels.clone());
        histogram_opts = if let Some(buckets) = buckets {
          histogram_opts.buckets(buckets.to_vec())
        } else {
          histogram_opts
        };
        #[allow(clippy::ignored_unit_patterns)]
        register_histogram_with_registry!(histogram_opts, self.collector.inner.registry).unwrap()
      })
      .clone()
  }

  // Create a new histogram vec that can be used to produce labeled counters.
  #[must_use]
  pub fn histogram_vec(&self, name: &str, labels: &[&str]) -> HistogramVec {
    #[allow(clippy::ignored_unit_patterns)]
    register_histogram_vec_with_registry!(
      self.metric_name(name),
      "-",
      labels,
      self.collector.inner.registry
    )
    .unwrap()
  }

  // Create a new histogram with custom buckets and scope labels.
  #[must_use]
  pub fn histogram_with_buckets(&self, name: &str, buckets: &[f64]) -> Histogram {
    self.histogram_ex(name, Some(buckets))
  }

  // Build the final metric name from the current scope.
  fn metric_name(&self, name: &str) -> String {
    if self.name.is_empty() {
      name.to_string()
    } else {
      format!("{}{SEP}{name}", self.name)
    }
  }
}

//
// GatherMetrics
//

// Trait that wraps a source for gathering metrics.
pub trait GatherMetrics: Send + Sync {
  // Gather all metrics from the source.
  fn gather(&self) -> Vec<MetricFamily>;

  /// A family from this source was omitted because its name or one of its samples is in use.
  fn on_name_conflict(&self, _name: &str) {}
}

fn exposition_names(family: &MetricFamily) -> impl Iterator<Item = Cow<'_, str>> {
  // The text encoder writes these samples in addition to the family metadata. Reserving just
  // family names would let a later counter collide with e.g. a built-in histogram's count.
  let suffixes: &[&str] = match family.get_field_type() {
    MetricType::HISTOGRAM => &["_bucket", "_sum", "_count"],
    MetricType::SUMMARY => &["_sum", "_count"],
    _ => &[],
  };
  let name = family.name();
  std::iter::once(Cow::Borrowed(name)).chain(
    suffixes
      .iter()
      .map(move |suffix| Cow::Owned(format!("{name}{suffix}"))),
  )
}

//
// Collector
//

type OnGatherCallback = Box<dyn Fn() + Send>;

// Wrapper around a prometheus collector.
#[derive(Hash, Eq, PartialEq)]
struct VecId {
  name: String,
  label_names: Vec<String>,
}
struct CollectorInner {
  registry: Registry,
  label_tracker: Arc<LabelTracker>,
  chained_collectors: Mutex<Vec<Arc<dyn GatherMetrics>>>,
  on_gather_callbacks: Mutex<Vec<OnGatherCallback>>,
  counters: DashMap<Id, IntCounter>,
  counter_vecs: DashMap<VecId, IntCounterVec>,
  float_counters: DashMap<Id, Counter>,
  float_counter_vecs: DashMap<VecId, CounterVec>,
  gauges: DashMap<Id, IntGauge>,
  histograms: DashMap<Id, Histogram>,
}
#[derive(Clone)]
pub struct Collector {
  inner: Arc<CollectorInner>,
}

impl Default for Collector {
  // Create a new collector with default settings.
  fn default() -> Self {
    Self::new_with_label_limit(MAX_LABELS)
  }
}

impl Collector {
  // Create a new collector with a specific label limit.
  #[must_use]
  pub fn new_with_label_limit(label_limit: u64) -> Self {
    let registry = Registry::default();
    let label_tracker = LabelTracker::new(label_limit, &registry);
    Self {
      inner: Arc::new(CollectorInner {
        registry,
        label_tracker,
        chained_collectors: Mutex::default(),
        on_gather_callbacks: Mutex::default(),
        counters: DashMap::new(),
        counter_vecs: DashMap::new(),
        float_counters: DashMap::new(),
        float_counter_vecs: DashMap::new(),
        gauges: DashMap::new(),
        histograms: DashMap::new(),
      }),
    }
  }

  // Create a named scope.
  #[must_use]
  pub fn scope(&self, name: &str) -> Scope {
    Scope {
      name: name.to_string(),
      collector: self.clone(),
      labels: HashMap::new(),
    }
  }

  // Dump output for debugging stat names.
  #[must_use]
  pub fn debug_output(&self) -> String {
    let mut output = String::new();

    for family in self.gather_all() {
      for metric in &family.metric {
        let labels = metric
          .label
          .iter()
          .map(|label| format!("{}: {}", label.name(), label.value()))
          .collect::<Vec<_>>()
          .join(", ");
        writeln!(&mut output, "{}: ({})", family.name(), labels).unwrap();
      }
    }

    output
  }

  // Dump prometheus output.
  #[must_use]
  pub fn prometheus_output(&self) -> Vec<u8> {
    let output = self.gather_all();
    let encoder = TextEncoder::new();
    let mut buffer = vec![];

    encoder.encode(&output, &mut buffer).unwrap();
    buffer
  }

  // Gather all metrics in proto form.
  #[must_use]
  pub fn gather(&self) -> Vec<MetricFamily> {
    self.gather_all()
  }

  // Add a callback that will be called before metrics are gathered during scrape. This can be used
  // to update on demand metrics.
  pub fn add_gather_callback(&self, callback: impl Fn() + Send + 'static) {
    self
      .inner
      .on_gather_callbacks
      .lock()
      .push(Box::new(callback));
  }

  /// Add a source to the same scrape. The host registry and earlier sources keep ownership of
  /// their names; conflicting families from this source are omitted, not merged.
  pub fn chain(&self, collector: Arc<dyn GatherMetrics>) {
    self.inner.chained_collectors.lock().push(collector);
  }

  // Gather all metrics including chained collectors.
  fn gather_all(&self) -> Vec<MetricFamily> {
    for callback in &*self.inner.on_gather_callbacks.lock() {
      callback();
    }

    let mut output = self.inner.registry.gather();
    let collectors = self.inner.chained_collectors.lock().clone();
    if collectors.is_empty() {
      return output;
    }

    let mut names: HashSet<_> = output.iter().flat_map(exposition_names).collect();
    let mut accepted = Vec::new();
    for collector in collectors {
      for family in collector.gather() {
        if exposition_names(&family).any(|name| names.contains(&name)) {
          collector.on_name_conflict(family.name());
        } else {
          names.extend(exposition_names(&family).map(|name| Cow::Owned(name.into_owned())));
          accepted.push(family);
        }
      }
    }
    output.extend(accepted);
    output
  }
}

//
// StackAutoGauge
//

// Helper to increment a gauge and decrement it on destruction.
pub struct StackAutoGauge<'a> {
  gauge: &'a IntGauge,
}

impl<'a> StackAutoGauge<'a> {
  // Create a new AutoGauge that will increment on construction and decrement on
  // destruction.
  #[must_use]
  pub fn new(gauge: &'a IntGauge) -> Self {
    gauge.add(1);
    Self { gauge }
  }
}

impl Drop for StackAutoGauge<'_> {
  fn drop(&mut self) {
    debug_assert!(self.gauge.get() > 0);
    self.gauge.sub(1);
  }
}

//
// AutoGauge
//

// Helper to increment a gauge and decrement it on destruction.
pub struct AutoGauge {
  gauge: IntGauge,
}

impl AutoGauge {
  // Create a new AutoGauge that will increment on construction and decrement on
  // destruction.
  #[must_use]
  pub fn new(gauge: IntGauge) -> Self {
    gauge.add(1);
    Self { gauge }
  }
}

impl Drop for AutoGauge {
  fn drop(&mut self) {
    debug_assert!(self.gauge.get() > 0);
    self.gauge.sub(1);
  }
}

//
// ContributionGauge
//

/// Tracks one owner's signed contribution to a shared gauge.
///
/// Clones share the same contribution, while separate instances can safely contribute to the
/// same underlying gauge. The outstanding contribution is removed when the final handle drops.
#[derive(Clone)]
pub struct ContributionGauge {
  inner: Arc<ContributionGaugeInner>,
}

struct ContributionGaugeInner {
  gauge: IntGauge,
  contribution: Mutex<i64>,
}

impl ContributionGauge {
  /// Create a zero-valued contribution to `gauge`.
  #[must_use]
  pub fn new(gauge: IntGauge) -> Self {
    Self {
      inner: Arc::new(ContributionGaugeInner {
        gauge,
        contribution: Mutex::new(0),
      }),
    }
  }

  /// Increase this owner's contribution and the shared gauge.
  pub fn inc_by(&self, value: u64) {
    let mut contribution = self.inner.contribution.lock();
    // A contribution is signed, but increments are not. An increment outside the signed range
    // can still be offset by an existing negative contribution before it saturates.
    let next = match i64::try_from(value) {
      Ok(value) => contribution.saturating_add(value),
      Err(_) if contribution.is_negative() => {
        i64::try_from(value - contribution.unsigned_abs()).unwrap_or(i64::MAX)
      },
      Err(_) => i64::MAX,
    };
    Self::update_gauge(&self.inner.gauge, *contribution, next);
    *contribution = next;
  }

  /// Decrease this owner's contribution and the shared gauge.
  pub fn dec_by(&self, value: u64) {
    let mut contribution = self.inner.contribution.lock();
    // Mirror `inc_by`: an unrepresentable decrement can still be offset by an existing positive
    // contribution before it saturates.
    let next = match i64::try_from(value) {
      Ok(value) => contribution.saturating_sub(value),
      Err(_) if contribution.is_positive() => {
        let magnitude = value - contribution.unsigned_abs();
        i64::try_from(magnitude).map_or(i64::MIN, |magnitude| -magnitude)
      },
      Err(_) => i64::MIN,
    };
    Self::update_gauge(&self.inner.gauge, *contribution, next);
    *contribution = next;
  }

  /// Set this owner's contribution while preserving all other owners' values.
  pub fn set(&self, value: i64) {
    let mut contribution = self.inner.contribution.lock();
    Self::update_gauge(&self.inner.gauge, *contribution, value);
    *contribution = value;
  }

  /// Remove this owner's outstanding contribution from the shared gauge.
  pub fn clear(&self) {
    let mut contribution = self.inner.contribution.lock();
    Self::update_gauge(&self.inner.gauge, *contribution, 0);
    *contribution = 0;
  }

  /// Reconcile one owner's old and new contributions without changing other owners' values.
  ///
  /// For example, changing this owner from `-4` to `3` adds `7` to the shared gauge. It does not
  /// set the shared gauge to `3`, because other owners may have outstanding contributions.
  ///
  /// The distance from `i64::MIN` to `i64::MAX` cannot fit in one signed `IntGauge` adjustment.
  /// That rare transition is applied as `i64::MAX`, `i64::MAX`, and `1` sized chunks.
  fn update_gauge(gauge: &IntGauge, current: i64, next: i64) {
    // `abs_diff` preserves the full unsigned magnitude of the owner's required adjustment.
    let mut remaining = next.abs_diff(current);
    let maximum_adjustment = u64::try_from(i64::MAX).unwrap_or(u64::MAX);
    while remaining > 0 {
      // Limit every Prometheus call to the signed range accepted by `IntGauge::add` and `sub`.
      let adjustment = remaining.min(maximum_adjustment);
      let adjustment = i64::try_from(adjustment).unwrap_or(i64::MAX);
      if next > current {
        // The owner's value increased, so its delta increases the shared gauge.
        gauge.add(adjustment);
      } else {
        // The owner's value decreased, so its delta decreases the shared gauge.
        gauge.sub(adjustment);
      }
      // Ordinary transitions finish here. A range-spanning transition loops for its next chunk.
      remaining = remaining.saturating_sub(u64::try_from(adjustment).unwrap_or(u64::MAX));
    }
  }
}

impl Drop for ContributionGaugeInner {
  fn drop(&mut self) {
    let contribution = *self.contribution.get_mut();
    ContributionGauge::update_gauge(&self.gauge, contribution, 0);
  }
}
