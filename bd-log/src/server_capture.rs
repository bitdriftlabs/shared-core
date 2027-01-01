// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

//! Transport-independent hooks for the optional server capture policy.
//!
//! A span can participate in workflow observation without producing an `OTel` span. For managed
//! traces, the `OTel` bridge still builds the span and hands it to the owning capture on close.

use crate::span_export::ExportControl;
pub use crate::span_export::estimated_span_bytes;
use opentelemetry_sdk::trace::{SpanData, SpanProcessor};
use parking_lot::Mutex;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::fmt::{Debug, Formatter};
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;
use tracing::field::{Field, Visit};

#[derive(Clone, Debug, PartialEq)]
pub enum FieldValue {
  String(String),
  Unsigned(u64),
  Signed(i64),
  Double(f64),
  Bool(bool),
}

pub type Fields = BTreeMap<&'static str, FieldValue>;
/// Shared typed root context for both capture admission and span-close scope lookup.
pub type RootFields = Arc<Mutex<Arc<Fields>>>;

/// Runtime-owned limits for the typed field view, independent of the host exporter.
#[derive(Clone, Copy, Debug)]
pub struct FieldLimits {
  pub max_string_bytes: usize,
  pub max_observation_fields: usize,
  pub max_scope_fields: usize,
  pub max_root_fields: usize,
}

impl Default for FieldLimits {
  fn default() -> Self {
    Self {
      max_string_bytes: usize::MAX,
      max_observation_fields: usize::MAX,
      max_scope_fields: usize::MAX,
      max_root_fields: usize::MAX,
    }
  }
}

/// Capture only typed tracing fields, stopping before allocating values that won't be retained.
pub(crate) struct FieldVisitor<'a> {
  pub(crate) fields: &'a mut Fields,
  keys: Option<&'a HashSet<String>>,
  max_string_bytes: usize,
  max_fields: usize,
}

impl<'a> FieldVisitor<'a> {
  pub(crate) fn new(fields: &'a mut Fields, max_string_bytes: usize) -> Self {
    Self {
      fields,
      keys: None,
      max_string_bytes,
      max_fields: usize::MAX,
    }
  }

  pub(crate) fn selected(
    fields: &'a mut Fields,
    keys: Option<&'a HashSet<String>>,
    max_string_bytes: usize,
    max_fields: usize,
  ) -> Self {
    Self {
      fields,
      keys,
      max_string_bytes,
      max_fields,
    }
  }

  fn includes(&self, field: &Field) -> bool {
    self.keys.is_none_or(|keys| keys.contains(field.name()))
      && (self.fields.len() < self.max_fields || self.fields.contains_key(field.name()))
  }
}

impl Visit for FieldVisitor<'_> {
  fn record_debug(&mut self, field: &Field, _: &dyn Debug) {
    if self.includes(field) {
      self.fields.remove(field.name());
    }
  }

  fn record_str(&mut self, field: &Field, value: &str) {
    if !self.includes(field) {
      return;
    }
    if value.len() > self.max_string_bytes {
      // Don't let an older value survive a field replacement we cannot retain.
      self.fields.remove(field.name());
    } else {
      self
        .fields
        .insert(field.name(), FieldValue::String(value.to_owned()));
    }
  }

  fn record_u64(&mut self, field: &Field, value: u64) {
    if self.includes(field) {
      self
        .fields
        .insert(field.name(), FieldValue::Unsigned(value));
    }
  }

  fn record_i64(&mut self, field: &Field, value: i64) {
    if self.includes(field) {
      self.fields.insert(field.name(), FieldValue::Signed(value));
    }
  }

  fn record_f64(&mut self, field: &Field, value: f64) {
    if self.includes(field) {
      self.fields.insert(field.name(), FieldValue::Double(value));
    }
  }

  fn record_bool(&mut self, field: &Field, value: bool) {
    if self.includes(field) {
      self.fields.insert(field.name(), FieldValue::Bool(value));
    }
  }
}

pub(crate) struct RoutingName(pub &'static str, pub Option<String>);

impl Visit for RoutingName {
  fn record_debug(&mut self, _: &Field, _: &dyn Debug) {}

  fn record_str(&mut self, field: &Field, value: &str) {
    if field.name() == self.0 {
      self.1 = Some(value.to_owned());
    }
  }
}

pub(crate) fn with_event_name<T>(event: &tracing::Event<'_>, mut f: impl FnMut(&str) -> T) -> T {
  struct VisitName<'a, F, T> {
    key: Field,
    f: &'a mut F,
    result: Option<T>,
  }

  impl<F: FnMut(&str) -> T, T> Visit for VisitName<'_, F, T> {
    fn record_debug(&mut self, _: &Field, _: &dyn Debug) {}

    fn record_str(&mut self, field: &Field, value: &str) {
      if *field == self.key && self.result.is_none() {
        self.result = Some((self.f)(value));
      }
    }
  }

  if let Some(key) = event.metadata().fields().field("event.name") {
    let mut visitor = VisitName {
      key,
      f: &mut f,
      result: None,
    };
    event.record(&mut visitor);
    if let Some(result) = visitor.result {
      return result;
    }
  }
  f(event.metadata().name())
}

/// A policy compiled from the workflow's observation selector.
pub struct ObservationRule {
  pub span_name: Option<String>,
  pub span_fields: HashSet<String>,
  pub scope_fields: HashSet<String>,
  pub scope_name: Option<String>,
}

/// Selected ancestor fields shared by observations below that ancestor.
pub(crate) struct ObservationScope {
  pub(crate) fields: RootFields,
  pub(crate) keys: Option<Arc<HashSet<String>>>,
}

impl ObservationScope {
  pub(crate) fn new(keys: Option<Arc<HashSet<String>>>) -> Self {
    Self {
      fields: Arc::default(),
      keys,
    }
  }
}

pub(crate) struct SpanObservation {
  started: Instant,
  pub(crate) fields: Fields,
  name: String,
  pub(crate) rule: Arc<ObservationRule>,
  pub(crate) scope: Option<Arc<ObservationScope>>,
}

impl SpanObservation {
  pub(crate) fn new(
    name: String,
    rule: Arc<ObservationRule>,
    scope: Option<Arc<ObservationScope>>,
    fields: Fields,
  ) -> Self {
    Self {
      started: Instant::now(),
      fields,
      name,
      rule,
      scope,
    }
  }

  pub(crate) fn close(&mut self, max_scope_fields: usize) -> (Fields, Fields) {
    self.fields.insert(
      "span_name",
      FieldValue::String(std::mem::take(&mut self.name)),
    );
    self.fields.insert(
      "duration_seconds",
      FieldValue::Double(self.started.elapsed().as_secs_f64()),
    );
    let scope = self.scope.as_ref().map_or_else(Fields::new, |scope| {
      let fields = scope.fields.lock();
      fields
        .iter()
        .filter(|(key, _)| self.rule.scope_fields.contains(**key))
        .take(max_scope_fields)
        .map(|(key, value)| (*key, value.clone()))
        .collect()
    });
    (std::mem::take(&mut self.fields), scope)
  }
}

/// Routing for a new span. A close filter affects only that span, not its inherited scope.
pub enum SpanRoute {
  Export,
  Disable,
  Capture(Arc<dyn Scope>),
  Filter(Arc<dyn CloseFilter>),
}

/// Output routing for an event; independent of whether workflows evaluate it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum EventOutput {
  Forward,
  Suppress,
}

/// Recording state of the nearest direct tracing ancestor.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SpanParent {
  Absent,
  Recording,
  Suppressed,
}

/// Initial routing inputs. The field view is collected only if a selected workflow needs it.
pub struct RootContext<'a> {
  pub module: Option<&'a str>,
  pub local_default: Option<bool>,
  pub parent: SpanParent,
  pub inherits: bool,
  pub if_parent: bool,
  pub fields: &'a dyn Fn() -> RootFields,
}

/// Decisions for a single call site, taken from the same policy revision.
pub struct SpanPlan {
  pub route: SpanRoute,
  pub observations: Option<Arc<[Arc<ObservationRule>]>>,
  pub scope_fields: Option<Arc<HashSet<String>>>,
}

/// Preflight decision for an `if_parent` span without an admitted parent.
pub enum UnparentedSpan {
  Skip,
  Observe,
  StartRoot,
}

/// Host-installed policy. The logging facade does not own a network or metrics dependency.
pub trait Policy: Debug + Send + Sync {
  fn field_limits(&self) -> FieldLimits {
    FieldLimits::default()
  }

  /// Resolve export routing and independent observation. Initial fields are collected lazily.
  fn span_plan(&self, callsite: &str, root: Option<RootContext<'_>>) -> SpanPlan;
  /// Check workflow interest before evaluating fields or creating a standalone trace.
  fn unparented_span(&self, _: &str, _: &str, _: Option<&str>) -> UnparentedSpan {
    UnparentedSpan::Skip
  }

  /// Whether marked roots retain bounded context for policies installed after they open.
  fn retains_root_context(&self) -> bool {
    false
  }
  fn span_closed(&self, _: &Fields, _: &Fields) {}
  /// Evaluate a structured event with one current policy snapshot. Scope lookup and field
  /// collection are lazy; neither is needed for an event with no hooks or capture triggers.
  fn event(
    &self,
    name: &str,
    _: &mut dyn FnMut() -> Fields,
    _: &mut dyn FnMut() -> Option<Arc<dyn Scope>>,
  ) -> EventOutput {
    self.event_output(name)
  }
  /// Resolve event output without evaluating workflow actions again for the console layer.
  fn event_output(&self, _: &str) -> EventOutput {
    EventOutput::Forward
  }
  /// Identity of a runtime that can outlive a single provider or layer configuration.
  fn lifecycle_id(&self) -> Option<*const ()> {
    None
  }
  fn shutdown(&self) {}
}

/// Admission and retention for a single local capture scope.
pub trait Scope: Send + Sync {
  fn root_updated(&self);
  fn captures_children(&self) -> bool;
  fn can_release_on(&self, name: &str) -> bool;
  fn event_scope(
    &self,
    name: &str,
    fields: &Fields,
    release: bool,
    observe: bool,
  ) -> Option<Arc<Fields>>;
  fn complete(
    &self,
    span: SpanData,
    root: bool,
    downstream: Arc<dyn SpanProcessor>,
    observed: Option<(Fields, Fields)>,
  );
}

#[derive(Clone)]
pub(crate) struct ManagedSpan {
  pub(crate) scope: Option<Arc<dyn Scope>>,
  pub(crate) root: bool,
  pub(crate) recording: bool,
}

impl Debug for ManagedSpan {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
    formatter
      .debug_struct("ManagedSpan")
      .field("root", &self.root)
      .field("recording", &self.recording)
      .finish_non_exhaustive()
  }
}

impl ManagedSpan {
  pub(crate) fn allows_child(&self) -> bool {
    self.recording
      && self
        .scope
        .as_ref()
        .is_some_and(|scope| scope.captures_children())
  }
}

pub type ObservationFields = (Fields, Fields);

/// Selects a completed span before export, without buffering or releasing its inherited scope.
pub trait CloseFilter: Send + Sync {
  /// The inherited scope, if any, can supply context for close observations.
  fn keep(
    &self,
    span: &SpanData,
    observed: Option<ObservationFields>,
    scope: Option<&dyn Scope>,
  ) -> bool;
}

pub(crate) enum CloseAction {
  Buffer {
    scope: Arc<dyn Scope>,
    root: bool,
  },
  Filter {
    filter: Arc<dyn CloseFilter>,
    scope: Option<Arc<dyn Scope>>,
  },
}

type ClosingSpan = (ExportControl, CloseAction, Option<ObservationFields>);
type CompletedSpan = (CloseAction, Option<ObservationFields>);

thread_local! {
  static CLOSING_SPAN: RefCell<Option<ClosingSpan>> = const { RefCell::new(None) };
}

/// The tracing bridge ends its SDK span synchronously in `on_close`. Match the owning processor
/// and consume the slot before calling policy so nested logging cannot acquire this scope.
pub(crate) struct ClosingGuard {
  previous: Option<ClosingSpan>,
  thread: PhantomData<Rc<()>>,
}

impl ClosingGuard {
  pub(crate) fn enter(
    control: &ExportControl,
    action: CloseAction,
    observed: &mut Option<ObservationFields>,
  ) -> Self {
    Self {
      previous: CLOSING_SPAN
        .with(|slot| slot.replace(Some((control.clone(), action, observed.take())))),
      thread: PhantomData,
    }
  }

  /// Temporarily hide a pending close while SDK span creation runs its callbacks.
  pub(crate) fn suspend() -> Option<Self> {
    let previous = CLOSING_SPAN.with(|slot| slot.borrow_mut().take())?;
    Some(Self {
      previous: Some(previous),
      thread: PhantomData,
    })
  }

  pub(crate) fn finish(self) -> Option<ObservationFields> {
    // No processor consumed this close (for example, when the SDK span was not recording).
    let observed = CLOSING_SPAN.with(|slot| slot.borrow_mut().as_mut()?.2.take());
    drop(self);
    observed
  }
}

impl Drop for ClosingGuard {
  fn drop(&mut self) {
    CLOSING_SPAN.with(|slot| slot.replace(self.previous.take()));
  }
}

pub(crate) fn take_closing_span(control: &ExportControl) -> Option<CompletedSpan> {
  CLOSING_SPAN.with(|slot| {
    let mut slot = slot.borrow_mut();
    let (owner, ..) = slot.as_ref()?;
    if !owner.same_provider(control) {
      return None;
    }
    slot.take().map(|(_, action, observed)| (action, observed))
  })
}
