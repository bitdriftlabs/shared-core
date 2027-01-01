// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use crate::metric::{CounterType, ParseError};
use crate::protos::metrics::exponential_histogram_data_point::Buckets;
use crate::protos::metrics::{DataPointFlags, Exemplar, ExponentialHistogramDataPoint};

/// Cap dense work before allocating or expanding gaps in a destination OTLP point.
const MAX_DENSE_BUCKETS: usize = 16_384;

/// Per-point budget for the proxy model, not an OTLP or Prometheus protocol limit.
pub const MAX_EXPONENTIAL_BUCKETS: usize = 4096;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HistogramResetHint {
  #[default]
  Unknown,
  Reset,
  NoReset,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExponentialBucket {
  pub index: i32,
  pub count: u64,
}

/// Sparse, sorted, nonzero bucket populations using OTLP's lower-bound index on both signs.
/// Prometheus instead indexes by the upper boundary: its index is one greater for the same bin.
/// See <https://opentelemetry.io/docs/specs/otel/metrics/data-model/#exponentialhistogram> and
/// <https://opentelemetry.io/docs/specs/otel/compatibility/prometheus_and_openmetrics/#exponential-histograms>.
#[derive(Clone, Debug, PartialEq)]
pub struct ExponentialHistogramData {
  pub scale: i32,
  pub positive: Vec<ExponentialBucket>,
  pub negative: Vec<ExponentialBucket>,
  pub count: u64,
  pub zero_count: u64,
  pub zero_threshold: f64,
  pub sum: Option<f64>,
  pub min: Option<f64>,
  pub max: Option<f64>,
  // Keep this next to the population so legacy Metric::timestamp remains seconds.
  pub time_unix_nano: u64,
  pub start_time_unix_nano: Option<u64>,
  pub temporality: CounterType,
  pub stale: bool,
  pub reset_hint: HistogramResetHint,
  pub exemplars: Vec<Exemplar>,
}

impl ExponentialHistogramData {
  pub fn from_otlp(
    point: ExponentialHistogramDataPoint,
    temporality: CounterType,
  ) -> Result<Self, ParseError> {
    let stale = point.flags & DataPointFlags::DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK as u32 != 0;
    let decode_side = |buckets: Option<Buckets>| -> Result<Vec<ExponentialBucket>, ParseError> {
      let Some(buckets) = buckets else {
        return Ok(Vec::new());
      };
      let len = buckets.bucket_counts.len();
      if len > MAX_DENSE_BUCKETS {
        return Err(ParseError::TooLarge);
      }
      if len != 0 {
        // Check the span even when its last bucket happens to be empty.
        buckets
          .offset
          .checked_add(i32::try_from(len - 1).unwrap())
          .ok_or(ParseError::InvalidValue)?;
      }
      buckets
        .bucket_counts
        .into_iter()
        .enumerate()
        .filter(|&(_, count)| count != 0)
        .map(|(offset, count)| {
          let index = buckets
            .offset
            .checked_add(i32::try_from(offset).unwrap())
            .ok_or(ParseError::InvalidValue)?;
          Ok(ExponentialBucket { index, count })
        })
        .collect()
    };
    let histogram = Self {
      scale: point.scale,
      positive: if stale {
        Vec::new()
      } else {
        decode_side(point.positive.into_option())?
      },
      negative: if stale {
        Vec::new()
      } else {
        decode_side(point.negative.into_option())?
      },
      count: if stale { 0 } else { point.count },
      zero_count: if stale { 0 } else { point.zero_count },
      zero_threshold: if stale { 0.0 } else { point.zero_threshold },
      sum: if stale { None } else { point.sum },
      min: if stale { None } else { point.min },
      max: if stale { None } else { point.max },
      time_unix_nano: point.time_unix_nano,
      start_time_unix_nano: (point.start_time_unix_nano != 0).then_some(point.start_time_unix_nano),
      temporality,
      stale,
      reset_hint: HistogramResetHint::Unknown,
      exemplars: if stale { Vec::new() } else { point.exemplars },
    };
    histogram.validate()?;
    if histogram.count != histogram.bucket_population()? {
      return Err(ParseError::InvalidValue);
    }
    Ok(histogram)
  }

  pub fn to_otlp(&self) -> Result<ExponentialHistogramDataPoint, ParseError> {
    self.validate()?;
    let encode_side = |buckets: &[ExponentialBucket]| -> Result<Option<Buckets>, ParseError> {
      let Some((first, last)) = buckets.first().zip(buckets.last()) else {
        return Ok(None);
      };
      let len = usize::try_from(i64::from(last.index) - i64::from(first.index) + 1)
        .map_err(|_| ParseError::TooLarge)?;
      if len > MAX_DENSE_BUCKETS {
        return Err(ParseError::TooLarge);
      }
      let mut bucket_counts = vec![0; len];
      for bucket in buckets {
        bucket_counts[usize::try_from(i64::from(bucket.index) - i64::from(first.index)).unwrap()] =
          bucket.count;
      }
      Ok(Some(Buckets {
        offset: first.index,
        bucket_counts,
        ..Default::default()
      }))
    };
    let mut point = ExponentialHistogramDataPoint {
      time_unix_nano: self.time_unix_nano,
      start_time_unix_nano: self.start_time_unix_nano.unwrap_or_default(),
      scale: self.scale,
      ..Default::default()
    };
    if self.stale {
      point.flags = DataPointFlags::DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK as u32;
      return Ok(point);
    }
    // Prometheus reserves a bucket for ±Inf after the last finite bucket. OTLP cannot represent
    // that bucket, and it has no separate population for NaN observations. Recompute Count
    // from encodable buckets, preserving a non-finite Prometheus Sum per the compatibility spec:
    // https://opentelemetry.io/docs/specs/otel/compatibility/prometheus_and_openmetrics/#native-histograms
    let finite_side = |buckets: &[ExponentialBucket]| -> usize {
      if (-4 ..= 8).contains(&self.scale) {
        let overflow = if self.scale < 0 {
          1024 >> -self.scale
        } else {
          1024 << self.scale
        };
        buckets.partition_point(|bucket| bucket.index < overflow)
      } else {
        buckets.len()
      }
    };
    let positive = &self.positive[.. finite_side(&self.positive)];
    let negative = &self.negative[.. finite_side(&self.negative)];
    point.count = positive
      .iter()
      .chain(negative)
      .fold(self.zero_count, |count, bucket| count + bucket.count);
    point.zero_count = self.zero_count;
    point.zero_threshold = self.zero_threshold;
    point.sum = self.sum;
    point.min = self.min;
    point.max = self.max;
    point.positive = encode_side(positive)?.into();
    point.negative = encode_side(negative)?.into();
    point.exemplars.clone_from(&self.exemplars);
    Ok(point)
  }

  pub fn validate(&self) -> Result<(), ParseError> {
    if self
      .start_time_unix_nano
      .is_some_and(|start| start > self.time_unix_nano)
    {
      return Err(ParseError::InvalidTimestamp);
    }
    if !self.zero_threshold.is_finite()
      || self.zero_threshold < 0.0
      || self.positive.len() + self.negative.len() > MAX_EXPONENTIAL_BUCKETS
      || self.exemplars.len() > 128
    {
      return Err(ParseError::InvalidValue);
    }
    if self.stale {
      // Wire staleness ignores the numeric payload; adapters canonicalize it before validation.
      return if self.count == 0
        && self.zero_count == 0
        && self.positive.is_empty()
        && self.negative.is_empty()
      {
        Ok(())
      } else {
        Err(ParseError::InvalidValue)
      };
    }
    let count = self.bucket_population()?;
    // Prometheus counts NaN observations in Count but not in any bucket. OTLP ingress requires
    // exact equality; when converting Prometheus to OTLP the adapter recomputes Count.
    if count != self.count && !(count < self.count && self.sum.is_some_and(f64::is_nan)) {
      return Err(ParseError::InvalidValue);
    }
    Ok(())
  }

  pub fn bucket_population(&self) -> Result<u64, ParseError> {
    let mut count = self.zero_count;
    for side in [&self.positive, &self.negative] {
      if side.windows(2).any(|pair| pair[0].index >= pair[1].index) {
        return Err(ParseError::InvalidValue);
      }
      for bucket in side {
        if bucket.count == 0 {
          return Err(ParseError::InvalidValue);
        }
        count = count
          .checked_add(bucket.count)
          .ok_or(ParseError::InvalidValue)?;
      }
    }
    Ok(count)
  }
}
