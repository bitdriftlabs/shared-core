// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

pub mod platform;

impl platform::Platform {
  /// The canonical platform label used in server metadata.
  #[must_use]
  pub const fn label(self) -> Option<&'static str> {
    match self {
      Self::ANDROID => Some("android"),
      Self::APPLE => Some("apple"),
      Self::WEB => Some("web"),
      Self::PLATFORM_UNSPECIFIED => None,
    }
  }

  #[must_use]
  pub fn from_label(label: &str) -> Option<Self> {
    match label {
      "android" => Some(Self::ANDROID),
      "apple" => Some(Self::APPLE),
      "web" => Some(Self::WEB),
      _ => None,
    }
  }
}
