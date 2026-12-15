// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use std::collections::HashMap;
use std::sync::Arc;

pub struct Metadata {
  pub app_id: Option<String>,
  pub app_version: Option<String>,
  pub app_version_code: String,
  pub platform: bd_api::Platform,
  pub device: Arc<bd_logger::Device>,
  pub os_version: Option<String>,
  pub manufacturer: Option<String>,
  pub model: String,
}

impl bd_api::Metadata for Metadata {
  fn sdk_version(&self) -> &'static str {
    "1.0.0"
  }

  fn platform(&self) -> &bd_api::Platform {
    &self.platform
  }

  fn os(&self) -> String {
    match self.platform {
      bd_api::Platform::Apple => "ios",
      bd_api::Platform::Android => "android",
      bd_api::Platform::Web => "",
    }
    .into()
  }

  fn device_id(&self) -> String {
    self.device.id()
  }

  fn collect_inner(&self) -> std::collections::HashMap<String, String> {
    let mut metadata_map = HashMap::new();

    if let Some(app_id) = self.app_id.as_ref() {
      metadata_map.insert("app_id".to_string(), app_id.clone());
    }

    if let Some(app_version) = self.app_version.as_ref() {
      metadata_map.insert("app_version".to_string(), app_version.clone());
    }

    if let Some(os_version) = self.os_version.as_ref() {
      metadata_map.insert("os_version".to_string(), os_version.clone());
    }

    if self.platform == bd_api::Platform::Android
      && let Some(manufacturer) = self.manufacturer.as_ref()
    {
      metadata_map.insert("_manufacturer".to_string(), manufacturer.clone());
    }

    metadata_map.insert("model".to_string(), self.model.clone());

    metadata_map
  }

  fn command_artifact_metadata(&self) -> HashMap<String, String> {
    let mut identity = self.collect_inner();
    identity.retain(|key, _| matches!(key.as_str(), "app_id" | "app_version"));
    identity.insert("platform".to_string(), self.platform.as_str().to_string());
    let build_key = match self.platform {
      bd_api::Platform::Android => "_app_version_code",
      bd_api::Platform::Apple => "_build_number",
      bd_api::Platform::Web => return identity,
    };
    identity.insert(build_key.to_string(), self.app_version_code.clone());
    identity
  }
}
