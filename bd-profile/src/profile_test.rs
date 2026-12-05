// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::heap_profile;
use axum::extract::ConnectInfo;
use axum::http::StatusCode;

#[tokio::test]
async fn heap_profile_requires_a_loopback_peer() {
  let response = heap_profile(ConnectInfo("192.0.2.1:8080".parse().unwrap())).await;
  assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn heap_profile_is_unavailable_without_profiling() {
  let peer = ConnectInfo("127.0.0.1:8080".parse().unwrap());
  assert_eq!(
    heap_profile(peer).await.status(),
    StatusCode::SERVICE_UNAVAILABLE
  );
}
