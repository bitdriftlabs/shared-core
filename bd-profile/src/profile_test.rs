// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::heap_profile;
use axum::body::to_bytes;
use axum::extract::ConnectInfo;
use axum::http::{StatusCode, header};
use flate2::read::GzDecoder;
use jemalloc_pprof::PROF_CTL;
use std::io::Read;

#[tokio::test]
async fn heap_profile_requires_a_loopback_peer() {
  let response = heap_profile(ConnectInfo("192.0.2.1:8080".parse().unwrap())).await;
  assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn heap_profile_download_and_conflict() {
  let peer = ConnectInfo("127.0.0.1:8080".parse().unwrap());
  let Some(profiler) = PROF_CTL.as_ref() else {
    assert_eq!(
      heap_profile(peer).await.status(),
      StatusCode::SERVICE_UNAVAILABLE
    );
    return;
  };

  let guard = profiler.try_lock().unwrap();
  assert_eq!(heap_profile(peer).await.status(), StatusCode::CONFLICT);
  drop(guard);

  let response = heap_profile(peer).await;
  assert_eq!(response.status(), StatusCode::OK);
  assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
  assert_eq!(
    response.headers()[header::CONTENT_DISPOSITION],
    "attachment; filename=\"heap.pb.gz\""
  );
  let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
  let mut decoded = Vec::new();
  GzDecoder::new(body.as_ref())
    .read_to_end(&mut decoded)
    .unwrap();
  assert!(
    decoded
      .windows(b"inuse_space".len())
      .any(|s| s == b"inuse_space")
  );
}
