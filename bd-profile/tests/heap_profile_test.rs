// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use axum::body::{Body, to_bytes};
use axum::extract::ConnectInfo;
use axum::http::{Request, StatusCode, header};
use flate2::read::GzDecoder;
use jemalloc_pprof::PROF_CTL;
use std::hint::black_box;
use std::io::Read;
use std::net::SocketAddr;
use tikv_jemallocator::Jemalloc;
use tower::ServiceExt;

#[global_allocator]
static ALLOCATOR: Jemalloc = Jemalloc;

// SAFETY: This test executable supplies jemalloc's weak configuration symbol as a pointer to
// a static NUL-terminated byte string. jemalloc reads it before its first allocation.
#[unsafe(export_name = "_rjem_malloc_conf")]
static MALLOC_CONF: &[u8; 28] = b"prof:true,lg_prof_sample:16\0";

#[tokio::test]
async fn heap_profile_download_and_conflict() {
  let profiler = PROF_CTL
    .as_ref()
    .expect("this test must run with jemalloc profiling enabled");
  let live_allocation = vec![0_u8; 4 * 1024 * 1024];
  let router = bd_profile::new_router();
  let request = || {
    Request::get("/pprof/heap")
      .extension(ConnectInfo("127.0.0.1:8080".parse::<SocketAddr>().unwrap()))
      .body(Body::empty())
      .unwrap()
  };

  let guard = profiler.try_lock().unwrap();
  let response = router.clone().oneshot(request()).await.unwrap();
  assert_eq!(response.status(), StatusCode::CONFLICT);
  drop(guard);

  let response = router.oneshot(request()).await.unwrap();
  black_box(&live_allocation);
  assert_eq!(response.status(), StatusCode::OK);
  assert_eq!(
    response.headers()[header::CONTENT_TYPE],
    "application/octet-stream"
  );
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
