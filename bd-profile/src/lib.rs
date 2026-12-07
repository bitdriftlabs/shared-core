// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#[cfg(test)]
#[path = "./profile_test.rs"]
mod tests;

use axum::Router;
use axum::extract::{ConnectInfo, Query};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use jemalloc_pprof::PROF_CTL;
use std::collections::HashMap;
use std::ffi::CString;
use std::net::SocketAddr;
use tokio::task::spawn_blocking;

fn result_to_string(result: tikv_jemalloc_ctl::Result<()>) -> String {
  result.map_or_else(|e| format!("error: {e}"), |()| "OK".to_string())
}

async fn profile_enable() -> String {
  unsafe { result_to_string(tikv_jemalloc_ctl::raw::write(b"prof.active\0", true)) }
}

async fn profile_disable() -> String {
  unsafe { result_to_string(tikv_jemalloc_ctl::raw::write(b"prof.active\0", false)) }
}

async fn profile_dump(Query(mut params): Query<HashMap<String, String>>) -> String {
  let output_file = params
    .remove("file")
    .unwrap_or_else(|| "/tmp/profile.heap".to_string());
  let output_file = CString::new(output_file).unwrap();

  unsafe {
    result_to_string(tikv_jemalloc_ctl::raw::write_str(
      b"prof.dump\0",
      std::mem::transmute::<&[u8], &[u8]>(output_file.as_bytes_with_nul()),
    ))
  }
}

// Port-forward connects from loopback. Use the socket peer rather than forwarded client headers.
async fn heap_profile(ConnectInfo(peer): ConnectInfo<SocketAddr>) -> Response {
  if !peer.ip().to_canonical().is_loopback() {
    return StatusCode::FORBIDDEN.into_response();
  }

  let profile = match spawn_blocking(capture_heap_profile).await {
    Ok(Ok(profile)) => profile,
    Ok(Err(error)) => return error.into_response(),
    Err(error) => {
      log::warn!("jemalloc heap profile task failed: {error}");
      return (
        StatusCode::INTERNAL_SERVER_ERROR,
        "heap profile capture failed",
      )
        .into_response();
    },
  };

  (
    [
      (header::CONTENT_TYPE, "application/octet-stream"),
      (
        header::CONTENT_DISPOSITION,
        "attachment; filename=\"heap.pb.gz\"",
      ),
      (header::CACHE_CONTROL, "no-store"),
    ],
    profile,
  )
    .into_response()
}

//
// ClearSymbolCache
//

struct ClearSymbolCache;

impl Drop for ClearSymbolCache {
  fn drop(&mut self) {
    backtrace::clear_symbol_cache();
  }
}

fn capture_heap_profile() -> Result<Vec<u8>, (StatusCode, &'static str)> {
  // SAFETY: jemalloc exposes config.prof as a read-only bool, even in builds without profiling.
  let supports_profiling =
    unsafe { tikv_jemalloc_ctl::raw::read(b"config.prof\0") }.unwrap_or(false);
  if !supports_profiling {
    // PROF_CTL reads opt.prof with unwrap(), but that key exists only in profiling builds.
    return Err((
      StatusCode::SERVICE_UNAVAILABLE,
      "jemalloc was built without profiling support",
    ));
  }
  let profiler = PROF_CTL.as_ref().ok_or((
    StatusCode::SERVICE_UNAVAILABLE,
    "jemalloc profiling was not enabled at startup",
  ))?;
  // Try the library's capture lock on the blocking worker, without waiting or holding an async
  // task open across file I/O. Disconnecting does not interrupt or unlock an in-progress capture.
  let mut profiler = profiler.try_lock().map_err(|_| {
    (
      StatusCode::CONFLICT,
      "a heap profile capture is in progress",
    )
  })?;
  // The profile embeds its symbols. Drop the DWARF cache on the blocking worker, even on failure,
  // before releasing the capture lock and allowing another dump to start.
  let _symbol_cache = ClearSymbolCache;
  // Only take a snapshot: the existing mallctl controls own sampling and do not reset it.
  profiler.dump_pprof().map_err(|error| {
    log::warn!("could not capture jemalloc heap profile: {error:#}");
    (
      StatusCode::INTERNAL_SERVER_ERROR,
      "heap profile capture failed",
    )
  })
}

pub fn new_router() -> Router {
  Router::new()
    .route("/profile_enable", post(profile_enable))
    .route("/profile_disable", post(profile_disable))
    .route("/profile_dump", post(profile_dump))
    .route("/pprof/heap", get(heap_profile))
}
