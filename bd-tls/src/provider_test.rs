// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::crypto_provider;
use rustls::crypto::CryptoProvider;
use std::sync::Arc;

#[test]
fn uses_the_process_provider() {
  let provider = crypto_provider().unwrap();
  assert!(Arc::ptr_eq(
    &provider,
    CryptoProvider::get_default().unwrap()
  ));
  assert!(Arc::ptr_eq(&provider, &crypto_provider().unwrap()));
}
