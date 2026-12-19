// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

#[cfg(all(test, any(feature = "aws-lc-rs", feature = "ring")))]
#[path = "./provider_test.rs"]
mod tests;

use rustls::crypto::CryptoProvider;
#[cfg(feature = "aws-lc-rs")]
use rustls::crypto::aws_lc_rs;
#[cfg(all(not(feature = "aws-lc-rs"), feature = "ring"))]
use rustls::crypto::ring;
use std::sync::Arc;

/// Returns the process TLS provider, installing the feature-selected provider if needed.
/// When both providers are enabled, prefer AWS-LC.
#[must_use]
pub fn crypto_provider() -> Option<Arc<CryptoProvider>> {
  let provider = CryptoProvider::get_default().cloned();

  #[cfg(any(feature = "aws-lc-rs", feature = "ring"))]
  let provider = provider.or_else(|| {
    #[cfg(feature = "aws-lc-rs")]
    let fallback = aws_lc_rs::default_provider();
    #[cfg(all(not(feature = "aws-lc-rs"), feature = "ring"))]
    #[expect(
      deprecated,
      reason = "Rustls has no non-deprecated ring provider constructor"
    )]
    let fallback = ring::default_provider();

    // If another caller just installed a provider, use the one that won the race.
    let _ = fallback.install_default();
    CryptoProvider::get_default().cloned()
  });

  provider
}
