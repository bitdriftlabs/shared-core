// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

//! On-disk names shared by the crash monitor and the platform report writers and startup sweeps.

pub const REPORTS_DIRECTORY: &str = "reports";
pub const NEW_DIRECTORY: &str = "new";
pub const WATCHER_DIRECTORY: &str = "watcher";
pub const CURRENT_SESSION_DIRECTORY: &str = "current_session";
pub const PREVIOUS_SESSION_DIRECTORY: &str = "previous_session";
pub const STAGING_SUFFIX: &str = ".bitdrift-partial";
