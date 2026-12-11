// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

// Generated from workflow_command.proto by make protos. Do not edit.

use super::{BuiltinArgument, Type, WellKnownCommandType};

pub(super) fn lookup(key: &str) -> Option<(WellKnownCommandType, &'static [BuiltinArgument])> {
  Some(match key {
    "dump_device_buffer" => (WellKnownCommandType::DUMP_DEVICE_BUFFER, &[]),
    "take_screenshot" => (WellKnownCommandType::TAKE_SCREENSHOT, &[]),
    "stack_sampling_trace" => (WellKnownCommandType::STACK_SAMPLING_TRACE, &[
      BuiltinArgument { name: "duration_ms", type_: Type::INT64, optional: false, default: Some(&[40, 184, 23]) },
      BuiltinArgument { name: "frequency_hz", type_: Type::INT64, optional: false, default: Some(&[40, 100]) },
      BuiltinArgument { name: "buffer_size_kb", type_: Type::INT64, optional: false, default: Some(&[40, 128, 16]) },
    ]),
    "user_settings_remove" => (WellKnownCommandType::USER_SETTINGS_REMOVE, &[
      BuiltinArgument { name: "key", type_: Type::STRING, optional: false, default: None },
      BuiltinArgument { name: "file_name", type_: Type::STRING, optional: true, default: None },
      BuiltinArgument { name: "suite_name", type_: Type::STRING, optional: true, default: None },
    ]),
    "user_settings_set" => (WellKnownCommandType::USER_SETTINGS_SET, &[
      BuiltinArgument { name: "key", type_: Type::STRING, optional: false, default: None },
      BuiltinArgument { name: "value", type_: Type::ANY, optional: false, default: None },
      BuiltinArgument { name: "file_name", type_: Type::STRING, optional: true, default: None },
      BuiltinArgument { name: "suite_name", type_: Type::STRING, optional: true, default: None },
    ]),
    "user_settings_get" => (WellKnownCommandType::USER_SETTINGS_GET, &[
      BuiltinArgument { name: "key", type_: Type::STRING, optional: false, default: None },
      BuiltinArgument { name: "file_name", type_: Type::STRING, optional: true, default: None },
      BuiltinArgument { name: "suite_name", type_: Type::STRING, optional: true, default: None },
    ]),
    "user_settings_clear" => (WellKnownCommandType::USER_SETTINGS_CLEAR, &[
      BuiltinArgument { name: "file_name", type_: Type::STRING, optional: true, default: None },
      BuiltinArgument { name: "suite_name", type_: Type::STRING, optional: true, default: None },
    ]),
    "file_list" => (WellKnownCommandType::FILE_LIST, &[
      BuiltinArgument { name: "path", type_: Type::STRING, optional: true, default: None },
    ]),
    "file_size" => (WellKnownCommandType::FILE_SIZE, &[
      BuiltinArgument { name: "path", type_: Type::STRING, optional: true, default: None },
    ]),
    "file_clear" => (WellKnownCommandType::FILE_CLEAR, &[]),
    "file_delete" => (WellKnownCommandType::FILE_DELETE, &[
      BuiltinArgument { name: "path", type_: Type::STRING, optional: false, default: None },
      BuiltinArgument { name: "recursive", type_: Type::BOOL, optional: true, default: None },
    ]),
    "memory_dump" => (WellKnownCommandType::MEMORY_DUMP, &[
      BuiltinArgument { name: "include_heap", type_: Type::BOOL, optional: false, default: Some(&[48, 1]) },
    ]),
    "heap_profile_trace" => (WellKnownCommandType::HEAP_PROFILE_TRACE, &[
      BuiltinArgument { name: "duration_ms", type_: Type::INT64, optional: false, default: Some(&[40, 136, 39]) },
      BuiltinArgument { name: "buffer_size_kb", type_: Type::INT64, optional: false, default: Some(&[40, 128, 64]) },
      BuiltinArgument { name: "sampling_interval_bytes", type_: Type::INT64, optional: false, default: Some(&[40, 128, 128, 4]) },
      BuiltinArgument { name: "track_java_allocations", type_: Type::BOOL, optional: false, default: Some(&[48, 1]) },
    ]),
    "system_trace" => (WellKnownCommandType::SYSTEM_TRACE, &[
      BuiltinArgument { name: "duration_ms", type_: Type::INT64, optional: false, default: Some(&[40, 136, 39]) },
    ]),
    _ => return None,
  })
}
