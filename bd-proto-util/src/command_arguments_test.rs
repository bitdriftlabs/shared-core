// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::{WellKnownCommandType, builtin_command_arguments};
use bd_proto::protos::workflow::workflow_command::exts::well_known_command_options;
use protobuf::{Enum, EnumFull};

#[test]
fn builtin_argument_catalog_matches_proto() {
  for command in WellKnownCommandType::VALUES {
    if *command == WellKnownCommandType::TYPE_UNSPECIFIED {
      continue;
    }
    let descriptor = command.descriptor();
    let options = well_known_command_options
      .get(descriptor.proto().options.as_ref().unwrap())
      .unwrap();
    let (resolved, arguments) = builtin_command_arguments(&options.key).unwrap();
    assert_eq!(resolved, *command);
    assert_eq!(arguments.len(), options.argument_definitions.len());
    for (actual, expected) in arguments.iter().zip(options.argument_definitions) {
      assert_eq!(actual.name, expected.name);
      assert_eq!(actual.type_, expected.type_);
      assert_eq!(actual.optional, expected.optional);
      assert_eq!(actual.default_value, expected.default_value);
    }
  }
  assert!(builtin_command_arguments("not_a_builtin").is_none());
}
