// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use bd_proto::protos::workflow::workflow_command::exts::well_known_command_options;
use protobuf::Message;
use protobuf::reflect::EnumDescriptor;
use protobuf_codegen::{Customize, CustomizeCallback};
use std::fmt::Write;

pub struct Generate;

impl CustomizeCallback for Generate {
  fn enumeration(&self, descriptor: &EnumDescriptor) -> Customize {
    if descriptor.full_name() == "bitdrift_public.protobuf.workflow.v1.WellKnownCommandType" {
      generate_catalog(descriptor);
    }
    Customize::default()
  }
}

fn generate_catalog(descriptor: &EnumDescriptor) {
  let mut output = String::from(
    r"// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

// Generated from workflow_command.proto by make protos. Do not edit.

use super::{BuiltinArgument, Type, WellKnownCommandType};

pub(super) fn lookup(key: &str) -> Option<(WellKnownCommandType, &'static [BuiltinArgument])> {
  Some(match key {
",
  );
  for value in descriptor.values().filter(|value| value.value() != 0) {
    let name = value.name();
    let options = value
      .proto()
      .options
      .as_ref()
      .and_then(|options| well_known_command_options.get(options))
      .unwrap_or_else(|| panic!("{name} has no built-in command options"));
    let key = options.key;
    if options.argument_definitions.is_empty() {
      writeln!(
        output,
        "    {key:?} => (WellKnownCommandType::{name}, &[]),"
      )
      .unwrap();
      continue;
    }
    writeln!(output, "    {key:?} => (WellKnownCommandType::{name}, &[").unwrap();
    for argument in options.argument_definitions {
      let name = argument.name;
      let type_ = argument.type_.enum_value().unwrap();
      let optional = argument.optional;
      let default = argument.default_value.as_ref().map_or_else(
        || "None".to_owned(),
        |value| format!("Some(&{:?})", value.write_to_bytes().unwrap()),
      );
      writeln!(
        output,
        "      BuiltinArgument {{ name: {name:?}, type_: Type::{type_:?}, optional: {optional}, \
         default: {default} }},"
      )
      .unwrap();
    }
    output.push_str("    ]),\n");
  }
  output.push_str("    _ => return None,\n  })\n}\n");
  std::fs::write(
    "../bd-proto-util/src/builtin_command_arguments_generated.rs",
    output,
  )
  .unwrap();
}
