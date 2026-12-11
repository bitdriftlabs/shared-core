// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use anyhow::bail;
use bd_proto::protos::logging::payload::Data;
use bd_proto::protos::logging::payload::data::Data_type;
use bd_proto::protos::workflow::workflow_command::DeviceCommandArgumentDefinition;
use bd_proto::protos::workflow::workflow_command::device_command_argument_definition::Type;
use std::collections::HashMap;
use std::hash::BuildHasher;

#[cfg(test)]
#[path = "command_arguments_test.rs"]
mod tests;

pub fn validate_argument_default(
  definition: &DeviceCommandArgumentDefinition,
  command_key: &str,
) -> anyhow::Result<()> {
  if let Some(value) = definition.default_value.as_ref() {
    validate_value(definition, command_key, value, "default for argument")?;
    if matches!(
      value.data_type,
      Some(Data_type::MapData(_) | Data_type::ArrayData(_))
    ) {
      bail!(
        "default for argument {} for command {command_key} must be scalar",
        definition.name
      );
    }
  }
  Ok(())
}

pub fn validate_command_arguments<S: BuildHasher>(
  definitions: &[DeviceCommandArgumentDefinition],
  command_key: &str,
  arguments: &HashMap<String, Data, S>,
) -> anyhow::Result<()> {
  for definition in definitions {
    validate_argument_default(definition, command_key)?;
    let Some(value) = arguments
      .get(&definition.name)
      .or(definition.default_value.as_ref())
    else {
      if definition.optional {
        continue;
      }
      bail!(
        "missing required argument {} for command {}",
        definition.name,
        command_key
      );
    };
    validate_value(definition, command_key, value, "argument")?;
  }
  for name in arguments.keys() {
    if !definitions
      .iter()
      .any(|definition| definition.name == *name)
    {
      bail!("unknown argument {name} for command {command_key}");
    }
  }
  Ok(())
}

pub fn resolve_command_arguments<S: BuildHasher>(
  definitions: &[DeviceCommandArgumentDefinition],
  command_key: &str,
  arguments: &HashMap<String, Data, S>,
) -> anyhow::Result<HashMap<String, Data>> {
  validate_command_arguments(definitions, command_key, arguments)?;
  let mut resolved = arguments
    .iter()
    .map(|(key, value)| (key.clone(), value.clone()))
    .collect::<HashMap<_, _>>();
  for definition in definitions {
    if let Some(value) = definition.default_value.as_ref() {
      resolved
        .entry(definition.name.clone())
        .or_insert_with(|| value.clone());
    }
  }
  Ok(resolved)
}

fn validate_value(
  definition: &DeviceCommandArgumentDefinition,
  command_key: &str,
  value: &Data,
  source: &str,
) -> anyhow::Result<()> {
  let expected = definition.type_.enum_value_or_default();
  if matches!(
    (expected, value.data_type.as_ref()),
    (Type::STRING, Some(Data_type::StringData(_)))
      | (Type::BINARY, Some(Data_type::BinaryData(_)))
      | (Type::UINT64, Some(Data_type::IntData(_)))
      | (Type::DOUBLE, Some(Data_type::DoubleData(_)))
      | (Type::INT64, Some(Data_type::SintData(_)))
      | (Type::BOOL, Some(Data_type::BoolData(_)))
      | (Type::ANY, Some(_))
  ) {
    return Ok(());
  }
  let received = match value.data_type.as_ref() {
    Some(Data_type::StringData(_)) => "STRING",
    Some(Data_type::BinaryData(_)) => "BINARY",
    Some(Data_type::IntData(_)) => "UINT64",
    Some(Data_type::DoubleData(_)) => "DOUBLE",
    Some(Data_type::SintData(_)) => "INT64",
    Some(Data_type::BoolData(_)) => "BOOL",
    Some(Data_type::MapData(_)) => "MAP",
    Some(Data_type::ArrayData(_)) => "ARRAY",
    None => "UNSET",
  };
  bail!(
    "{source} {} for command {} expects {expected:?}, got {received}",
    definition.name,
    command_key
  )
}
