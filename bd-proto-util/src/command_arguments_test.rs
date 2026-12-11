// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::{Data, Data_type, DeviceCommandArgumentDefinition, Type, validate_command_arguments};
use bd_proto::protos::logging::payload::{ArrayData, MapData};
use std::collections::HashMap;

#[test]
fn any_argument_accepts_explicit_composite_values_but_not_composite_defaults() {
  for data_type in [
    Data_type::MapData(MapData::default()),
    Data_type::ArrayData(ArrayData::default()),
  ] {
    let value = Data {
      data_type: Some(data_type),
      ..Default::default()
    };
    let mut definition = DeviceCommandArgumentDefinition {
      name: "value".into(),
      type_: Type::ANY.into(),
      ..Default::default()
    };
    let arguments = HashMap::from([("value".into(), value.clone())]);
    assert!(
      validate_command_arguments(std::slice::from_ref(&definition), "test", &arguments).is_ok()
    );
    definition.default_value = Some(value).into();
    assert!(
      validate_command_arguments(&[definition], "test", &HashMap::<String, Data>::new()).is_err()
    );
  }
}
