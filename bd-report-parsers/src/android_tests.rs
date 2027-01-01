// shared-core - bitdrift's common client/server libraries
// Copyright Bitdrift, Inc. All rights reserved.
//
// Use of this source code is governed by a source available license that can be found in the
// LICENSE.polyform file or at:
// https://polyformproject.org/wp-content/uploads/2020/06/PolyForm-Shield-1.0.0.txt

use super::*;
use crate::make_tempfile;
use bd_proto::flatbuffers::report::bitdrift_public::fbs::issue_reporting::v_1::{
  AppMetricsArgs,
  DeviceMetricsArgs,
  Frame,
  FrameType,
  Report,
  Thread,
  Timestamp,
};
use flatbuffers::FlatBufferBuilder;
use nom_language::error::VerboseError;
use std::collections::HashMap;

/// Run a parser and either return the successful value or print a verbose
/// description of where the parser failed
///
/// ```
/// let (remainder, output) = run_parser!(parser_func, builder, id_collector, "some data");
/// ```
macro_rules! run_fbb_parser {
  ($parser:ident, $builder:ident, $ids:expr, $input:expr) => {
    match $parser::<VerboseError<_>>(&mut $builder, $ids, $input.clone()) {
      Ok(value) => value,
      Err(nom::Err::Error(e) | nom::Err::Failure(e)) => {
        panic!("failed to parse: {e:?}")
      },
      Err(e) => panic!("failed to parse: {e:#?}"),
    }
  };
}

macro_rules! run_parser {
  ($parser:ident, $input:expr) => {
    match $parser::<VerboseError<_>>($input.clone()) {
      Ok(value) => value,
      Err(nom::Err::Error(e) | nom::Err::Failure(e)) => {
        panic!("failed to parse: {e:?}")
      },
      Err(e) => panic!("failed to parse: {e:#?}"),
    }
  };
}

/// Coerce data from a builder into a `FlatBuffers` table representation
macro_rules! get_table {
  ($type:ident, $builder:ident, $offset:expr) => {{
    $builder.finish($offset, None);
    match flatbuffers::root::<$type<'_>>($builder.finished_data()) {
      Ok(root) => root,
      Err(e) => panic!("failed to parse: {e:#?}"),
    }
  }};
}

fn open_fixture(path: &str) -> std::fs::File {
  use std::path::PathBuf;

  let mut full_path = std::env::var_os("CARGO_MANIFEST_DIR")
    .map_or_else(|| PathBuf::from("."), PathBuf::from)
    .join("fixtures");
  full_path.push(path);
  assert!(
    full_path.exists(),
    "'{}' does not exist",
    full_path.display()
  );
  std::fs::File::open(full_path).unwrap()
}

fn build_thread<'a, 'fbb, E: ParseError<MemmapView<'a>>>(
  builder: &mut FlatBufferBuilder<'fbb>,
  images: &mut BTreeMap<BinaryImageKey, Option<String>>,
  input: MemmapView<'a>,
) -> IResult<MemmapView<'a>, v_1::ThreadArgs<'fbb>, E> {
  let mut stack_trace_offsets = HashMap::new();
  super::build_thread(builder, images, &mut stack_trace_offsets, input, true)
}

#[test]
fn native_frame_test() -> anyhow::Result<()> {
  let mut builder = FlatBufferBuilder::new();
  #[rustfmt::skip]
  let contents =  " native: #01 pc 000000000004c35c  /apex/com.android.runtime/lib64/bionic/libc.so (offset 254c000) (syscall+28)\n";
  let file = make_tempfile(contents.as_bytes())?;
  let mmap = unsafe { memmap2::Mmap::map(&file)? };
  let input = MemmapView::new(&mmap);

  let mut images = BTreeMap::new();
  let (remainder, table_offset) = run_fbb_parser!(build_frame, builder, &mut images, input);
  let frame = get_table!(Frame, builder, table_offset);
  assert_eq!("", remainder.to_string());
  assert_eq!(frame.frame_address() - 28, frame.symbol_address());

  assert_eq!(FrameType::AndroidNative, frame.type_());
  assert_eq!(0x4c35c, frame.frame_address());
  assert_eq!(1, images.len());
  assert_eq!(
    images.get(&(
      "/apex/com.android.runtime/lib64/bionic/libc.so".to_owned(),
      Some(0x254_c000)
    )),
    Some(None).as_ref(),
  );

  assert_eq!(Some("syscall"), frame.symbol_name());
  assert_eq!(
    Some("/apex/com.android.runtime/lib64/bionic/libc.so"),
    frame.image_id()
  );
  Ok(())
}

#[test]
fn mixed_thread_test() -> anyhow::Result<()> {
  let mut builder = FlatBufferBuilder::new();
  #[rustfmt::skip]
  let contents = "\"main\" prio=5 tid=1 Blocked
  | group=\"main\" sCount=1 ucsCount=0 flags=1 obj=0x721b0f98 self=0xb400007d136a27b0
  | sysTid=3994 nice=-10 cgrp=top-app sched=0/0 handle=0x7f053014f8
  | state=S schedstat=( 979645230 62026944 1016 ) utm=91 stm=6 core=0 HZ=100
  | stack=0x7ffccb0000-0x7ffccb2000 stackSize=8188KB
  | held mutexes=
  at io.bitdrift.capture.FatalIssueGenerator.startProcessing(FatalIssueGenerator.kt:106)
  - waiting to lock <0x0481d03d> (a java.lang.String) held by thread 4
  - locked <0x04e67032> (a java.lang.String)
  at io.bitdrift.capture.FatalIssueGenerator.forceDeadlockAnr$lambda$0(FatalIssueGenerator.kt:35)
  at io.bitdrift.capture.FatalIssueGenerator.$r8$lambda$YjCjxyD03AOHm33DeFU6AZAXKt4(unavailable:0)
  at io.bitdrift.capture.FatalIssueGenerator$$ExternalSyntheticLambda5.invoke(D8$$SyntheticClass:0)
  at io.bitdrift.capture.FatalIssueGenerator.callOnMainThread$lambda$7(FatalIssueGenerator.kt:111)
  at io.bitdrift.capture.FatalIssueGenerator.$r8$lambda$uoHBg73FD2NFaiD9hrM7qddDzCk(unavailable:0)
  at io.bitdrift.capture.FatalIssueGenerator$$ExternalSyntheticLambda4.run(D8$$SyntheticClass:0)
  at android.os.Handler.handleCallback(Handler.java:958)
  at android.os.Handler.dispatchMessage(Handler.java:99)
  at android.os.Looper.loopOnce(Looper.java:205)
  at android.os.Looper.loop(Looper.java:294)
  at android.app.ActivityThread.main(ActivityThread.java:8177)
  at java.lang.reflect.Method.invoke(Native method)
  at com.android.internal.os.RuntimeInit$MethodAndArgsCaller.run(RuntimeInit.java:552)
  at com.android.internal.os.ZygoteInit.main(ZygoteInit.java:971)

";

  let file = make_tempfile(contents.as_bytes())?;
  let mmap = unsafe { memmap2::Mmap::map(&file)? };
  let input = MemmapView::new(&mmap);

  let mut images = BTreeMap::new();
  let (_remainder, args) = run_fbb_parser!(build_thread, builder, &mut images, input);
  let table_offset = Thread::create(&mut builder, &args);
  let thread = get_table!(Thread, builder, table_offset);
  insta::assert_debug_snapshot!(thread);
  Ok(())
}

#[test]
fn android_thread_test() -> anyhow::Result<()> {
  let mut builder = FlatBufferBuilder::new();
  #[rustfmt::skip]
  let contents = "\"ADB-JDWP Connection Control Thread\" daemon prio=0 tid=7 WaitingInMainDebuggerLoop
  | group=\"system\" sCount=1 ucsCount=0 flags=1 obj=0x13040270 self=0xb400007453a03140
  | sysTid=18571 nice=-20 cgrp=top-app sched=0/0 handle=0x72c93ffcb0
  | state=S schedstat=( 1062749 127626 10 ) utm=0 stm=0 core=3 HZ=100
  | stack=0x72c9308000-0x72c930a000 stackSize=991KB
  | held mutexes=
  native: #00 pc 000000000009e698  /apex/com.android.runtime/lib64/bionic/libc.so (__ppoll+8) (BuildId: a87908b48b368e6282bcc9f34bcfc28c)
  native: #01 pc 000000000005bb10  /apex/com.android.runtime/lib64/bionic/libc.so (poll+92) (BuildId: a87908b48b368e6282bcc9f34bcfc28c)
  native: #02 pc 0000000000009dac  /apex/com.android.art/lib64/libadbconnection.so (adbconnection::AdbConnectionState::RunPollLoop(art::Thread*)+752) (BuildId: 45c8d53209d6d1f93b97abcc2d918d4d)
  native: #03 pc 000000000000840c  /apex/com.android.art/lib64/libadbconnection.so (adbconnection::CallbackFunction(void*)+1484) (BuildId: 45c8d53209d6d1f93b97abcc2d918d4d)
  native: #04 pc 00000000000b1910  /apex/com.android.runtime/lib64/bionic/libc.so (__pthread_start(void*)+264) (BuildId: a87908b48b368e6282bcc9f34bcfc28c)
  native: #05 pc 00000000000513f0  /apex/com.android.runtime/lib64/bionic/libc.so (__start_thread+64) (BuildId: a87908b48b368e6282bcc9f34bcfc28c)
  native: #06 pc 0000000000d021ec  /data/app/~~en3p1SUq==/com.example-bhTJ==/base.apk (offset 2408000) (???) (BuildId: a79f72711db804c5)
  (no managed stack frames)
";
  let file = make_tempfile(contents.as_bytes())?;
  let mmap = unsafe { memmap2::Mmap::map(&file)? };
  let input = MemmapView::new(&mmap);

  let mut images = BTreeMap::new();
  let (remainder, args) = run_fbb_parser!(build_thread, builder, &mut images, input);
  let table_offset = Thread::create(&mut builder, &args);
  let thread = get_table!(Thread, builder, table_offset);
  assert_eq!("", remainder.to_string());
  assert_eq!(3, images.len());
  assert_eq!(
    images.get(&(
      "/apex/com.android.runtime/lib64/bionic/libc.so".to_owned(),
      None
    )),
    Some(&Some("a87908b48b368e6282bcc9f34bcfc28c".to_owned())),
  );
  assert_eq!(
    images.get(&(
      "/apex/com.android.art/lib64/libadbconnection.so".to_owned(),
      None
    )),
    Some(&Some("45c8d53209d6d1f93b97abcc2d918d4d".to_owned())),
  );
  assert_eq!(
    images.get(&(
      "/data/app/~~en3p1SUq==/com.example-bhTJ==/base.apk".to_owned(),
      Some(0x2_408_000)
    )),
    Some(&Some("a79f72711db804c5".to_owned())),
  );
  insta::assert_debug_snapshot!(thread);
  Ok(())
}

#[test]
fn android_thread_header_test() -> anyhow::Result<()> {
  let mut contents = "\"FinalizerWatchdogDaemon\" daemon prio=5 tid=13 Waiting\n";
  let file = make_tempfile(contents.as_bytes())?;
  let mmap = unsafe { memmap2::Mmap::map(&file)? };
  let input = MemmapView::new(&mmap);

  let (remainder, thread) = run_parser!(thread_header, input);
  assert_eq!("", remainder.to_string());
  assert_eq!("FinalizerWatchdogDaemon", thread.name);
  assert!(thread.is_daemon);
  assert_eq!(Some(5.0), thread.priority);
  assert_eq!(Some(13), thread.tid);
  assert_eq!("Waiting", thread.state);

  contents = "\"tokio-runtime-w\" prio=10 (not attached)\n";
  let file = make_tempfile(contents.as_bytes())?;
  let mmap = unsafe { memmap2::Mmap::map(&file)? };
  let input = MemmapView::new(&mmap);
  let (remainder, thread) = run_parser!(thread_header, input);
  assert_eq!("", remainder.to_string());
  assert_eq!("tokio-runtime-w", thread.name);
  assert!(!thread.is_daemon);
  assert_eq!(Some(10.0), thread.priority);
  assert_eq!(None, thread.tid);
  assert_eq!("(not attached)", thread.state);
  Ok(())
}

#[test]
fn thread_props_test() -> anyhow::Result<()> {
  let contents = "  | sysTid=18593 nice=-10 cgrp=top-app\n";
  let file = make_tempfile(contents.as_bytes())?;
  let mmap = unsafe { memmap2::Mmap::map(&file)? };
  let input = MemmapView::new(&mmap);

  let (remainder, props) = run_parser!(thread_props, input);
  assert_eq!("", remainder.to_string());
  assert_eq!(3, props.len());
  assert_eq!(("sysTid".to_owned(), "18593".to_owned()), props[0]);
  assert_eq!(("nice".to_owned(), "-10".to_owned()), props[1]);
  assert_eq!(("cgrp".to_owned(), "top-app".to_owned()), props[2]);

  let contents = "  | state=R schedstat=( 504874 321916 6 ) utm=0 stm=0 core=2 HZ=100\n";
  let file = make_tempfile(contents.as_bytes())?;
  let mmap = unsafe { memmap2::Mmap::map(&file)? };
  let input = MemmapView::new(&mmap);

  let (remainder, props) = run_parser!(thread_props, input);
  assert_eq!("", remainder.to_string());
  assert_eq!(6, props.len());
  assert_eq!(("state".to_owned(), "R".to_owned()), props[0]);
  assert_eq!(
    ("schedstat".to_owned(), "( 504874 321916 6 )".to_owned()),
    props[1]
  );
  assert_eq!(("utm".to_owned(), "0".to_owned()), props[2]);
  assert_eq!(("stm".to_owned(), "0".to_owned()), props[3]);
  assert_eq!(("core".to_owned(), "2".to_owned()), props[4]);
  assert_eq!(("HZ".to_owned(), "100".to_owned()), props[5]);
  Ok(())
}

#[test]
fn source_location_test() -> anyhow::Result<()> {
  let contents = "File:64";
  let file = make_tempfile(contents.as_bytes())?;
  let mmap = unsafe { memmap2::Mmap::map(&file)? };
  let input = MemmapView::new(&mmap);

  let (remainder, source) = run_parser!(source_location, input);
  assert_eq!("", remainder.to_string());
  assert_eq!("File", source.path);
  assert_eq!(Some(64), source.lineno);
  Ok(())
}

#[test]
fn source_location_no_lineno_test() -> anyhow::Result<()> {
  let contents = "generated-source";
  let file = make_tempfile(contents.as_bytes())?;
  let mmap = unsafe { memmap2::Mmap::map(&file)? };
  let input = MemmapView::new(&mmap);

  let (remainder, source) = run_parser!(source_location, input);
  assert_eq!("", remainder.to_string());
  assert_eq!("generated-source", source.path);
  assert_eq!(None, source.lineno);
  Ok(())
}

macro_rules! assert_parsed_anr_eq {
  ($filename:expr) => {
    let mut builder = FlatBufferBuilder::new();
    let file = open_fixture($filename);
    let mmap = unsafe { memmap2::Mmap::map(&file).unwrap() };
    let anr_trace = MemmapView::new(&mmap);
    let mut app_info = AppMetricsArgs {
      app_id: Some(builder.create_string("com.example.MyApp")),
      ..Default::default()
    };
    let mut device_info = DeviceMetricsArgs {
      model: Some(builder.create_string("Monaco")),
      time: Some(&Timestamp::new(1_756_987_272, 357_156_958)),
      ..Default::default()
    };
    let offset = build_anr_from_app_exit(
      &mut builder,
      &mut app_info,
      &mut device_info,
      Some(anr_trace),
      None,
      None,
      None,
      true,
    );
    let report = get_table!(Report, builder, offset);
    insta::assert_debug_snapshot!(report);
  };
}

#[test]
fn anr_name_test() {
  assert_eq!(
    "User Perceived ANR",
    anr_name(Some("Input dispatching timed out"))
  );
  assert_eq!(
    "User Perceived ANR",
    anr_name(Some("User request after error"))
  );

  assert_eq!(
    "Broadcast Receiver ANR",
    anr_name(Some(
      "Broadcast of Intent { act=android.intent.action.MAIN cmp=com.example.app/.MainActivity}"
    ))
  );
  assert_eq!(
    "Service ANR",
    anr_name(Some(
      "Executing service. { act=android.intent.action.MAIN \ncmp=com.example.app/.MainActivity}"
    ))
  );
  assert_eq!(
    "Background ANR",
    anr_name(Some(
      "bg anr: Input dispatching timed out (85a07c0 com.acme.app/com.acme.app.MainActivity is not \
       responding. Waited 5001ms for MotionEvent)\n"
    ))
  );
  assert_eq!("Undetermined ANR", anr_name(Some("Full moon")));
  assert_eq!("Undetermined ANR", anr_name(None));

  assert_eq!(
    "App Start ANR",
    anr_name(Some("App start timeout while launching"))
  );
  assert_eq!(
    "App Start ANR",
    anr_name(Some("Process com.example.app failed to complete startup"))
  );

  assert_eq!("Service ANR", anr_name(Some("No response to onStartJob")));
}

#[test]
fn full_anr1_test() {
  assert_parsed_anr_eq!("anr1.txt");
}

#[test]
fn full_anr2_test() {
  assert_parsed_anr_eq!("anr2.txt");
}

#[test]
fn anr_blocking_get_test() {
  assert_parsed_anr_eq!("anr_blocking_get.txt");
}

#[test]
fn anr_broadcast_receiver_test() {
  assert_parsed_anr_eq!("anr_broadcast_receiver.txt");
}

#[test]
fn anr_coroutines_test() {
  assert_parsed_anr_eq!("anr_coroutines.txt");
}

#[test]
fn anr_deadlock_test() {
  assert_parsed_anr_eq!("anr_deadlock.txt");
}

#[test]
fn anr_sleep_main_thread_test() {
  assert_parsed_anr_eq!("anr_sleep_main_thread.txt");
}

#[test]
fn anr_latency_test() {
  assert_parsed_anr_eq!("anr_latency_test.txt");
}

fn build_anr_to_bytes(filename: &str, description: Option<&str>) -> Vec<u8> {
  let mut builder = FlatBufferBuilder::new();
  let file = open_fixture(filename);
  let mmap = unsafe { memmap2::Mmap::map(&file).unwrap() };
  let anr_trace = MemmapView::new(&mmap);
  let mut app_info = AppMetricsArgs {
    app_id: Some(builder.create_string("com.example.MyApp")),
    ..Default::default()
  };
  let mut device_info = DeviceMetricsArgs {
    model: Some(builder.create_string("Monaco")),
    time: Some(&Timestamp::new(1_756_987_272, 357_156_958)),
    ..Default::default()
  };
  let offset = build_anr_from_app_exit(
    &mut builder,
    &mut app_info,
    &mut device_info,
    Some(anr_trace),
    description,
    None,
    None,
    true,
  );
  builder.finish(offset, None);
  builder.finished_data().to_vec()
}

#[test]
fn build_anr_with_app_exit_description() {
  let description =
    "bg anr: Input dispatching timed out (Application does not have a focused window)";
  let bytes = build_anr_to_bytes("anr1.txt", Some(description));
  let report = flatbuffers::root::<Report<'_>>(&bytes).unwrap();
  let error = report.errors().unwrap().get(0);
  assert_eq!(error.name(), Some("Background ANR"));
  assert_eq!(error.reason(), Some(description));
}

#[test]
fn build_anr_without_description_uses_subject() {
  let bytes = build_anr_to_bytes("anr_broadcast_receiver.txt", None);
  let report = flatbuffers::root::<Report<'_>>(&bytes).unwrap();
  let error = report.errors().unwrap().get(0);
  assert_eq!(error.name(), Some("User Perceived ANR"));
  assert!(error.reason().is_some());
  assert!(
    error
      .reason()
      .unwrap()
      .contains("Input dispatching timed out")
  );
}

#[test]
fn build_anr_without_description_or_subject() {
  let bytes = build_anr_to_bytes("anr1.txt", None);
  let report = flatbuffers::root::<Report<'_>>(&bytes).unwrap();
  let error = report.errors().unwrap().get(0);
  assert_eq!(error.name(), Some("Undetermined ANR"));
  assert_eq!(error.reason(), None);
}

#[test]
fn build_anr_without_trace_uses_app_exit_description() {
  let mut builder = FlatBufferBuilder::new();
  let mut app_info = AppMetricsArgs::default();
  let mut device_info = DeviceMetricsArgs::default();
  let description = "Input dispatching timed out";
  let offset = build_anr_from_app_exit(
    &mut builder,
    &mut app_info,
    &mut device_info,
    None,
    Some(description),
    None,
    None,
    true,
  );
  builder.finish(offset, None);

  let report = flatbuffers::root::<Report<'_>>(builder.finished_data()).unwrap();
  insta::assert_debug_snapshot!(report);
  let error = report.errors().unwrap().get(0);
  assert_eq!(error.name(), Some("User Perceived ANR"));
  assert_eq!(error.reason(), Some(description));
  assert_eq!(report.thread_details().unwrap().count(), 0);
}

#[test]
fn build_anr_with_unparsable_trace_uses_app_exit_description() -> anyhow::Result<()> {
  let file = make_tempfile(b"not an ANR trace")?;
  let mmap = unsafe { memmap2::Mmap::map(&file)? };
  let mut builder = FlatBufferBuilder::new();
  let mut app_info = AppMetricsArgs::default();
  let mut device_info = DeviceMetricsArgs::default();
  let description = "Broadcast of Intent { act=android.intent.action.MAIN }";
  let offset = build_anr_from_app_exit(
    &mut builder,
    &mut app_info,
    &mut device_info,
    Some(MemmapView::new(&mmap)),
    Some(description),
    None,
    None,
    true,
  );
  builder.finish(offset, None);

  let report = flatbuffers::root::<Report<'_>>(builder.finished_data()).unwrap();
  insta::assert_debug_snapshot!(report);
  let error = report.errors().unwrap().get(0);
  assert_eq!(error.name(), Some("Broadcast Receiver ANR"));
  assert_eq!(error.reason(), Some(description));
  assert_eq!(report.thread_details().unwrap().count(), 0);
  Ok(())
}

#[test]
fn anr_reports_preserve_crash_profile_source_with_and_without_traces() {
  let file = open_fixture("anr1.txt");
  let mmap = unsafe { memmap2::Mmap::map(&file).unwrap() };
  for trace in [None, Some(MemmapView::new(&mmap))] {
    let mut builder = FlatBufferBuilder::new();
    let source = Some(builder.create_vector(b"source facts".as_slice()));
    let offset = build_anr_from_app_exit(
      &mut builder,
      &mut AppMetricsArgs::default(),
      &mut DeviceMetricsArgs::default(),
      trace,
      None,
      source,
      None,
      true,
    );
    builder.finish(offset, None);

    let report = flatbuffers::root::<Report<'_>>(builder.finished_data()).unwrap();
    assert_eq!(
      report.crash_profile_source().unwrap().bytes(),
      b"source facts"
    );
  }
}

#[test]
fn anr_reports_carry_sdk_info_with_and_without_traces() {
  let file = open_fixture("anr1.txt");
  let mmap = unsafe { memmap2::Mmap::map(&file).unwrap() };
  for trace in [None, Some(MemmapView::new(&mmap))] {
    let mut builder = FlatBufferBuilder::new();
    let sdk_args = v_1::SDKInfoArgs {
      id: Some(builder.create_string("io.bitdrift.capture-android")),
      version: Some(builder.create_string("1.2.3")),
    };
    let sdk = Some(v_1::SDKInfo::create(&mut builder, &sdk_args));
    let offset = build_anr_from_app_exit(
      &mut builder,
      &mut AppMetricsArgs::default(),
      &mut DeviceMetricsArgs::default(),
      trace,
      None,
      None,
      sdk,
      true,
    );
    builder.finish(offset, None);

    let report = flatbuffers::root::<Report<'_>>(builder.finished_data()).unwrap();
    let sdk = report.sdk().unwrap();
    assert_eq!(sdk.id(), Some("io.bitdrift.capture-android"));
    assert_eq!(sdk.version(), Some("1.2.3"));
  }
}

#[test]
fn play_services_frame_preserves_stack() -> anyhow::Result<()> {
  let mut builder = FlatBufferBuilder::new();
  let contents = "\"main\" prio=5 tid=1 Runnable
  at com.example.A.first(A.java:1)
  at zb.a(:com.google.android.gms@244738035@24.47.38 (190400-0):10)
  at android.os.Looper.loop(Looper.java:294)
";
  let file = make_tempfile(contents.as_bytes())?;
  let mmap = unsafe { memmap2::Mmap::map(&file)? };
  let input = MemmapView::new(&mmap);
  let mut images = BTreeMap::new();
  let (_, args) = run_fbb_parser!(build_thread, builder, &mut images, input);
  let offset = Thread::create(&mut builder, &args);
  let thread = get_table!(Thread, builder, offset);
  let frames = thread.stack_trace().unwrap();
  assert_eq!(frames.len(), 3);
  let source = frames.get(1).source_file().unwrap();
  assert_eq!(
    source.path(),
    Some(":com.google.android.gms@244738035@24.47.38 (190400-0)")
  );
  assert_eq!(source.line(), 10);
  assert_eq!(frames.get(2).symbol_name(), Some("android.os.Looper.loop"));
  Ok(())
}

#[test]
fn empty_source_name_preserves_stack() -> anyhow::Result<()> {
  let mut builder = FlatBufferBuilder::new();
  let contents = "\"main\" prio=5 tid=1 Runnable
  at com.example.A.first(A.java:1)
  at a.b.c(:10)
  at android.os.Looper.loop(Looper.java:294)
";
  let file = make_tempfile(contents.as_bytes())?;
  let mmap = unsafe { memmap2::Mmap::map(&file)? };
  let input = MemmapView::new(&mmap);
  let mut images = BTreeMap::new();
  let (_, args) = run_fbb_parser!(build_thread, builder, &mut images, input);
  let offset = Thread::create(&mut builder, &args);
  let thread = get_table!(Thread, builder, offset);
  let frames = thread.stack_trace().unwrap();
  assert_eq!(frames.len(), 3);
  let source = frames.get(1).source_file().unwrap();
  assert_eq!(source.path(), Some(""));
  assert_eq!(source.line(), 10);
  assert_eq!(frames.get(2).symbol_name(), Some("android.os.Looper.loop"));
  Ok(())
}
