# Workflow conformance tests

Write the scenario once in Rust. The [shared runner](src/workflow_case.rs) checks native assertions and can export the workflow protobuf, inputs and observed behavior for replay by other SDKs. Use a stable, unique workflow ID for each scenario, including each variant of a parameterized test.

## Choosing a runner

Use `run_case` for a sequence with action expectations. Times are millisecond offsets from a fixed clock. Each step expects no actions by default. Use `.observe()` when the test checks the raw result or invariants across a generated sequence.

```rust
run_case(
  proto,
  [
    log("enter", 0),
    log("next", 1).expect(&["metric:immediate:1"]),
  ],
);
```

Use `WorkflowCase` when you need to inspect the native result between steps. For example, [timeout_no_parallel_match](src/workflow_test.rs) checks the complete Rust result, including debug transitions, and the active runs. Call `finish()` after the last assertion.

```rust
let mut workflow = WorkflowCase::new(proto);
let result = workflow.step(log("foo", 0).observe());
assert_eq!(result.stats.matched_logs_count, 1);
assert_active_runs!(workflow; "B");
workflow.finish();
```

For a single-workflow engine test, use `setup.make_case_engine(&case).await`, `engine.step(&mut case, log(...))` and `case.finish_engine().await`. Keep the case alive across engine restarts. The runner sends the same event and state reader to the full engine and a continuous workflow. The workflow supplies actions before metric aggregation, runs, saved fields and generated logs. The engine supplies buffer routing and tracing status. Keep native assertions on collectors, persisted data and engine results in the test. See [workflow_matches_after_restart](src/engine_test.rs) and [state_change_with_timestamp_extraction](src/engine_state_change_test.rs).

`.expect()` checks the actions recorded for replay. When testing a restart, assert the reloaded engine's effects and state directly. Use the engine runner if your case has steps after a streaming capture starts, since the full engine tracks routing and the lifetime of the flush. Steps without `.session()` inherit the current session, with `conformance` as the initial default.

Use [export_engine](src/fixture.rs) for scenarios that need their own replay format, such as command completion or configuration changes. Tests of implementation details such as corrupt files or invalid configurations can stay native-only.

## Exporting fixtures

Run from the shared-core root with a fresh directory. Duplicate IDs fail the test.

```sh
export WORKFLOW_FIXTURE_DIR="$(mktemp -d)"
cargo test --locked -p bd-workflows --lib
```

Each JSON file identifies the case, Rust test and replay kind. Without `WORKFLOW_FIXTURE_DIR`, the same native assertions run without writing files.
