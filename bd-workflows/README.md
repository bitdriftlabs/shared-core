# Workflow conformance tests

Use [run_case](src/workflow_case.rs) in [workflow_test.rs](src/workflow_test.rs) for deterministic workflows that another SDK can replay. The same Rust test checks the expected actions and can export what the engine actually did.

For example, `counted_workflow` builds the workflow once and exercises it with these steps.

```rust
run_case(
  proto,
  [
    log("foo", 0),
    log("foo", 100).expect(&["metric:hits:1"]),
    log("bar", 200).expect(&["metric:done:1"]),
  ],
);
```

Times are millisecond offsets from a fixed clock. A step expects no actions unless you specify them. For generated input sequences, use `.observe()` and assert invariants on the returned observations. You can also check native statistics and run states there.

To export all participating tests, run this from the shared-core root.

```sh
export WORKFLOW_FIXTURE_DIR="$(mktemp -d)"
cargo test --locked -p bd-workflows --lib
```

Use a fresh directory for each run. Duplicate IDs fail the test. Each JSON file carries an ID, test name, and case kind. Ordinary workflow cases use the workflow ID and include the encoded configuration and per-event results. Engine tests with other inputs, such as command completion or configuration changes, can use [export_engine](src/fixture.rs) with an appropriate kind. Only introduce a new kind when existing replay handlers cannot express the case.

Without `WORKFLOW_FIXTURE_DIR`, the same Rust assertions run without writing files. Native-only tests that do not use the helpers stay local to Rust.
