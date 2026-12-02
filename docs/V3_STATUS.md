# reaction v3 Status

> Contract: `docs/V3_CONTRACT.md`.
> Branch: `refactor/v3`.
> Baseline: `origin/main` at `b68ade8`.

## Current state

- Status: V3 complete.
- Active work package: none.
- Implementation merged to `main`: none; branch commits are on `refactor/v3`.
- WP1 result: `FilterStateOwner` is the sole owner of each filter's `State`; stream, socket and timer access goes through a bounded message channel; `Arc<Mutex<State>>` is removed; `TimeSource` and `Timer` are injected with unit coverage.
- WP2 result: `PersistenceActor` owns database handles, serializes tree writes, performs idempotent trigger migration and records write/rotate failures; `rotate` keeps enqueue semantics.
- WP3 result: `ActionScheduler` owns timer registration and action admission; command/plugin actions are executed through the scheduler with explicit shutdown-token ownership; plugin streams drain in-flight lines during shutdown.
- WP4 result: root documentation matches the implemented architecture, example configurations are unchanged, and the full regression and documentation gates pass.
- Global review result: passed; scheduler/owner time injection, flush timer cancellation, migration/rollback/tombstone tests and failure-event tests are in place, with B01–B30 differential coverage plus real restart and rollback integration checks.
- Differential harness: `tests/differential/run.sh`, `tests/differential/negative_test.sh` and B01–B30 fixtures under `tests/differential/fixtures/`.
- CI gate: `.github/workflows/v3-ci.yml`.

## Completion checklist

Documentation work that must be finished before V3 is considered complete:

- [x] `README.md` `About this fork` describes the internal v3 refactor and no longer says further updates are unexpected.
- [x] `README.md` contributor section references `docs/V3_CONTRACT.md` and `docs/V3_STATUS.md`.
- [x] `CHANGELOG.md` contains a release entry for the internal refactor and compatibility tests.
- [x] `AGENTS.md` Architecture section reflects the V3 modules and paths.
- [x] `ARCHITECTURE.md` codebase tour reflects the new runtime boundaries and task ownership.
- [x] `TODO` has been reviewed; completed items removed and out-of-scope items retained.

## Validation log

| Date | Work package | Command | Result | Hash |
|---|---|---|---|---|
| 2026-12-01 | WP0 | `cargo fmt --all -- --check` | pass | working tree |
| 2026-12-01 | WP0 | `cargo clippy --locked --workspace --all-targets --exclude reaction-plugin-ipset --exclude reaction-plugin-nftables -- -D warnings` | pass | working tree |
| 2026-12-01 | WP0 | `RUST_TEST_THREADS=1 cargo test --locked --workspace --exclude reaction-plugin-ipset --exclude reaction-plugin-nftables` | pass | working tree |
| 2026-12-01 | WP0 | `target/release/reaction test-config -c <copy of config/example.yml>` | pass | working tree |
| 2026-12-01 | WP0 | `target/release/reaction test-config -c <copy of config/example.jsonnet>` | pass | working tree |
| 2026-12-01 | WP0 | `tests/differential/run.sh` | pass, 28 fixtures | working tree |
| 2026-12-01 | WP0 | `tests/differential/negative_test.sh` | pass | working tree |
| 2026-12-01 | WP1 | `cargo clippy --locked -p reaction --all-targets -- -D warnings` | pass | working tree |
| 2026-12-01 | WP1 | `RUST_TEST_THREADS=1 cargo test --locked --workspace --exclude reaction-plugin-ipset --exclude reaction-plugin-nftables` | pass | working tree |
| 2026-12-01 | WP1 | `tests/differential/run.sh` | pass, 28 fixtures | working tree |
| 2026-12-02 | WP1 | `cargo fmt --all -- --check` | pass | working tree |
| 2026-12-02 | WP1 | `cargo clippy --locked --workspace --all-targets --exclude reaction-plugin-ipset --exclude reaction-plugin-nftables -- -D warnings` | pass | working tree |
| 2026-12-02 | WP1 | `RUST_TEST_THREADS=1 cargo test --locked --workspace --exclude reaction-plugin-ipset --exclude reaction-plugin-nftables` | pass | working tree |
| 2026-12-02 | WP1 | `tests/differential/run.sh` | pass, 28 fixtures | working tree |
| 2026-12-02 | WP2 | `cargo clippy --locked -p reaction --all-targets -- -D warnings` | pass | working tree |
| 2026-12-02 | WP2 | `RUST_TEST_THREADS=1 cargo test --locked --workspace --exclude reaction-plugin-ipset --exclude reaction-plugin-nftables` | pass | working tree |
| 2026-12-02 | WP2 | `tests/differential/run.sh` | pass, 28 fixtures | working tree |
| 2026-12-02 | WP3 | `cargo clippy --locked --workspace --all-targets --exclude reaction-plugin-ipset --exclude reaction-plugin-nftables -- -D warnings` | pass | working tree |
| 2026-12-02 | WP3 | `RUST_TEST_THREADS=1 cargo test --locked --workspace --exclude reaction-plugin-ipset --exclude reaction-plugin-nftables` | pass | working tree |
| 2026-12-02 | WP3 | `tests/differential/run.sh` | pass, 28 fixtures | working tree |
| 2026-12-02 | WP4 | `cargo fmt --all -- --check` | pass | working tree |
| 2026-12-02 | WP4 | `cargo clippy --locked --workspace --all-targets --exclude reaction-plugin-ipset --exclude reaction-plugin-nftables -- -D warnings` | pass | working tree |
| 2026-12-02 | WP4 | `RUST_TEST_THREADS=1 cargo test --locked --workspace --exclude reaction-plugin-ipset --exclude reaction-plugin-nftables` | pass | working tree |
| 2026-12-02 | WP4 | `cargo build --locked --release --workspace --exclude reaction-plugin-ipset --exclude reaction-plugin-nftables` | pass | working tree |
| 2026-12-02 | WP4 | `target/release/reaction test-config -c <copy of config/example.yml>` | pass | working tree |
| 2026-12-02 | WP4 | `target/release/reaction test-config -c <copy of config/example.jsonnet>` | pass | working tree |
| 2026-12-02 | WP4 | `tests/differential/run.sh` | pass, 28 fixtures | working tree |
| 2026-12-02 | WP4 | `tests/differential/negative_test.sh` | pass | working tree |
| 2026-12-02 | review | `cargo clippy --locked --workspace --all-targets -- -D warnings` | pass | working tree |
| 2026-12-02 | review | `RUST_TEST_THREADS=1 cargo test --locked --workspace` | pass | working tree |
| 2026-12-02 | review | `cargo build --locked --release --workspace` | pass | working tree |
| 2026-12-02 | review | `tests/differential/run.sh --no-build` | pass, 28 fixtures | working tree |
| 2026-12-02 | review | `tests/differential/negative_test.sh` | pass | working tree |
| 2026-12-02 | global review | `cargo fmt --all -- --check` | pass | working tree |
| 2026-12-02 | global review | `cargo clippy --locked --workspace --all-targets -- -D warnings` | pass | working tree |
| 2026-12-02 | global review | `RUST_TEST_THREADS=1 cargo test --locked --workspace` | pass | working tree |
| 2026-12-02 | global review | `cargo build --locked --release --workspace` | pass | working tree |
| 2026-12-02 | global review | `tests/differential/run.sh --no-build` | pass, 28 fixtures | working tree |
| 2026-12-02 | global review | `tests/differential/negative_test.sh` | pass | working tree |
| 2026-12-02 | publish readiness | `cargo fmt --all -- --check` | pass | working tree |
| 2026-12-02 | publish readiness | `cargo clippy --locked --workspace --all-targets -- -D warnings` | pass | working tree |
| 2026-12-02 | publish readiness | `RUST_TEST_THREADS=1 cargo test --locked --workspace` | pass | working tree |
| 2026-12-02 | publish readiness | `cargo build --locked --release --workspace` | pass | working tree |
| 2026-12-02 | publish readiness | `tests/differential/run.sh` | pass, 30 fixtures | working tree |
| 2026-12-02 | publish readiness | `tests/differential/negative_test.sh` | pass | working tree |
| 2026-12-02 | publish readiness | `tests/rollback_test.sh` | pass | working tree |
| 2026-12-02 | publish readiness | `tests/failure_policy_test.sh` | pass | working tree |

## Merge log

| Date | Work package | Merge commit | Notes |
|---|---|---|---|
| 2026-12-02 | all | — | V3 completed on `refactor/v3`; no merge to `main` has been performed. |
