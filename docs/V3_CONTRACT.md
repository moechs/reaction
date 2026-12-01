# reaction v3 Architecture Contract

> Status: stable implementation contract.
> Branch: `refactor/v3`.
> Baseline: `origin/main` at `b68ade8`.
> Progress: `docs/V3_STATUS.md`.
> Precedence: `AGENTS.md` > this contract > `ARCHITECTURE.md` > upstream documentation.

## 1. Purpose

The v3 refactor makes runtime state, persistence, scheduling and concurrency boundaries explicit and testable while preserving the v2 contract enumerated in section 2.2, subject only to the exceptions in section 2.5.

It is an internal refactor, not a new product generation. A successful v3 build must keep existing v2 configurations, CLI output, control-socket behavior, plugin behavior and database state working without migration by the user.

The current conditions that define the refactor are:

- filter state is protected by a coarse lock that is held across asynchronous database writes;
- in-memory match state, persisted triggers and action counters are maintained separately and rely on implicit restart invariants;
- persistence accepts write failures silently and performs a full database rewrite during rotation;
- the `concurrency` limit applies to command actions but not to plugin actions;
- configuration is restart-only through `&'static Config`; this constraint remains unchanged.

The purpose is to fix the state, persistence, scheduling and concurrency boundaries. Adding new configuration fields, changing protocols, adding new security defaults or exposing new control-plane features is not part of this refactor.

## 2. Compatibility baseline

### 2.1 Baseline source

The confirmed behavior baseline is the fork branch `origin/main` at `b68ade8`.

The repository also contains an `upstream` remote, but `upstream/main` is not the V3 baseline. Synchronization with upstream is handled separately and is not implied by this contract.

### 2.2 User-visible contract

A v3 candidate must satisfy all of the following:

- An existing v2 configuration file loads without editing.
- No configuration schema or version field is introduced.
- No v2 field is removed, renamed or reinterpreted.
- Configuration directory merge order and conflict rules remain unchanged.
- CLI commands, JSON output and exit codes remain unchanged.
- The control-socket protocol, request limits and command permissions remain unchanged.
- Existing plugins and their configuration remain unchanged.
- A v2 database is read and migrated in place; non-oneshot, unexpired pending triggers and their remaining action counts survive.
- `flush`, `onexit`, `oneshot`, `duplicate`, `retry`, ignore rules and startup restoration keep v2 semantics.

Any violation outside section 2.5 is a blocker.

### 2.3 Current code findings

| Area | Current constraint | v3 requirement |
|---|---|---|
| Configuration model | `Config` uses `deny_unknown_fields` and has no version field (`src/concepts/config.rs:74`, `:75-121`). | Keep the existing fields and strictness; do not add a top-level version marker. |
| Configuration loading | Loader deserializes JSON, YAML and Jsonnet directly (`src/concepts/config.rs:473-479`). | Keep the same file formats and parse behavior. |
| Configuration definitions | `_definitions` only provides a YAML/Jsonnet variable holder and is nulled in `setup()` (`src/concepts/config.rs:118-120`, `:274-275`). | Keep it internal; do not turn it into runtime configuration semantics. |
| Configuration merge | Directory files are merged in order; duplicate patterns are rejected and scalar conflicts use `merge_attrs` (`src/concepts/config.rs:178-255`, `:372-449`). | Preserve merge order and conflict behavior. |
| Runtime configuration | The daemon leaks config into `&'static Config`; SIGHUP triggers shutdown, not reload (`src/daemon/mod.rs:46`, `:265-281`). | Keep restart-only activation; config reload is out of scope. |
| Filter state | One `Arc<Mutex<State>>` is shared by streams, socket tasks and delayed actions; the lock is held across DB writes (`src/daemon/filter/mod.rs:36-39`, `:104-137`, `:175-251`). | Move state behind a single owner and remove lock-holding across persistence awaits. |
| State persistence | `matches` is in memory while `ordered_times` and `triggers` are persisted; startup rebuilds state (`src/daemon/filter/state.rs:30-55`, `:107-108`). | Make the memory/persistence boundary explicit while preserving restored behavior. |
| Trigger counting | Existing comments acknowledge an implicit counter model (`src/daemon/filter/state.rs:180-182`). | Preserve externally visible counting behavior; internal representation may change. |
| Action concurrency | Command actions take the `concurrency` permit, plugin actions do not (`src/daemon/filter/mod.rs:386-424`). | Preserve the command-action permit and the plugin send path; see section 4.5. |
| Action lifetime | Actions are spawned without join and kept alive by `ShutdownToken` (`src/daemon/filter/mod.rs:294-316`, `:394-397`). | Preserve fire-and-forget behavior and make token ownership explicit. |
| Persistence writes | treedb uses a 2-second write-behind log with a fixed channel and ignores send failures (`crates/treedb/src/lib.rs:1-8`, `:185-196`, `:448-459`). | Record write failures in diagnostics and preserve the existing v2 database format. |
| Rotation | Rotation stops writes and rewrites the full database (`crates/treedb/src/lib.rs:119-121`, `:304-338`); periodic rotate errors are dropped (`src/daemon/mod.rs:236`). | Make rotation crash-safe and record rotation failures. |
| Plugin lifecycle | Implementations are consumed once; failed or exited plugins are not restarted (`src/daemon/plugin/mod.rs:48-113`, `:115-165`, `:359-365`). | Keep current lifecycle semantics; plugin auto-restart is out of scope. |
| Control plane | Protocol is intentionally unversioned; socket allows root or same euid, limits request frames to 64 KiB and applies read and total-request timeouts (`src/protocol.rs:9-11`, `src/daemon/socket.rs:309-326`, `:334-381`). | Keep the legacy protocol and timeout behavior. |
| Control commands | `Show` and `Flush` traverse filters serially; `rotate` acknowledges enqueue rather than completion (`src/daemon/socket.rs:173-194`, `:240-244`). | Preserve current command results; changing rotate semantics is out of scope. |

### 2.4 Behavior parity matrix

Every row must have a differential test comparing unchanged v2 behavior with the v3 candidate.

| ID | Behavior | Required result | Verified in | Method |
|---|---|---|---|---|
| B01 | Multiple actions per filter | all actions run in v2 order | WP3 | differential fixture |
| B02 | `after` | each action uses its own delay | WP3 | fake timer |
| B03 | `onexit` | delayed action runs on shutdown when enabled | WP3 | fake timer |
| B04 | `oneshot` | action is skipped on startup replay | WP1, WP2 | startup fixture |
| B05 | `ipv4only` / `ipv6only` | action selection uses matched IP version | WP3 | differential fixture |
| B06 | `duplicate: ignore` | repeated triggers suppressed until flush | WP1 | differential fixture |
| B07 | `duplicate: extend` | pending trigger replaced, remaining actions preserved | WP1 | differential fixture |
| B08 | `duplicate: rerun` | full action set scheduled per trigger | WP1 | differential fixture |
| B09 | `retry` / `retryperiod` | v2 counting window and reset behavior | WP1 | fake time source |
| B10 | pattern `ignore` / `ignoreregex` | ignored values do not trigger | WP1 | differential fixture |
| B11 | `ignorecidr`, v4/v6 mask | values normalized as in v2 | WP1 | differential fixture |
| B12 | struct filters | pattern values extracted from structured lines | WP1 | differential fixture |
| B13 | plugin actions | execution and acknowledgement equivalent to v2 | WP3 | mock plugin |
| B14 | `flush` | pending delayed actions execute early | WP3 | fake timer |
| B15 | startup restoration | non-oneshot, unexpired pending triggers and remaining actions restored | WP1, WP2 | v2 database fixture |
| B16 | `show` output | legacy JSON shape remains default | WP4 | differential fixture |
| B17 | control permissions | daemon owner retains v2 command access | WP4 | integration test |
| B18 | templates | recursive replacement and leading-dash behavior preserved | WP3 | differential fixture |
| B19 | environment | `env` and `pass_env` behavior unchanged | WP3 | differential fixture |
| B20 | stream `eof` | ignore/exit/restart behavior unchanged | WP1 | differential fixture |
| B21 | state rotation | scheduled and manual rotate keep v2 enqueue semantics and logs | WP2 | interruption fixture |
| B22 | signals and exit codes | SIGHUP/SIGTERM and daemon exit codes remain unchanged | WP4 | integration test |
| B23 | control limits | request frame limit of 64 KiB, 5 s read timeout and 60 s total timeout unchanged | WP4 | integration test |
| B24 | plugin line timestamps | plugin-provided timestamps remain the filter time for those lines | WP1 | fake time source |
| B25 | command concurrency | `concurrency` limits command actions at the same point and duration as v2 | WP3 | integration test |
| B26 | cmd/plugin eof differences | cmd restart and plugin stream end behavior remain distinct as in v2 | WP1 | differential fixture |
| B27 | failure policy | write send failures logged without shutdown; rotate enqueue failure returns the v2 error; rotate execution and DB task failures keep v2 shutdown | WP2 | failure injection |
| B28 | config directory merge | file order, conflict errors and duplicate pattern rejection unchanged | WP0 | differential fixture |

### 2.5 Compatibility exceptions

The following changes are intentionally outside strict parity. They are limited to failure and recovery paths.

| ID | Exception | Boundary |
|---|---|---|
| E01 | Add WARN diagnostics for previously silent write-channel send failures and for rotate enqueue failures. | Log output on failure paths only; `rotate` still returns the v2 error and successful command results or exit codes remain unchanged. |
| E02 | Make rotation crash-safe with a temporary file and atomic rename. | No change to the `rotate` command result; rotate execution failures still follow the v2 DB task shutdown path. |
| E03 | Abort startup with a clear error when migration or typed tree conversion cannot be completed. | Applies to a corrupted or partially unusable database; normal v2 databases continue to start. |

No other observable change is accepted without amending this contract.

## 3. Scope

### 3.1 In scope

- State ownership inside each filter.
- Persistence write and rotation boundaries.
- Action scheduling and concurrency boundaries.
- Differential tests for B01–B28.
- In-place migration from an existing v2 database with rollback support.
- Lint-baseline cleanup required to make the full quality gate usable.
- Internal cleanup that does not change configuration, CLI, control or plugin contracts.

### 3.2 Out of scope

- Configuration version fields or new configuration fields.
- New user-visible security limits and stricter defaults.
- A v2 plugin protocol or capability negotiation.
- Plugin auto-restart, hot reload or dynamic plugin management.
- A versioned control-plane protocol, ACLs, typed responses or pagination.
- Configuration reload through SIGHUP or a control command.
- Replacing treedb with a WAL/snapshot store.
- Changing `rotate` from enqueue acknowledgement to completion acknowledgement.
- Adding a `concurrency` permit to plugin sends or plugin completion.
- Release branches; release versions are recorded with `vX.Y.Z` tags.

## 4. Design decisions

### 4.1 Component contracts

`FilterStateOwner`

- One task owns the `State` of one filter.
- Inputs are `Line(line, time)`, `Show`, `Flush`, `Trigger`, `TimerExpired` and `Shutdown`.
- `Show`, `Flush` and `Trigger` carry a oneshot response channel; control results keep the legacy JSON shape.
- The owner is the only component that mutates runtime match, duplicate, retry, timer and trigger state.
- No `Arc<Mutex<State>>` is exposed to stream, socket or timer tasks.
- Data and control messages share one FIFO channel with capacity 256. Senders await when the channel is full; no message class is dropped or prioritized.
- Database writes are sent to `PersistenceActor`; the owner awaits the send but holds no lock across the await.
- If a requester drops its oneshot receiver, the owner still completes the state transition and records no error.
- Control-plane fanout iterates filters in `BTreeMap` name order and awaits each response serially, matching v2.

`PersistenceActor`

- One task owns database handles and preserves existing tree names.
- Inputs are `Write(op)`, `Rotate`, `Migrate` and `Shutdown`; the channel capacity is 1000, matching v2.
- Per-filter write order and per-key update order are preserved.
- The existing write-behind batch size and flush interval remain unchanged.
- `Shutdown` drains queued writes before closing the database, matching the v2 cancellation path.
- `Migrate` is a startup-only persisted-format operation; it does not mutate runtime state.
- Write-channel send failures are recorded in diagnostics; rotate enqueue failures return the v2 error.
- DB task failures, including rotate execution failures after enqueue, keep the current daemon shutdown path.
- Rotation requests keep v2 enqueue semantics.

`ActionScheduler`

- One scheduler owns timer registration and action admission for all filters.
- Inputs are `Schedule(action, time)`, `Flush(filter)`, `CancelOnShutdown` and `Shutdown`; the admission channel capacity is 256.
- Command actions keep the v2 permit acquisition point and duration.
- Plugin actions go through the scheduler for lifetime and shutdown ownership, but do not acquire the command permit.
- Plugin send errors and command spawn or wait errors are logged as in v2; no retry is introduced.
- Actions remain fire-and-forget; `ShutdownToken` ownership is explicit and token drop is delayed until spawned tasks finish.
- `after`, `onexit`, `oneshot` and `flush` semantics are unchanged.

`StreamManager`, `ShutdownController` and `DatabaseRotate` remain explicit task owners. Shutdown order is:

1. `StreamManager` stops accepting new lines.
2. `FilterStateOwner` tasks process queued messages.
3. `ActionScheduler` cancels pending timers and waits for spawned actions.
4. `PersistenceActor` drains queued writes.
5. `ShutdownController` exits the daemon.

### 4.2 Failure policy

Diagnostics use the existing `tracing` paths. WARN and ERROR events must carry `target`, `filter` and `error` fields; `filter` is omitted only for daemon-wide events.

| Failure | Action | Observable behavior |
|---|---|---|
| treedb write-channel send failure | Record WARN and drop that write, matching v2 availability behavior. | No shutdown; no successful command result changes. |
| Database file write or flush failure | Keep existing DB task error path. | Daemon shutdown and exit code remain as in v2. |
| Rotate enqueue failure | Record WARN and return the existing error. | `rotate` command result matches v2; no shutdown. |
| Rotate execution failure after enqueue | Keep existing DB task error path. | Daemon shutdown and exit code remain as in v2. |
| Malformed JSONL record | Record ERROR and skip the record, as the current raw reader does. | Startup continues as in v2. |
| Typed tree conversion failure | Record ERROR and abort startup. | This is a migration-equivalent failure; no partially usable state is accepted. |
| Migration failure | Record ERROR and abort startup with a clear message. | No partially migrated state is accepted. |
| Plugin send failure | Record ERROR; no retry. | Matches v2 plugin action behavior. |
| Command spawn or wait failure | Record ERROR; no retry. | Matches v2 command action behavior. |

### 4.3 TimeSource and Timer semantics

- `TimeSource::now()` and `Timer::sleep_until()` are injected at the `FilterStateOwner` and `ActionScheduler` boundaries.
- The production `TimeSource` uses `concepts::now()` and `SystemTime`, matching v2.
- The production `Timer` uses `tokio::time::sleep`.
- Command stream lines use the time sampled when the line is received by `StreamManager`.
- Plugin stream lines use the plugin-provided `Duration`, matching v2.
- Socket command timestamps use the time sampled at command handling.
- treedb timestamps are not changed.
- Tests inject a fake `TimeSource` and a fake `Timer`; tests must not mock global time.
- Timer cancellation on `flush` and shutdown preserves v2 behavior.

### 4.4 Migration and rollback

- The migration target is the existing `filter_triggers_*` to `filter_triggers2_*` path.
- Migration scans the old tree and skips records with count `0`; count `0` is a v2-readable tombstone meaning already migrated.
- For each remaining record, migration writes an idempotent `fetch_update` into the new tree; records already present with equal or greater counts are not lowered.
- A record is migrated only after the new tree contains its count and the old tree count is set to `0`.
- A non-empty new tree does not skip migration; tombstones prevent replay from the old tree.
- Migration completes when every old record with count greater than `0` is tombstoned and present in the new tree.
- Interrupted migration resumes by re-scanning the old tree; tombstoned records are ignored.
- The old tree is retained as the rollback source and is not deleted during migration.
- No new on-disk schema is introduced.
- v3 writes continue to use tree names readable by v2; v2 startup filters out count `0`, so tombstones are ignored.
- Rollback is supported by stopping v3 and starting v2 against the same database; if the new tree is empty, v2 sees only tombstones and does not replay.
- Migration preserves the persisted count field at the persistence boundary.
- Startup restoration intentionally resets the live count to the number of non-oneshot actions, matching v2; the persisted field value is not used as the live count.
- A pending trigger survives when it is not `oneshot` and is not expired at startup; survival means v2-equivalent rescheduling, not literal preservation of the numeric field.
- `oneshot` remains skipped on startup replay and expired triggers remain discarded, as in v2.

### 4.5 Concurrency boundary

- The existing `concurrency` configuration is unchanged.
- Command actions acquire the permit at the same point and hold it for the same duration as v2.
- Plugin actions do not acquire the permit because v2 plugin sends do not wait for plugin completion.
- `ActionScheduler` provides a single admission path without changing wait semantics.
- B25 verifies the command-action boundary.

### 4.6 Terminology

- **Translation layer** maps internal identifiers to v2 names and persisted keys at CLI, control and persistence boundaries.
- **Tombstone** is an old-tree trigger record with count `0`; it is readable by v2 and filtered out at startup.
- **Migration** is a persisted-format operation, not a runtime state mutation.

## 5. Target architecture

```text
Config files (v2 format, unchanged)
  -> Config loader and merge (unchanged externally)
  -> StreamManager
  -> TimeSource / Timer
  -> FilterStateOwner (one task per filter)
        -> match state
        -> duplicate/retry state
        -> timer and trigger state
        -> ActionScheduler
              -> command actions (with permit)
              -> plugin actions (no permit)
  -> PersistenceActor
        -> v2 database reader
        -> idempotent trigger migration
        -> treedb writer with recorded failures
  -> DatabaseRotate
  -> PluginManager (v1 lifecycle)
  -> ShutdownController
  -> ControlPlane (legacy JSON protocol)
```

Internal identifiers may be introduced inside the runtime and persistence layers. They must not change user-visible state interpretation, CLI output or persisted v2 semantics without a translation layer.

## 6. Detailed refactor plan

All work is tracked on `refactor/v3`. Each WP is delivered as one reviewable increment; rebase onto `main` before opening its pull request.

### 6.1 Dependency order

| Work package | Depends on | Produces |
|---|---|---|
| WP0 | none | lint baseline, CI gate, differential harness, B01–B28 fixtures |
| WP1 | WP0 | FilterStateOwner, TimeSource and Timer injection |
| WP2 | WP0 | PersistenceActor, idempotent migration and failure policy |
| WP3 | WP1, WP2 | ActionScheduler and preserved concurrency boundary |
| WP4 | WP3 | full regression and integration result |

### WP0 — Compatibility baseline

Tasks:

- Fix the existing clippy baseline errors in per-crate lint-only commits; do not alter behavior.
- Add `.github/workflows/v3-ci.yml` to run fmt, clippy, test and build on pull requests.
- Use `origin/main` at `b68ade8` as the behavior baseline.
- Create `tests/differential/fixtures/` with golden fixtures for B01–B28.
- Add `tests/differential/run.sh` to build the baseline binary from `origin/main` into `target/diff/v2-reaction` and compare it with `target/release/reaction`.
- Add v2 database fixtures containing match counts, pending triggers and delayed actions.
- Add a negative test that changes one expected result and asserts the harness fails.
- Add mixed-configuration-directory fixtures for B28.

Acceptance:

- `cargo fmt --all -- --check` passes.
- `cargo clippy --locked --workspace --all-targets -- -D warnings` passes after the lint-only cleanup.
- `tests/differential/run.sh` passes and fails on the deliberately changed fixture.
- Existing example configurations load unchanged.

### WP1 — Filter state ownership

Tasks:

- Introduce one `FilterStateOwner` task per filter.
- Move match, duplicate, retry, timer and trigger updates behind that owner.
- Replace shared-lock access from stream, socket and timer tasks with the messages defined in section 4.1.
- Move database writes out of the state ownership path.
- Inject `TimeSource` and `Timer` at the owner boundary and preserve v2 sampling points.

Acceptance:

- B06–B12, B15, B24 and B26 pass.
- No filter state lock is held across an async database write.
- Startup restoration follows section 4.4.

### WP2 — Persistence boundary repair

Tasks:

- Introduce `PersistenceActor` with the messages, channel capacity and ordering rules in section 4.1.
- Implement idempotent migration and the failure policy in sections 4.2 and 4.4.
- Make rotation crash-safe with a temporary file and atomic rename.
- Verify record counts, pending triggers and delayed actions before cleanup.
- Add migration, interruption and rollback tests against real v2 database fixtures.
- Add failure-injection fixtures that assert event name, level, fields, `rotate` result and daemon exit code.
- Add tombstone tests proving consumed triggers are not replayed after v3 restart or rollback to v2.

Acceptance:

- B15, B21, B27 and all database migration tests pass.
- Interrupted migration resumes without missing or duplicate records and without replay.
- v3 does not replay consumed triggers after restart.
- v2 does not replay consumed triggers after rollback.
- Failure-injection fixtures assert the exact events in section 7 and the v2 command results or exit codes.
- v2 can read the database written by v3.

### WP3 — Action scheduling and concurrency

Tasks:

- Introduce `ActionScheduler` with the contract in section 4.1.
- Route command and plugin actions through the scheduler without changing wait semantics.
- Preserve action order, `after`, `onexit`, `oneshot` and `flush` behavior.
- Make `ShutdownToken` ownership explicit.
- Keep template, environment and IP-version semantics unchanged.

Acceptance:

- B01–B05, B13, B14, B18, B19 and B25 pass.
- Plugin actions keep v2 send semantics.
- No new configuration field is required.

### WP4 — Integration and regression

Tasks:

- Run all B01–B28 fixtures against v2 and v3 builds.
- Run migration and rollback tests against real v2 database fixtures.
- Run the full workspace test suite.
- Update root documentation for the completed refactor:
  - `README.md`: replace the stale “not expected to receive further updates” statement in `About this fork`; describe the internal v3 refactor, v2 user-contract preservation and absence of a new configuration schema; keep upstream information intact.
  - `CHANGELOG.md`: add a release entry describing the internal runtime, persistence, scheduling and compatibility-test changes; do not describe V3 as a breaking upgrade.
  - `AGENTS.md`: update the Architecture section with the modules and paths introduced by V3.
  - `ARCHITECTURE.md`: update the codebase tour with the new runtime boundaries and task ownership.
  - `TODO`: remove items completed by V3; retain items explicitly out of scope.
- Record validation results and merge hash in `docs/V3_STATUS.md`.

Acceptance:

- All B01–B28 pass.
- All migration and rollback tests pass.
- Full workspace suite passes.
- Existing example configurations are unchanged.
- Root documentation matches the implemented architecture and no longer contains stale fork-status statements.
- `docs/V3_STATUS.md` completion checklist is fully checked.

## 7. Test strategy and gates

- Every behavior change needs a test in the nearest relevant module.
- V3-specific test rules in this section are additive to `AGENTS.md`; general rules are not duplicated here.
- Differential tests compare action invocations, timing order, persisted state, CLI output, exit codes and control responses.
- Scheduler tests use the injected fake `TimeSource` and `Timer`.
- Persistence tests use real v2 database fixtures.
- Rotation and migration tests include interruption points and compare old/new record sets.
- Failure-injection fixtures assert:
  - `v3::persistence::write_send_failed` at WARN with `target`, `filter` and `error` fields;
  - `v3::persistence::rotate_enqueue_failed` at WARN and the v2 `rotate` error result;
  - `v3::persistence::migration_failed` at ERROR with startup abort;
  - rotate execution failure keeps the v2 DB task shutdown and exit code.
- Negative fixture tests prove that the differential harness can fail.
- The toolchain is pinned in `rust-toolchain.toml` at `1.99.1` with `rustfmt` and `clippy`.

Required commands:

```shell
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --release --workspace
tests/differential/run.sh
```

The full test suite requires `libipset-dev` and `libnftables-dev`.

## 8. Coding and contribution rules

`AGENTS.md` is the authority for repository workflow. The following rules apply throughout v3 work:

- Branch from `main` into `refactor/v3`; keep one logical change per commit.
- Commit at each WP boundary. Once a WP's acceptance checks pass, create its commit before starting the next WP; AI agents must not defer commits across WPs unless explicitly requested.
- Deliver one WP per pull request; rebase onto `main` before opening each pull request.
- Use Conventional Commits.
- Keep commit subjects at most 72 characters, imperative mood, lowercase scope and no trailing period.
- The commit body explains why the change is needed, not a step-by-step narration.
- Commit messages describe only the project change. Do not include user conversation records, decision-process notes, AI transcripts, generated logs or unrelated files.
- Stable contracts describe current behavior and long-term constraints.
- Progress records belong only in `docs/V3_STATUS.md` and must not include user dialogue.
- Keep formatting and lint checks clean before committing.
- Preserve upstream information in `README.md` when user-facing documentation changes.
- Contract changes must update `AGENTS.md` and this contract in the same change.
- Do not force-push shared branches.
- Release versions are recorded with `vX.Y.Z` tags, not release branches.
