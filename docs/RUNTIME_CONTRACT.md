# reaction Runtime Contract

> Precedence: `AGENTS.md` > this document > `ARCHITECTURE.md` > upstream documentation.

This document describes the stable runtime and configuration contracts of reaction 3.0.0.

## 1. User-visible contract

- Configuration files load without a version field or schema migration.
- In a configuration directory, files are loaded in filename order. Named second-level objects (`plugins.<name>`, `patterns.<name>`, `streams.<name>`) are replaced as a whole by later files; deeper objects such as a stream's `filters` are not merged. `start` and `stop` lists are appended in file order, and top-level scalars keep their merge rules.
- CLI commands, JSON output, exit codes and the Unix-socket protocol keep stable shapes.
- Plugins and their configuration use the existing plugin protocol. Startup failures close or terminate every plugin process launched before the failure.
- Legacy databases are read and migrated in place; unexpired pending triggers are restored and their action counts are reset to the full non-`oneshot` action set, matching v2 startup behavior.
- Persisted matches whose value count differs from the current filter's pattern count are dropped with a WARN. Matches with the same value count but changed pattern semantics are interpreted with the current definition.
- `flush`, `onexit`, `oneshot`, `duplicate`, `retry`, ignore rules and startup restoration keep their documented semantics.
- `rotate` acknowledges enqueue rather than completion.
- Rotation uses a temporary file and atomic rename.
- Startup aborts with an explicit error when migration or typed-tree conversion cannot be completed.

## 2. Ownership boundaries

### Filter state

Each filter has one `FilterStateOwner` task. It is the sole owner of that filter's `State`; stream, socket and timer tasks access it only through `OwnerMessage`. The owner channel has capacity 256.

`FilterManager` is a cloneable message handle. It does not expose shared mutable state and does not hold a state lock across database writes.

### Persistence

`PersistenceActor` owns all database handles, write ordering, migration and rotation. Its command channel has capacity 1000. `Rotate` requests return a oneshot result so callers observe enqueue completion or failure; `Write` messages are enqueued without acknowledgement and send failures are logged.

On shutdown the actor processes queued messages before closing the database. treedb writes remain write-behind JSONL entries with an atomic temporary-file rename for rotation. JSONL append order follows write-channel submission order; concurrent submissions may interleave but must not be lost.

### Action scheduling

`ActionScheduler` owns timer registration, action admission and shutdown-token ownership. Its command channel has capacity 256. Command actions take the `concurrency` permit; plugin actions use the plugin send path and do not wait for completion.

`Flush` cancels pending timers whose match satisfies the requested pattern filters; without pattern filters it cancels all pending timers for the selected filter. `CancelOnShutdown` and `Shutdown` cancel pending timers except `onexit` actions; `Shutdown` also closes the scheduler after admitted actions are tracked by the shutdown token.

### Time injection

`TimeSource` and `Timer` are injected at daemon startup, filter owner and scheduler boundaries. Production uses wall-clock time and `tokio::time::sleep`; tests inject fake clocks and timers. Line timestamps use the filter's current time.

## 3. Failure policy

Diagnostics use tracing with stable event fields:

| Event | Level | Fields | Result |
|---|---|---|---|
| `v3::persistence::write_send_failed` | WARN | `filter`, `error` | Drop the failed write; do not shut down. |
| `v3::persistence::rotate_enqueue_failed` | WARN | `filter`, `error` | Return the enqueue error. |
| `v3::persistence::typed_tree_conversion_failed` | ERROR | `filter`, `error` | Abort startup on unusable persisted data. |
| `v3::persistence::migration_failed` | ERROR | `filter`, `error` | Abort startup on failed migration. |
| `v3::persistence::incompatible_persisted_match` | WARN | `filter`, `stored_patterns`, `current_patterns` | Drop the incompatible persisted match or trigger. |
| `v3::action::match_pattern_mismatch` | ERROR | `filter`, `action`, `match_values`, `pattern_count` | Skip the action instead of substituting values by position. |

Database task failures keep the existing shutdown path and daemon exit code. Commands that enqueue writes or rotations keep their success and failure results.

## 4. Migration and rollback

Migration is idempotent. It moves consumed trigger counts out of the old tree using a tombstone, so neither a restart nor a rollback replays a consumed trigger.

A 3.0.0 build reads legacy databases directly. Older builds ignore migration tombstones and do not replay consumed triggers.

## 5. Verification gates

The following gates are mandatory before release:

```shell
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
RUST_TEST_THREADS=1 cargo test --locked --workspace
cargo build --locked --release --workspace
tests/failure_policy_test.sh
```

Unit tests cover owner messages, fake clocks, fake timers, scheduler cancellation, migration, tombstones, write failures, rotate-enqueue failures and database task failures. `tests/failure_policy_test.sh` verifies that a corrupted persisted trigger aborts startup with the expected event and exit code.
