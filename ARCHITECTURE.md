# Architecture

Here is a high-level overview of the codebase.

*Don't hesitate to create an issue or a merge request if something is unclear, missing or outdated.*

## Build

- `bench/`: Configuration that spawns a very high load on reaction. Useful to test performance improvements and regressions.
- `build.rs`: permits to create shell completions and man pages on build.
- `Cargo.toml`, `Cargo.lock`: manifest and dependencies.
- `config/`: example / test configuration files. Look at its git history to discover more.
- `Makefile`: Makefile. Resumes useful commands.
- `packaging/`: Files useful for .deb and .tar generation.
- `release.py`: Build process for a release. Handles cross-compilation, .tar and .deb generation.
- `.github/workflows/ci.yml`: lint, test and build gates; on `main` and version tags it then builds and pushes the multi-architecture image.
- `docs/RUNTIME_CONTRACT.md`: stable runtime ownership, persistence and failure-policy contracts.

## Main source code

- `tests/`: Integration tests. They test reaction runtime behavior, persistance, client-daemon communication, plugin integrations.
- `src/`: The source code, here we go!

### Top-level files

- `src/main.rs`: Main entrypoint
- `src/lib.rs`: Second main entrypoint
- `src/cli.rs`: Command-line arguments
- `src/tests.rs`: Test utilities
- `src/protocol.rs`: de/serialization and client/daemon protocol messages.

### `src/concepts/`

reaction really is about its configuration, which is at the center of the code.

There is one file for each of its concepts: configuration, streams, filters, actions, patterns, plugins.

### `src/client/`

Client code: `reaction show`, `reaction flush`, `reaction trigger`, `reaction rotate`, `reaction test-config`, `reaction test-regex` and `reaction test-filter`.

- `request.rs`: commands requiring client/server communication: `show`, `flush`, `trigger` and `rotate`.
- `test_config.rs`: `test-config` command.
- `test_regex.rs`: `test-regex` and `test-filter` commands.

### `src/daemon`

Daemon runtime structures and logic.

This code has async code, to handle input streams and communication with clients, using the tokio runtime.

- `mod.rs`: daemon main function. Initializes all tasks, handles synchronization and quitting, etc.
- `stream.rs`: Stream managers: start the stream `cmd` or a plugin stream and dispatch its lines to filter owners.
- `filter/`: Filter runtime. `FilterManager` is a message handle; `owner.rs` owns one filter's `State`, processes line/socket/timer messages and requests action scheduling. `state.rs` contains the in-memory view and persistence operations.
- `persistence.rs`: `PersistenceActor` owns database handles, serializes writes, performs idempotent migration and handles rotation.
- `action.rs`: `ActionScheduler` owns timer registration, action admission and shutdown-token ownership for command and plugin actions.
- `time.rs`: injectable `TimeSource` and `Timer` used by the daemon runtime.
- `socket.rs`: The socket task, responsible for communication with clients.
- `plugin/mod.rs`: Plugin startup, configuration loading and cleanup.

### `crates/treedb`

Persistence layer.

This is a database highly adapted to reaction workload, making reaction faster than when used with general purpose key-value databases
(heed, sled and fjall crates have been tested).
Its design is explained in the comments of its files:

- `lib.rs`: main database code, with its two API structs: Tree and Database.
- `raw.rs`: low-level part, directly interacting with de/serializisation and files.
- `time.rs`: time definitions shared with reaction.
- `helpers.rs`: utilities to ease db deserialization from disk.

### `plugins/reaction-plugin`

Shared plugin interface between reaction daemon and its plugins.

Also defines shared logic used by plugins:

- `lib.rs`: shared plugin API types.
- `time.rs`: duration parsing and time conversion helpers.
- `merge.rs`: configuration merging helpers.
- `line.rs`: line channel helpers.
- `shutdown.rs`: shutdown signal propagation.

### `plugins/reaction-plugin-*`

All core plugins.
