# AGENTS.md

This file is the development handoff for AI agents. It describes the current code, its contracts and the constraints that must be preserved.

> **Spec version:** 1.0 — contributors and AI agents must read this file before making changes.

Quick index: [Purpose](#purpose) · [Architecture](#architecture) · [Plugin API](#plugin-api) · [Build and deployment](#build-and-deployment) · [Development and contribution rules](#development-and-contribution-rules) · [Commands](#commands)

## Purpose

reaction is a daemon that watches command output for repeated patterns and runs actions, commonly IP bans. Configuration is YAML or JSONnet. Core concepts are streams, filters, patterns, actions and plugins.

Repository features:

- Multi-architecture container images (`linux/amd64`, `linux/arm64`) with an inert default config and a Compose deployment example.
- Config directory/file permission checks, daemon-side socket path validation and a 60s client request timeout.

## Architecture

### Core

- `src/main.rs`, `src/lib.rs`: daemon and library entrypoints.
- `src/cli.rs`: CLI commands (`start`, `show`, `flush`, `trigger`, `rotate`, `test-config`, `test-regex`, `test-filter`).
- `src/protocol.rs`: client/daemon message serialization.
- `src/concepts/`: configuration model and the stream/filter/pattern/action/plugin types.
- `src/client/`: client-side command implementations.
- `src/daemon/`: async runtime. `stream.rs` dispatches lines to filters; `filter/owner.rs` is the sole owner of each filter's state; `persistence.rs` owns database handles, writes, migration and rotation; `action.rs` owns timer registration and action admission; `socket.rs` serves clients; `plugin/mod.rs` manages plugin processes; `time.rs` injects `TimeSource` and `Timer`.
- `crates/treedb/`: append-only JSON-line persistence with `Tree`/`Database` APIs; `raw.rs` handles files and serialization, `time.rs` defines shared time types.

### Plugin API

- `plugins/reaction-plugin/`: shared plugin API and helpers (`shutdown.rs`, `time.rs`, `merge.rs`, `line.rs`).
- Lifecycle: `manifest` → `load_config` → `start` → `close`. `load_config` validates options and creates channels; plugin-local setup such as cluster key generation may also run there, but no lines are emitted before `start`. An error in `start` aborts reaction startup. If startup fails after a plugin is launched, the daemon closes or terminates it before exiting.
- `load_config` returns one `remoc::rch::mpsc::Receiver<Line>` per stream; `Line = (String, Duration since UNIX epoch)`.
- Plugin streams have no `eof`/restart handling in core. The plugin keeps senders alive until `close` and owns reconnection logic.
- A line's `Duration` is the filter's current time, used by `retryperiod` and scheduled actions. `timestamp: receive` is the default for this reason.
- Runtime logs go to stderr with `DEBUG `, `INFO `, `WARN ` or `ERROR ` prefixes; stdin/stdout are reserved for remoc.

## Build and deployment

- `Dockerfile.release`: production image; includes all shipped binaries, `config/docker.yml`, `LICENSE` and runtime dependencies.
- `docker-compose.example.yml`: deployment example with host networking, `NET_ADMIN` and an optional restricted Docker socket proxy.
- `.github/workflows/ci.yml`: runs the gates on pull requests, tag pushes and manual dispatch; only `v*` tag pushes build and publish the multi-architecture image after the gates pass, and validate the tag against the `Cargo.toml` version.
- `.github/dependabot.yml`: automates Cargo, Rust toolchain, GitHub Actions and container base image updates on a weekly schedule.
- Plugin paths must be absolute. Plugins running inside containers need `systemd: false` because `run0` is unavailable.
- Default paths: config `/etc/reaction` (BSD/illumos also search `/usr/local/etc/reaction`), state `/var/lib/reaction`, socket `/run/reaction/reaction.sock`.
- Firewall plugins need host networking and `CAP_NET_ADMIN`; iptables must use the nft backend.

## Conventions

- Config files use `.yml`, `.yaml`, `.json` or `.jsonnet`. Inside a config directory, top-level files with those extensions are loaded in filename order; files starting with `.` or `_` are ignored, and permission checks apply to directories and files.
- Keep builds reproducible with `--locked`.
- `n_nodes_simultaneous_startup` is ignored because it binds a fixed block of 15 ports that can collide with local services.
- Inherited configuration and CLI documentation lives upstream; this file documents only repository-specific contracts.
- `README.md` presents this fork first. Preserve upstream attribution, the AGPL license and the upstream copyright statement; upstream background and community material may be condensed or moved to a clearly marked section, but must not be presented as this fork's own or used to direct users to upstream downloads.

## Development and contribution rules

This section is the authoritative contributor/AI workflow for this fork. It applies to code, tests and documentation.

### Before starting work

- Read this file, `ARCHITECTURE.md` and `docs/RUNTIME_CONTRACT.md` before changing runtime behavior.
- Document precedence: `AGENTS.md` > `docs/RUNTIME_CONTRACT.md` > `ARCHITECTURE.md` > upstream documentation.

### Documentation rules

- Documentation and code comments describe current behavior and contracts, not development history or decision process.
- Stable contracts describe long-term behavior. Development-status records do not belong in repository documentation.
- Keep documentation concise and high-signal: record only information needed to understand or change the project. Do not record user dialogue, decision history from discussion or unrelated details.
- Repository-specific user-facing behavior changes update `README.md` and `CHANGELOG.md`; inherited configuration/CLI reference remains upstream.
- Plugin-specific behavior and options live in `plugins/reaction-plugin-*/README.md`; consult them only when working on that plugin.
- Contract changes must update this file in the same change.

### Formatting

- Rust code is formatted with `cargo fmt --all` using the pinned toolchain.
- YAML files are formatted with `yamlfmt` and the repository `.yamlfmt` configuration.
- Run `cargo fmt --all -- --check` and `yamlfmt -lint .` to verify formatting; run `cargo fmt --all` and `yamlfmt .` to apply it.
- Formatting must not change runtime behavior or configuration semantics.

### Test requirements

- Every behavior change needs a test in the nearest relevant module.
- A new plugin needs unit tests with an in-process mock of its external dependency, plus at least one integration test configuration under `tests/test-conf/`.
- Tests must not require external services by default. If an external service is unavoidable, isolate it behind a feature flag or provide a mock.
- Test names describe the behavior being verified, not implementation details.

### Git workflow

- Branch from `main`; keep one logical change per commit.
- Branch names: `feat/`, `fix/`, `docs/`, `test/`, `refactor/` or `chore/` followed by a short description. Release versions are recorded with tags, not release branches.
- Release tags use `vX.Y.Z`; do not create release branches.
- Rebase onto `main` before opening a pull request. Do not force-push shared branches.

#### Commit messages

- Use Conventional Commits in `<type>(<scope>): <subject>` format. `type` is required; `scope` is optional.
- The subject line contains `<type>`, optional `(<scope>)`, and `<subject>`, and is at most 72 characters total.
- Write the subject in English and imperative mood with a base-form verb. Keep `type` and `scope` lowercase and do not end the subject with a period. Describe the actual change concisely; avoid vague or low-information subjects.
- Use a short, meaningful lowercase `scope` that follows existing project naming and identifies the affected component. Omit it when no scope adds meaning.

Commit types:

- `feat`: Introduce new functionality or capabilities.
- `fix`: Correct a bug or unintended behavior.
- `refactor`: Restructure code without intentionally changing external behavior.
- `perf`: Improve performance.
- `docs`: Add or modify documentation.
- `test`: Add or modify tests.
- `build`: Change build configuration or build tooling.
- `ci`: Change CI/CD configuration or pipelines.
- `chore`: Perform maintenance that does not fit other categories.
- `style`: Make non-functional formatting or style changes.
- `revert`: Revert a previous commit.

Choose the type that best matches the primary purpose of the change. Do not force a type or combine multiple primary types in one message.

- The body is optional. When present, it explains the technical reason, actual behavior change or user-visible impact, focusing on what changed and why. Keep it concise, objective and accurate. Lists are acceptable for multiple related details of the same logical change; wrap lines at about 72 characters where practical.
- Before generating a commit message, AI assistants must inspect `git status --short` and `git diff --cached`.
- Verify that all staged changes belong to the intended commit. Do not include unrelated staged changes.
- Base the message exclusively on the changes included in the commit, not unstaged or untracked files, and not on task descriptions, user conversations, issues, PR text or earlier commits.
- Describe only code, architecture, behavior, configuration, tests or documentation actually delivered by the commit. Do not present planned work as implemented, invent compatibility or performance claims, or attribute pre-existing behavior to the commit.
- Do not claim tests passed unless they were actually executed and their results were verified. Do not invent verification completion or coverage improvements.
- Do not include release status, release or administrative preparation, version planning, tag decisions, changelog placement rationale, review, approval or communication processes, follow-up wording edits, administrative decisions, user conversations, AI transcripts, prompt history, generated logs, temporary or unrelated files, earlier commit context, unrelated historical explanations, future implementation plans or unrelated work. These exclusions apply even when such content appears in a conversation, issue or PR.
- Use version numbers only to identify delivered behavior or real dependency, API, protocol or compatibility requirements. Do not use them to explain release decisions or changelog placement, and do not invent constraints.
- Footer rules: use `Refs: #123` for a related issue. Use `Closes: #123` or `Fixes: #123` only when the commit actually resolves that issue. Add no unrelated metadata or administrative notes.
- Use `BREAKING CHANGE:` in the footer only when the commit introduces an incompatible change. Describe the affected contract and migration requirements when applicable.

### Pull requests

Describe:

1. the problem or motivation;
2. the behavior change;
3. tests added or updated;
4. documentation updated;
5. commands run locally.

Link the related issue and keep the pull request focused on one logical change.

## Commands

```shell
cargo build --locked --release --workspace
cargo test --locked --workspace
cargo run -- test-config -c <path>
cargo fmt --all -- --check
cargo fmt --all
yamlfmt -lint .
yamlfmt .
docker build --check -f Dockerfile.release .
docker build -f Dockerfile.release -t reaction .
```

The full test suite requires `libipset-dev` and `libnftables-dev`. The Rust toolchain is pinned in `rust-toolchain.toml`. CI gates are defined in `.github/workflows/ci.yml`; runtime contracts are in `docs/RUNTIME_CONTRACT.md`.
