# reaction-plugin-file

Text file input plugin for reaction. It follows one file or a set of files matched by a glob and emits each line to a reaction stream. It is a pure input plugin; filtering and actions stay in reaction core.

## Contract with reaction core

- `manifest()` advertises stream type `file` and no action types.
- `load_config()` validates options and creates one `remoc::rch::mpsc::channel` per stream. It does not open files or start tasks.
- `start()` opens configured files and spawns polling watchers. Missing files are retried by default instead of aborting startup.
- `close()` asks the shutdown controller to stop and waits for all tasks.
- Each stream returns `StreamImpl { standalone: true }`. Senders stay alive until `close`.
- Emitted lines are `(String, Duration since UNIX_EPOCH)` with non-decreasing receive timestamps per stream.
- stdin/stdout are reserved for remoc. Runtime logs go to stderr with `DEBUG `, `INFO `, `WARN ` or `ERROR ` prefixes.

## Configuration

```yaml
plugins:
  file:
    path: /usr/bin/reaction-plugin-file
    systemd: false
    options:
      poll_interval: 5s
      retry_delay: 5s
      wait_for_file: true

streams:
  app:
    type: file
    options:
      path: /var/log/app.log
      # or: glob: '/var/log/app/*.log'
      # exclude: ['*.gz']
      start: end
      max_line_bytes: 65536
      strip_cr: true
      strip_ansi: false
    filters:
      failedlogin:
        regex: ['Failed login from <ip>']
        retry: 3
        retryperiod: '6h'
        actions:
          ban:
            cmd: ['iptables', '-w', '-I', 'reaction', '1', '-s', '<ip>', '-j', 'DROP']
```

Plugin options:

| Key | Default | Description |
| --- | --- | --- |
| `poll_interval` | `5s` | Fallback file state check interval; `50ms..=1h`. Filesystem events wake followers immediately. |
| `retry_delay` | `5s` | Delay after a file or IO error; `1ms..=1h`. |
| `wait_for_file` | `true` | Retry missing files instead of aborting startup. When `false`, a missing file or permission error at startup aborts reaction. |

Stream options:

| Key | Default | Description |
| --- | --- | --- |
| `path` | required | Exact file path; mutually exclusive with `glob`. |
| `glob` | required | Glob pattern; mutually exclusive with `path`. |
| `exclude` | `[]` | Glob patterns to exclude; only valid with `glob`. |
| `start` | `end` | `end` ignores content present at plugin startup; `beginning` reads it too. |
| `max_line_bytes` | `65536` | Maximum emitted line length, `1..=1048576`. |
| `strip_cr` | `true` | Remove a trailing `\r` from each line. |
| `strip_ansi` | `false` | Remove ANSI escape sequences from each line. |
| `timestamp` | `receive` | Only receive time is supported. |
| `prefix` | `""` | Prefix for emitted lines. Supports `{path}`, `{file_name}` and `{{` / `}}` escapes; max 4096 bytes. |
| `truncate_detection` | `size` | `size` detects truncation when the file shrinks; `size+mtime` also treats same-size mtime changes as a rewrite. |

Unknown fields are rejected. `path` and `glob` cannot be combined. Stream names cannot contain `.`; this is a core constraint.

## Start position

`start: end` means: ignore content that already exists when the plugin starts. Files discovered later through `glob` are always read from byte 0, because their content is new to the plugin.

`start: beginning` reads existing content from byte 0, then follows appends.

Restart behavior is intentionally simple: the plugin does not persist offsets, so each start applies `start` again. This matches `tail -Fn0` and avoids checkpoint consistency trade-offs.

## File behavior

- A plain append is read from the last read offset.
- `rename + create` rotation is detected by device/inode change. The old file descriptor is drained to EOF first, then the new path is opened from byte 0.
- `copytruncate` is detected when the file becomes shorter than the bytes already read. The buffer is reset and the file is read again from byte 0.
- A deleted file is drained through its open descriptor, then its follower is retired. When the path reappears, it is treated as a new file.
- Lines are emitted only after a trailing `\n`. A partial line at EOF is buffered; rotation, truncation and shutdown discard it.
- Invalid UTF-8 bytes are dropped using `from_utf8_lossy` plus removal of U+FFFD, matching reaction core's command stream behavior.
- Lines longer than `max_line_bytes` are truncated on a UTF-8 character boundary and logged with a throttled warning. A configured `prefix` is included in that budget.
- Only regular files are followed; directories, FIFOs, sockets and devices are rejected at startup.
- The stream channel is bounded. When it is full, that file's follower pauses instead of dropping lines. When a stopped follower must drain a still-full channel, the drained line is dropped with a throttled warning rather than blocking shutdown.
- `truncate_detection: size+mtime` detects same-size rewrites when mtime changes while no new bytes are available. This may duplicate lines if a file is merely touched.
- Paths resolving to the same `(dev, ino)` are deduplicated, so hard links and overlapping glob patterns emit lines only once.

## Known limitations

- In-place same-size rewrites are only detected when `truncate_detection: size+mtime` is enabled.
- A truncate plus rewrite that finishes with a file larger than the last read offset can still be missed between polls.
- NUL bytes are preserved.
- File timestamps inside log lines are not parsed; only receive time is used.
- No read offset is persisted. After a restart, `start` decides whether existing content is skipped or read again.

## Deployment

- The plugin path must be absolute. In containers, set `systemd: false` because `run0` is unavailable.
- Run reaction as a user that can read the configured files. Use absolute file paths: plugins run from `$state_directory/plugin_data/file`, so relative paths would be resolved there, not in reaction's working directory.
- Firewall actions still need host networking and `CAP_NET_ADMIN`; see the repository README.

## Performance

The plugin uses filesystem events as the primary wakeup and keeps polling as a fallback. Events never mutate file state directly: every wakeup still runs the same `stat`-based reconcile, so missed or coalesced events cannot change semantics. Event wakeups also wake existing followers, so appends are read without waiting for the next poll. If an event watcher cannot be created, the plugin logs a warning and continues with polling only.

The default `poll_interval` is `5s`. Metadata IO comes from polling and from every event wakeup; it grows with the number of watched files and glob matches. Lower `poll_interval` only when events are unavailable or unreliable; with events enabled, it is a safety net rather than the primary latency source.

A high-load configuration is available at `bench/file-plugin.yml`:

```shell
chmod 600 bench/file-plugin.yml
./bench/bench.sh bench/file-plugin.yml
```

## Testing

```shell
cargo test --locked -p reaction-plugin-file
cargo test --locked --workspace
cargo build --locked --release --workspace
docker build --check -f Dockerfile.release .
```

Tests use temporary files and directories only; they do not require `tail`, a syslog daemon or a Docker daemon.

## Module layout

```text
plugins/reaction-plugin-file/
├── Cargo.toml
├── README.md
└── src/
    ├── main.rs          # main_loop(Plugin::default())
    ├── plugin.rs        # PluginInfo implementation and stream sinks
    ├── config.rs        # plugin/stream options
    ├── clock.rs         # non-decreasing receive timestamps
    ├── lines.rs         # line normalization
    ├── template.rs      # prefix rendering and validation
    ├── log.rs           # stderr logging with throttling
    ├── follower.rs      # single-file state machine
    ├── backend/
    │   ├── mod.rs
    │   └── polling.rs   # path/glob reconcile and task lifecycle
    └── tests.rs         # temporary-file tests
```

The binary is wired into `Cargo.toml`, `Dockerfile.release` and `release.py`. Repository-wide contracts are in [`AGENTS.md`](../../AGENTS.md); plugin-specific behavior stays in this file.
