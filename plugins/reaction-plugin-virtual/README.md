# reaction-plugin-virtual

`virtual` provides in-process streams that can be fed by `virtual` actions. It is useful for chaining filters or for turning a match into a synthetic log line without an external command, file or socket. A typical use is a second-level stream that applies a longer ban to repeat offenders.

## Contract with reaction core

- `manifest()` advertises one stream type and one action type, both named `virtual`.
- Top-level plugin `options` are not allowed; omit `options` from the plugin entry.
- `load_config()` validates stream and action options and creates the channels. It starts action tasks but does not wait for them.
- `start()` and `close()` are no-ops. The plugin has no external process, network socket or persistent state.
- stdin/stdout are reserved for remoc.

## Requirements

- The plugin path must be absolute.
- A virtual stream must be paired with at least one standalone stream elsewhere in the configuration. Virtual streams are marked non-standalone, so the daemon does not wait for them and exits when no standalone stream remains.
- `to` must name a virtual stream configured in the same plugin entry.

## Configuration

```yaml
patterns:
  ip:
    type: ip

plugins:
  virtual:
    path: /usr/bin/reaction-plugin-virtual

streams:
  ssh:
    cmd: ['journalctl', '-n0', '-fu', 'sshd.service']
    filters:
      failedlogin:
        regex: ['Failed password for .* from <ip>']
        actions:
          relay:
            type: virtual
            options:
              send: 'ssh ban <ip>'
              to: events

  events:
    type: virtual
    options: {}
    filters:
      ban:
        regex: ['^ssh ban <ip>$']
        actions:
          log:
            cmd: ['logger', 'blocked <ip>']
```

### Stream options

Virtual streams take no options. Use `options: {}` or omit the value entirely; any non-empty stream configuration is rejected. Duplicate virtual stream names are rejected.

### Action options

| Option | Default | Description |
| --- | --- | --- |
| `send` | required | Line template sent to the target stream. `<name>` placeholders are replaced with values from the filter's patterns. |
| `to` | required | Name of the virtual stream that receives the generated line. |

Unknown action options are rejected. Placeholders whose names are not filter patterns are left as literal text.

## Runtime behavior

- Each action substitution uses the match values from its triggering event.
- The forwarded line keeps the event time, so `retryperiod` and delayed actions in the target stream use the original action time.
- An action may target any virtual stream, including its own source stream. Avoid loops where a generated line matches the filter that produced it.
- Virtual streams do not keep the daemon alive by themselves because they are non-standalone.

## Testing

```shell
cargo test --locked -p reaction-plugin-virtual
cargo test --locked --workspace
```

Unit tests cover stream and action validation, line templating, forwarding with the original event time, and non-standalone stream metadata.
