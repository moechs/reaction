# reaction-plugin-hostfw

`hostfw` is an action-only plugin that owns one nftables table and manages its sets, rules and file-backed IP lists. It is intended for host firewall deployments where reaction must ban IPs and maintain whitelist-like sets without external shell scripts or input streams.

The plugin supports nftables only. Traditional iptables and iptables-legacy are rejected at startup.

## Requirements

- Host networking and `CAP_NET_ADMIN` when running in a container.
- `systemd: false` in plugin configuration when running in a container.
- `iptables` and `ip6tables`, when installed, must use the `nf_tables` backend.
- nftables 1.0.6 or newer, including the version shipped by Debian Bookworm. The plugin does not use the `destroy` command introduced in 1.0.7.
- At least one `type: hostfw` action in the configuration; reaction passes top-level plugin options only when the plugin is referenced by an action.

## Container deployment

See [`docker-compose.example.yml`](../../docker-compose.example.yml) for a minimal Compose setup. For `hostfw`, keep host networking, `NET_ADMIN` and `systemd: false`, mount the configuration directory read-only at `/etc/reaction`, and mount a writable state directory at `/var/lib/reaction`.

Ban state remains available through the standard CLI:

```shell
docker exec reaction reaction show
docker exec reaction reaction flush
docker exec reaction reaction flush ip='^192\.0\.2\.10$'
```

Multiple streams can reference the same plugin. Action options are per action; top-level plugin options are read when the plugin is first referenced.

## Configuration

A minimal example is shown below. It only creates ban sets and drops addresses matched by the action; it does not change the host firewall policy. For a fully commented example containing every hostfw default and a restrictive `policy drop` setup, see [FULL_CONFIG_EXAMPLE.md](FULL_CONFIG_EXAMPLE.md).

```yaml
patterns:
  ip:
    type: ip

plugins:
  hostfw:
    path: /usr/bin/reaction-plugin-hostfw
    systemd: false
    options:
      table:
        family: inet
        name: hostfw
      watch:
        debounce: 2s
        settle_delay: 1s
      sets:
        bans: {}
      ruleset: |
        chain input {
          type filter hook input priority 0; policy accept;
          ip saddr @bans4 drop
          ip6 saddr @bans6 drop
        }

streams:
  ssh:
    cmd: ["journalctl", "-n0", "-fu", "sshd.service"]
    filters:
      failedlogin:
        regex: ["Failed password for .* from <ip>"]
        retry: 3
        retryperiod: 1d
        actions:
          ban:
            type: hostfw
          unban:
            after: 24h
            type: hostfw
            options:
              op: delete
```

### Top-level options

| Option | Default | Meaning |
|---|---|---|
| `backend` | `nftables` | Only supported value. |
| `table.family` | `inet` | Only supported value. |
| `table.name` | `hostfw` | Table owned by the plugin. |
| `fail_open` | `delete_table` | `delete_table` or `keep`; applies when post-apply verification finds a real mismatch. `delete_table` attempts cleanup and reports any failure. Verification read errors keep the table. |
| `force_overwrite` | `false` | Replace an existing managed table with `delete table`. When false, a compatible existing table is adopted without rewriting its rules; file-backed sets are synchronized at startup. An incompatible table is a startup error. |
| `cleanup_on_close` | `true` | Delete the managed table, including an adopted table, on shutdown. |
| `validation.invalid_line_policy` | `skip` | `skip` or `reject` for invalid list lines. |
| `validation.dangerous_entry_policy` | `skip` | `skip` or `reject` for `/0` entries. |
| `validation.max_invalid_lines` | `10` | Reject a candidate when skipped invalid, dangerous, or family-mismatched entries exceed this number. |
| `validation.min_valid_entries` | `1` | Minimum valid entries required in a candidate list. |
| `validation.max_shrink_percent` | `20` | Reject a candidate whose covered address count shrinks more than this percentage in either address family; aggregation into fewer entries is not a shrink. |
| `validation.max_entries` | `100000` | Maximum merged elements loaded from a list file into one logical set; dynamic ban entries are not capped. |
| `validation.max_line_bytes` | `65536` | Maximum bytes per list line. |
| `watch.debounce` | `2s` | Window used to merge save events. |
| `watch.settle_delay` | `1s` | Stability window before reading a changed file. |
| `watch.poll_interval` | `5s` | Polling interval; polling runs alongside notify events and is the fallback when events are unavailable. |
| `watch.retry_delay` | `5s` | Retry delay while a file is unstable. |
| `watch.wait_for_file` | `true` | Wait for missing files instead of failing startup. A missing file is loaded later only when the set has `watch: true`. |
| `sets` | `{}` | Declared sets. |
| `ruleset` | `""` | Raw nft chains and rules, without a `table` declaration. |

### Set options

| Option | Default | Meaning |
|---|---|---|
| `version` | `ip` | `ip` creates `<name>4` and `<name>6`; `ipv4`/`ipv6` create one set with the exact name. |
| `flags` | `[interval]` | nft set flags; must not be empty. Allowed values are `constant`, `dynamic`, `interval` and `timeout`. CIDR entries require `interval`. |
| `file` | none | File source; makes the set file-backed. |
| `watch` | `false` | Watch a file-backed set for changes. |
| `timeout` | none | nft set timeout. |

Set names must start with an ASCII letter and contain only letters, digits and `_`. Generated names must be unique.

### Action options

| Option | Default | Meaning |
|---|---|---|
| `op` | `add` | `add`, `delete` or `reload`. |
| `set` | `bans` | Logical set name. `add`/`delete` cannot target a file-backed set. |
| `pattern` | `ip` | Pattern holding the IP or CIDR for `add`/`delete`. |
| `set_from` | none | Optional pattern holding a file-backed set name for `reload`. |

For `version: ip`, `add`/`delete` automatically target `<set>4` or `<set>6` according to the matched address family. A family that the set does not support is logged as an error and skipped.

## List files

List files accept bare IPs and CIDRs. Comments after `#`, blank lines, BOM and CRLF are handled. Addresses are normalized to their network, split by address family, sorted, deduplicated and merged when ranges overlap or are adjacent. Single addresses are emitted as one IP; larger ranges are emitted as `start-end`. List files must be regular files, must not be symlinks, and must not be writable by group or others.

`/0` entries, ranges that merge to a full IPv4 or IPv6 address space, and malformed lines are skipped by default. Use the validation policies to reject the whole candidate instead. Bare IPs are valid and treated as `/32` or `/128`. Domain names, address ranges and IPv6 zone IDs are not supported.

Parsing and interval merging are `O(n log n)` in the number of entries; rendering and nft command generation are `O(n)`. The generated script is held in memory once per startup or reload. `validation.max_entries` bounds the size of list-file loads, not dynamic ban entries; raise it only when a deliberately larger list file is required.

## Runtime behavior

At startup the plugin checks the nftables backend and parses initial list files. If the managed table already exists and `force_overwrite` is false, the plugin adopts it without rewriting its rules. It checks that the declared sets, configured rule statements and configured `policy drop` are present, then synchronizes file-backed sets from the current list files. This is a presence check, not a full semantic diff of the ruleset. Configured and observed rules are compared as normalized tokens, so multiline inline sets and maps do not mismatch on separators or line continuations. An explicit packet burst equal to nftables' default of `5 packets` is treated as equivalent to an omitted burst. An incompatible existing table aborts startup with an error asking for `force_overwrite: true`. When the table is absent, or when `force_overwrite` is true, the plugin renders the table, sets, ruleset and initial elements, dry-runs the complete script, applies it as one nftables batch and verifies the result. An existing table is removed with `delete table` inside the same batch when it is being replaced. A failed dry-run or apply aborts reaction startup. A confirmed post-apply mismatch attempts `fail_open: delete_table` cleanup, reports any cleanup failure, and aborts startup. If nftables state cannot be read during verification, the table is kept and startup aborts without fail-open cleanup.

Large lists are normalized in memory and rendered as chunked `add element` statements inside the same batch as the table and ruleset. Rendering and reloads use 1024 elements per statement, keeping command size bounded for lists with tens of thousands of entries. `validation.max_entries` caps merged elements loaded from list files, not dynamic ban entries.

`close_write` and `moved_to` on the target path are treated as save-complete events. `create`, `delete`, `moved_from` and other intermediate events schedule a delayed check; files other than the configured target, such as editor swap files, are ignored. The plugin waits for debounce, settle time and a stable file signature before parsing. Polling runs alongside notify events and is the fallback when events are unavailable. A reload updates all generated sets of one logical set in a single batch and never replays the ruleset. If parsing or validation fails, no write is attempted. If apply or verification fails, the plugin attempts to restore the last-known-good set contents and does not delete the table; a rollback failure is logged and cannot be guaranteed.

All plugin writes are serialized through one control task. The plugin logs to stderr with `INFO `, `WARN ` and `ERROR ` prefixes; stdin and stdout are reserved for the reaction plugin protocol.
