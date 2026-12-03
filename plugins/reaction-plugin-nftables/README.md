# reaction-plugin-nftables

`nftables` is an action-only plugin that maintains IP sets, base chains and rules in one fixed `inet reaction` nftables table. It uses libnftables directly and does not execute the `nft` command. Like the ipset plugin, it is often used with one logical `set` per filter to avoid conflicts between filters.

## Contract with reaction core

- `manifest()` advertises no stream types and one action type, `nftables`.
- Top-level plugin `options` are not allowed; omit `options` from the plugin entry.
- `load_config()` validates actions, resolves the IP pattern and merges set options by logical set name. It does not change firewall state.
- `start()` applies one nftables batch containing the table, base chains, sets and rules. A failed batch aborts startup.
- `close()` deletes the whole `inet reaction` table.
- Action failures are logged to stderr with an `ERROR ` prefix and do not stop the action task.
- stdin/stdout are reserved for remoc. Runtime logs go to stderr with `DEBUG ` or `ERROR ` prefixes.

## Requirements

- `libnftables1` must be available at runtime.
- Host networking and `CAP_NET_ADMIN` are required in a container. Set `systemd: false` in the plugin configuration because `run0` is unavailable there.
- The plugin path must be absolute.
- The `inet reaction` table belongs to this plugin. Do not put unrelated rules there; they will be deleted when the plugin closes.

## Configuration

```yaml
patterns:
  ip:
    type: ip

plugins:
  nftables:
    path: /usr/bin/reaction-plugin-nftables
    systemd: false

streams:
  ssh:
    cmd: ['journalctl', '-n0', '-fu', 'sshd.service']
    filters:
      failedlogin:
        regex: ['Failed password for .* from <ip>']
        retry: 3
        retryperiod: 1d
        actions:
          ban:
            type: nftables
            options:
              set: reactionban
              version: ip
              hooks: ['input', 'forward']
              target: drop
          unban:
            after: 24h
            type: nftables
            options:
              set: reactionban
              action: delete
```

### Action options

| Option | Default | Description |
| --- | --- | --- |
| `set` | required | Logical set name. Actions using the same name share one set configuration. |
| `pattern` | `ip` | Filter pattern holding the IP or CIDR. The pattern must exist in the filter. |
| `action` | `add` | `add`, `delete` or the alias `del`. |

Set options below are accepted directly in action options because they are flattened into the action configuration.

### Set options

| Option | Default | Description |
| --- | --- | --- |
| `version` | `ip` | `ip` creates `<set>v4` and `<set>v6`; `ipv4` or `ipv6` creates one set with the exact name. |
| `hooks` | `['input', 'forward']` | Lowercase netfilter hooks for the base chains: `ingress`, `prerouting`, `forward`, `input`, `output`, `postrouting` or `egress`. An empty list creates sets without rules. |
| `timeout` | none | Kernel-side entry lifetime, using reaction duration syntax. Limited to `u32::MAX` seconds (about 49,000 days). |
| `target` | `drop` | Statement applied on a source-address match: `accept`, `drop`, `continue` or `return`. |

The field is `hooks`, not `chains`, and hook and target values are lowercase. Options from all actions using one logical set are merged; conflicting values for the same set option fail configuration loading.

## Runtime behavior

- Startup creates one filter base chain at priority `0` for each configured hook, then creates sets and rules in `inet reaction`.
- Sets use the `interval` flag; the `timeout` flag is added when `timeout` is configured.
- Each rule matches `ip saddr` or `ip6 saddr` against the corresponding set and applies the configured target.
- With `version: ip`, an address containing `:` is added to the IPv6 set; other addresses are added to the IPv4 set. CIDRs are sent to nftables as prefix expressions.
- A configured `timeout` lets the kernel expire entries. Such entries are not represented in reaction's state, so `reaction show` and `reaction flush` cannot manage them. For temporary bans that remain visible to the CLI, use a delayed `delete` action as in the example.
- Startup applies the table, chains, sets and rules as one nftables batch; shutdown deletes the whole table. The plugin does not keep its own state database.

## Testing

```shell
cargo test --locked -p reaction-plugin-nftables
cargo test --locked --workspace
```

Unit tests cover configuration validation and per-set option merging without requiring an external nftables service.
