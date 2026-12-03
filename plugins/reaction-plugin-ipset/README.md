# reaction-plugin-ipset

`ipset` is an action-only plugin that maintains Linux `ipset` sets and inserts matching rules into iptables/ip6tables chains. It is intended for host firewall deployments where reaction adds or removes IPs or CIDRs in existing chains. A common pattern is to use a distinct logical `set` for each filter so bans from different filters do not conflict.

## Contract with reaction core

- `manifest()` advertises no stream types and one action type, `ipset`.
- Top-level plugin `options` are not allowed; omit `options` from the plugin entry.
- `load_config()` validates actions, resolves the IP pattern and merges set options by logical set name. It does not change firewall state.
- `start()` creates the configured sets and inserts their rules. A failed command aborts startup and rolls back partial changes.
- `close()` removes the inserted rules and destroys the managed sets.
- A command failure during an action is logged to stderr with an `ERROR ` prefix and stops that action task.
- stdin/stdout are reserved for remoc. Runtime logs go to stderr with `DEBUG `, `INFO ` or `ERROR ` prefixes.

## Requirements

- `ipset`, `iptables` and `ip6tables` must be available. Use the nft backend for iptables, as required by this repository's firewall deployment contract.
- Host networking and `CAP_NET_ADMIN` are required in a container. Set `systemd: false` in the plugin configuration because `run0` is unavailable there.
- The plugin path must be absolute.
- Do not share managed set names with other software: the plugin destroys them during cleanup on failed startup and on shutdown.

## Configuration

```yaml
patterns:
  ip:
    type: ip

plugins:
  ipset:
    path: /usr/bin/reaction-plugin-ipset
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
            type: ipset
            options:
              set: reactionban
              version: ip
              chains: ['INPUT', 'FORWARD']
              target: DROP
          unban:
            after: 24h
            type: ipset
            options:
              set: reactionban
              action: del
```

### Action options

| Option | Default | Description |
| --- | --- | --- |
| `set` | required | Logical set name. Actions using the same name share one set configuration. |
| `pattern` | `ip` | Filter pattern holding the IP or CIDR. The pattern must exist in the filter. |
| `action` | `add` | `add` or `del`. |

Set options below are accepted directly in action options because they are flattened into the action configuration.

### Set options

| Option | Default | Description |
| --- | --- | --- |
| `version` | `ip` | `ip` creates `<set>v4` and `<set>v6`; `ipv4` or `ipv6` creates one set with the exact name. |
| `chains` | `['INPUT', 'FORWARD']` | iptables/ip6tables chains in which to insert and remove rules. An empty list creates sets without rules. |
| `timeout` | none | Kernel-side entry lifetime, using reaction duration syntax. Limited to `u32::MAX` seconds (about 49,000 days). |
| `target` | `DROP` | Value passed to iptables as `-j`; it must name a valid target or user-defined chain at runtime. |

Options from all actions using one logical set are merged. If two actions specify different values for the same set option, configuration loading fails.

## Runtime behavior

- The selected `version` determines the actual set names. With `version: ip`, an address containing `:` is added to the IPv6 set; other addresses are added to the IPv4 set.
- IP and CIDR strings accepted by `ipset` are added to or removed from the set as supplied.
- Rules are inserted at the head of each configured chain with `iptables -I` or `ip6tables -I` and later removed with `-D`.
- A configured `timeout` lets the kernel expire entries. Such entries are not represented in reaction's state, so `reaction show` and `reaction flush` cannot manage them. For temporary bans that remain visible to the CLI, use a delayed `action: del` as in the example.
- The plugin does not persist state. Sets and rules are recreated on every startup.

## Testing

```shell
cargo test --locked -p reaction-plugin-ipset
cargo test --locked --workspace
```

Unit tests cover configuration validation and option merging. The integration test that exercises real ipset and iptables rules is ignored by default because it requires `CAP_NET_ADMIN`.
