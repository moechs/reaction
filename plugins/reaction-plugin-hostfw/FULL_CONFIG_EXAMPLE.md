# hostfw Full Configuration Example

This document shows a complete example containing every hostfw default and the common optional parameters. For a minimal configuration, see [README.md](README.md).

Notes:

- This example uses a restrictive `policy drop` host firewall. For a ban-only setup that leaves the existing policy unchanged, use the minimal example in [README.md](README.md).
- hostfw supports nftables only; legacy iptables aborts startup.
- Top-level `options` reach the plugin only when at least one `type: hostfw` action appears in the configuration.
- `ban`/`unban` do not need separate IPv4 and IPv6 actions. The plugin selects `<set>4` or `<set>6` from the matched address family.
- Explicit values below are the current defaults. Commented-out alternatives are optional settings.

## Complete YAML

```yaml
patterns:
  ip:
    type: ip

  # Used by the optional manual reload filter below.
  list_name:
    regex: 'lan|cn'

plugins:
  hostfw:
    path: /usr/bin/reaction-plugin-hostfw
    systemd: false
    options:
      # Only supported value. Any other value fails configuration validation.
      backend: nftables

      # The single nftables table owned by this plugin.
      table:
        family: inet # Only supported value.
        name: hostfw

      # Action when post-apply verification finds a real mismatch: delete_table
      # (default) or keep. delete_table attempts to delete the managed table and
      # reports any cleanup failure. Verification read errors keep the table.
      fail_open: delete_table

      # By default, a compatible existing table is adopted without rewriting its
      # rules; file-backed sets are synchronized from the current list files.
      # force_overwrite: true  # Optional: explicitly destroy and recreate the table

      # Delete the managed table, including an adopted table, when the plugin closes.
      cleanup_on_close: true

      validation:
        # Invalid lines are skipped by default. Use reject to reject the whole
        # candidate list when any invalid line is found.
        invalid_line_policy: skip

        # /0 entries and ranges that merge to a full address space are skipped
        # by default. Use reject to reject the whole candidate list when such an
        # entry is found.
        dangerous_entry_policy: skip

        # Reject a candidate when skipped invalid, dangerous, or
        # family-mismatched entries exceed this number. Use null to disable.
        max_invalid_lines: 10

        # A candidate list must contain at least this many valid entries.
        min_valid_entries: 1

        # Reject a runtime candidate whose covered address count shrinks by more
        # than this percentage compared with the last-known-good snapshot.
        # Aggregation into fewer entries is not a shrink. Use null to disable.
        max_shrink_percent: 20

        # Maximum number of merged elements loaded from a list file into one
        # logical set. Dynamic ban/unban entries are not capped by this setting.
        # Use null to disable the limit.
        max_entries: 100000

        # Maximum bytes per line. Long lines follow invalid_line_policy.
        max_line_bytes: 65536

      watch:
        # Window used to merge save-complete events.
        debounce: 2s

        # Additional stability window after debounce.
        settle_delay: 1s

        # Polling interval when notify events are unavailable, and the fallback
        # check interval during normal operation.
        poll_interval: 5s

        # Retry delay while a file signature is unstable.
        retry_delay: 5s

        # Wait for a missing list file at startup instead of failing. To load
        # the file later, the set must also have watch: true.
        wait_for_file: true

      sets:
        # version: ip generates lan4 and lan6. ipv4/ipv6 generate one set with
        # the exact logical name. Allowed flags: constant, dynamic, interval,
        # timeout. flags must not be empty, and CIDR entries require interval.
        lan:
          version: ip
          flags: [interval]
          file: /etc/reaction/lists/lan.list
          watch: true
          # timeout: 1h # Optional: nft set timeout. Default: none.

        cn:
          version: ip
          flags: [interval]
          file: /etc/reaction/lists/cn.list
          watch: true

        # bans is dynamic and has no file source, so a watcher cannot overwrite it.
        bans:
          version: ip
          flags: [interval]
          # file: /etc/reaction/lists/bans.list # Optional: make the set file-backed. add/delete actions cannot target file-backed sets.
          # watch: false # Optional: watch a file-backed set. Default: false.

      # Raw nft syntax. Do not write a table line or declare sets here.
      # Runtime list reloads never replay the ruleset.
      ruleset: |
        chain input {
          type filter hook input priority -10; policy drop;

          iifname "lo" accept
          iifname "tun*" accept

          ip saddr @lan4 accept
          ip6 saddr @lan6 accept

          ip saddr @bans4 drop
          ip6 saddr @bans6 drop

          ct state established,related accept

          icmpv6 type {
            nd-neighbor-solicit,
            nd-neighbor-advert,
            nd-router-solicit,
            nd-router-advert
          } accept

          ip saddr @cn4 tcp dport { 80, 443, 2018, 21212, 39000-39100 } accept
          ip6 saddr @cn6 tcp dport { 80, 443, 2018, 21212, 39000-39100 } accept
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
            options:
              # add inserts an entry into the set. This is the default.
              op: add
              # Logical set name. Default: bans. With version: ip, the plugin
              # automatically selects bans4 or bans6.
              set: bans
              # Pattern holding the IP or CIDR. This is the default.
              pattern: ip

          unban:
            after: 24h
            type: hostfw
            options:
              # delete removes an entry from the set.
              op: delete
              set: bans
              pattern: ip

      manual_reload:
        # This filter is intended for `reaction trigger`. The list_name pattern
        # is required because trigger commands must specify at least one pattern.
        regex: ["^reload hostfw <list_name>$"]
        actions:
          reload_lists:
            type: hostfw
            options:
              op: reload
              # set names a fallback; set_from selects the set from the trigger pattern.
              set: lan
              set_from: list_name
```

## Manually Triggering a Reload

A reload action is an ordinary reaction action; hostfw does not expose a separate reload command. To run one on demand, trigger the dedicated filter with its `list_name` pattern:

```shell
reaction trigger ssh.manual_reload list_name=lan
```

`trigger STREAM.FILTER NAME=VALUE` creates a synthetic match and schedules all actions in that filter. Keep the reload action in its own filter so a normal ban/unban event does not reload the list.

The `list_name` pattern is defined in the `patterns` section, captured by `<list_name>` in the filter regex, and read by `set_from: list_name`. Valid values in this example are `lan` and `cn`.

## IP Version Selection

- When `bans` is declared as `version: ip`, the plugin generates `bans4` and `bans6`.
- IPv4 matches (for example, `192.0.2.10` or `192.0.2.0/24`) go to `bans4`.
- IPv6 matches (for example, `2001:db8::1` or `2001:db8::/64`) go to `bans6`.
- CIDR bans require the `interval` flag on the target set; it is enabled in the example above.
- If a set is declared as `version: ipv4`, an IPv6 address logs an ERROR and skips the action instead of writing to the wrong set.
- If a set is declared as `version: ipv6`, an IPv4 address is handled the same way.

Implementation: `plugins/reaction-plugin-hostfw/src/action.rs`. Regression tests: `ban_action_sends_add_element_to_the_control_task`, `unban_action_selects_the_ipv6_set`, and `cidr_ban_requires_an_interval_set`.
