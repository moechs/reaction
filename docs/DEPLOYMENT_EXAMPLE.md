# Docker Compose deployment example

This example deploys reaction with Docker Compose using three plugins: `container` reads nginx logs through the Docker Engine API, `hostfw` maintains the host firewall and ban sets, and `cluster` propagates bans between reaction nodes.

It is **environment-specific**. The minimal examples in the plugin READMEs are environment-neutral; the settings below assume the Compose setup described here. Public keys and IP addresses are placeholders and must be replaced before use.

## Compose requirements

- Use `network_mode: host`, `cap_add: [NET_ADMIN]` and `systemd: false`. Plugins run without `run0` inside containers, so `systemd: false` is required for every plugin in the configuration.
- Mount the configuration directory read-only at `/etc/reaction` and a writable state directory at `/var/lib/reaction`, as in [`docker-compose.example.yml`](../docker-compose.example.yml).
- The `hostfw` list files under `/etc/reaction/lists/` must be readable by reaction when present. Missing files are tolerated by default (`watch.wait_for_file: true`) and loaded when they appear; `allow`, `deny` and `cn` are watched for changes.
- The `container` plugin reads logs through the Engine API, not `/var/lib/docker/containers`. To use the example as written, mount the Docker socket in Compose:

  ```yaml
  volumes:
    - /var/run/docker.sock:/var/run/docker.sock
  ```

  Socket access is root-equivalent and `:ro` does not restrict the API. Prefer a restricted proxy allowing only `/containers/json`, `/events`, `/containers/{id}/logs` and `/containers/{id}/json`, then set `docker.host` to that proxy endpoint.

- `force_overwrite: true` makes `hostfw` replace an existing `hostfw` table on startup. Use it only when reaction is intended to own that table.
- This ruleset is a deployment policy, not the hostfw default configuration. It uses a strict `policy drop`: the `allow` list is the IP whitelist, `deny` and `bans` are explicit blacklists, and new web traffic on ports 80/443/8080 is accepted only from the `cn` lists. `autoban` is a dynamic set: excessive new-connection rates add entries automatically, with one-day entries for sustained rates and 10-second entries for bursts. For all hostfw defaults and a different restrictive ruleset, see [`FULL_CONFIG_EXAMPLE.md`](../plugins/reaction-plugin-hostfw/FULL_CONFIG_EXAMPLE.md).

## Cluster bootstrap

Start with `nodes: []`. On the first load, `cluster` generates `secret_key_cluster_events.txt` in the plugin's state directory and prints:

```text
INFO public key of this node for cluster cluster_events: <key>
```

After every node has published its key, replace `nodes: []` with the commented peer list and restart all nodes. The same list can be deployed to every node because entries matching the local public key are ignored. Keep the secret key files across restarts. See [`reaction-plugin-cluster`'s README](../plugins/reaction-plugin-cluster/README.md) for the full key contract.

## Configuration

```yaml
patterns:
  ip:
    type: ip

plugins:
  cluster:
    path: /usr/bin/reaction-plugin-cluster
    systemd: false  # required in containers
  container:
    path: /usr/bin/reaction-plugin-container
    systemd: false  # required in containers
    options:
      reconnect_delay: 5s
      wait_for_runtime: true
      docker:
        host: 'unix:///var/run/docker.sock'  # mount the socket or use a restricted proxy
  hostfw:
    path: /usr/bin/reaction-plugin-hostfw
    systemd: false  # required in containers
    options:
      force_overwrite: true
      validation:
        invalid_line_policy: skip
        dangerous_entry_policy: skip
        max_invalid_lines: 10
        min_valid_entries: 1
        max_shrink_percent: 20
        max_entries: 100000
        max_line_bytes: 65536
      watch:
        debounce: 2s
        settle_delay: 1s
      sets:
        allow:
          file: /etc/reaction/lists/allow.list
          watch: true
        deny:
          file: /etc/reaction/lists/deny.list
          watch: true
        cn:
          file: /etc/reaction/lists/cn.list
          watch: true
        autoban:
          flags: [dynamic, timeout]  # entries added by the ruleset, expiring automatically
          timeout: 1d
        bans: {}
      ruleset: |
        chain inbound_ipv4 {
          icmp type echo-request limit rate 1/second accept
          icmp type echo-request drop
        }
        chain inbound_ipv6 {
          icmpv6 type { nd-router-advert, nd-neighbor-solicit, nd-neighbor-advert } accept
          icmpv6 type echo-request limit rate 1/second accept
          icmpv6 type echo-request drop
        }
        chain input {
          type filter hook input priority -10; policy drop;
          iifname "lo" accept
          ip saddr @allow4 accept
          ip6 saddr @allow6 accept
          ct state invalid drop
          ip saddr @deny4 drop
          ip6 saddr @deny6 drop
          ip saddr @bans4 drop
          ip6 saddr @bans6 drop
          tcp dport { 80, 443, 8080 } ct count over 10000 drop
          tcp dport { 80, 443, 8080 } meter meter-v4-max-connections size 65535 { ip saddr ct count over 50 } drop
          tcp dport { 80, 443, 8080 } meter meter-v6-max-connections size 65535 { ip6 saddr ct count over 50 } drop
          tcp dport { 80, 443, 8080 } ct state new meter meter-v4-newconn-rate-minute size 65535 { ip saddr limit rate over 200/minute burst 103 packets } add @autoban4 { ip saddr timeout 1d }
          tcp dport { 80, 443, 8080 } ct state new meter meter-v6-newconn-rate-minute size 65535 { ip6 saddr limit rate over 200/minute burst 103 packets } add @autoban6 { ip6 saddr timeout 1d }
          tcp dport { 80, 443, 8080 } ct state new meter meter-v4-newconn-rate-second size 65535 { ip saddr limit rate over 20/second burst 13 packets } add @autoban4 { ip saddr timeout 10s }
          tcp dport { 80, 443, 8080 } ct state new meter meter-v6-newconn-rate-second size 65535 { ip6 saddr limit rate over 20/second burst 13 packets } add @autoban6 { ip6 saddr timeout 10s }
          meta protocol vmap { ip : jump inbound_ipv4, ip6 : jump inbound_ipv6 }
          ct state established,related accept
          ip saddr @cn4 tcp dport { 80, 443, 8080 } accept
          ip6 saddr @cn6 tcp dport { 80, 443, 8080 } accept
        }

streams:
  nginx:
    type: docker
    options:
      match:
        names:
          - nginx
      sources:
        - stdout
        - stderr
      since: 1m
      timestamp: receive
      max_line_bytes: 65536

    filters:
      bad_request:
        regex:
          - '"remote_addr": "<ip>".*"status": 40[0-4],'
          - '"client_ip":"<ip>".*"http_code":403,'
        retry: 3
        retryperiod: 1h
        actions:
          ban_local:
            type: hostfw
            options:
              op: add
              set: bans

          unban_local:
            after: 24h
            type: hostfw
            options:
              op: delete
              set: bans

          to_peers:
            type: cluster_send
            options:
              send: 'ban <ip>'
              to: cluster_events
              self: false  # the detecting node already bans locally

  cluster_events:
    type: cluster
    options:
      listen_port: 4160  # reachable over UDP on every node
      bind_ipv4: 0.0.0.0
      bind_ipv6: '::'
      nodes: []
      # `nodes: []` is accepted only while secret_key_cluster_events.txt does
      # not exist yet. The plugin then generates the key and prints
      # "INFO public key of this node for cluster cluster_events: <key>".
      # After every node has published its public key, replace `nodes: []`
      # with the peer list below and restart.
      #nodes:
      #  - public_key: '<peer-a-public-key>'
      #    addresses:
      #      - '192.0.2.11:4160'
      #  - public_key: '<peer-b-public-key>'
      #    addresses:
      #      - '192.0.2.12:4160'
      message_timeout: 30m

    filters:
      peer_ban:
        regex:
          - '^ban <ip>$'
        actions:
          ban_from_peer:
            type: hostfw
            options:
              op: add
              set: bans

          unban_from_peer:
            after: 24h
            type: hostfw
            options:
              op: delete
              set: bans
```
