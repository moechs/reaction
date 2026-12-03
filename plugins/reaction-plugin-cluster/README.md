# reaction-plugin-cluster

Cluster propagation plugin for reaction. It shares match events between reaction nodes: a `cluster_send` action renders a line from filter patterns and sends it to every configured peer, while a `cluster` stream feeds lines received from peers back into reaction filters. Filtering and actions remain in reaction core.

This plugin is inherited from upstream reaction and is kept in this fork's workspace.

## Contract with reaction core

- `manifest()` advertises stream type `cluster` and action type `cluster_send`.
- `load_config()` validates options, loads or generates the per-stream secret key, prints the node's public key, and creates one `remoc::rch::mpsc` channel per stream and action. It does not bind sockets.
- `start()` opens treedb in the plugin working directory, binds the iroh endpoints and spawns the connection tasks. Database or bind errors abort reaction startup.
- `close()` asks the shutdown controller to stop and waits for tasks registered with it, currently the database task. Connection, action and endpoint tasks observe the shutdown signal but are not awaited individually.
- Each stream returns `StreamImpl { standalone: true }`. Senders stay alive until `close`.
- Emitted lines are `(String, Duration since UNIX_EPOCH)` and carry the time supplied by the originating action.
- stdin/stdout are reserved for remoc. Runtime logs go to stderr with `DEBUG `, `INFO `, `WARN ` or `ERROR ` prefixes.
- Top-level plugin options are not supported; leave them unset or empty.

## How it works

- Each node has an iroh secret key stored as `secret_key_<stream_name>.txt` in the plugin working directory, which is `$state_directory/plugin_data/cluster/`. New files are created with mode `0600`. The corresponding public key is printed as `INFO public key of this node for cluster <stream>: <key>` during `load_config()`; include it in the shared `nodes` list. Self-filtering matches only a public key derived from the local secret key file, so never replace that file with a key generated elsewhere.
- A stream's `nodes` list may include every cluster node, including this node. Entries matching this node's public key are ignored, so all nodes can share the same configuration. Peers are identified by base64url-encoded 32-byte public keys; `addresses` are optional direct `SocketAddr` hints. iroh relays are disabled, so peers normally need to be directly reachable on `listen_port` (UDP).
- Transport is QUIC with ALPN `reaction_cluster_1` and wire protocol version `1`. Each line is framed as `u64 seconds + u32 nanoseconds + u32 length + UTF-8 bytes`; the maximum line size is 64 KiB.
- One connection manager runs per peer. Outbound connections retry with jittered exponential backoff (start 500 ms, factor 1.5, capped at 1 h; 0–20% jitter). Inbound connections are accepted only from public keys listed in the stream configuration. When both sides connect at once, the larger connection id wins.
- An action sends its rendered line to every peer and, when `self: true`, also to the local node's own cluster stream. While a peer is unreachable, messages are queued in treedb (`message_queue_<local_id>_<remote_id>`) and sent oldest first after reconnection. Queued messages older than `message_timeout` are dropped.
- The queue is keyed by the message timestamp. Two messages with exactly the same timestamp for the same peer overwrite one another.

## Configuration

```yaml
patterns:
  ip:
    type: ip

plugins:
  cluster:
    path: /usr/bin/reaction-plugin-cluster
    # No top-level options.

streams:
  ssh:
    cmd: ['journalctl', '-n0', '-fu', 'sshd.service']
    filters:
      failedlogin:
        regex: ['Failed password for .* from <ip>']
        retry: 3
        retryperiod: 6h
        actions:
          to_peers:
            type: cluster_send
            options:
              send: 'ban <ip>'
              to: cluster_events
              self: true

  cluster_events:
    type: cluster
    options:
      listen_port: 4160
      bind_ipv4: 0.0.0.0
      bind_ipv6: '::'
      nodes:
        - public_key: HhVh7ghqpXM9375HZ82OOeB504HBSS25wgug-1vUggY=
          addresses:
            - 192.0.2.10:4160
      message_timeout: 30m
    filters:
      ban:
        regex: ['^ban <ip>$']
        actions:
          local_ban:
            cmd: ['echo', 'ban <ip>']  # replace with the local ban action
```

### Web service bootstrap example

For a shared web-service setup, start each node with `nodes: []`. An empty list is accepted only for the first load, when `secret_key_cluster_events.txt` does not exist yet. After the startup succeeds, find this node's public key in the reaction console:

```text
INFO public key of this node for cluster cluster_events: <local-public-key>
```

Replace `nodes: []` with the public keys and IP addresses of the peer nodes, then restart. The `addresses` entries must be IP addresses with a port, not DNS names.

```yaml
patterns:
  ip:
    type: ip

plugins:
  cluster:
    path: /usr/bin/reaction-plugin-cluster
    systemd: false
  container:
    path: /usr/bin/reaction-plugin-container
    systemd: false
    options:
      reconnect_delay: 5s
      wait_for_runtime: true
      docker:
        host: 'unix:///var/run/docker.sock'
  hostfw:
    path: /usr/bin/reaction-plugin-hostfw
    systemd: false
    options:
      table:
        family: inet
        name: hostfw
      sets:
        bans: {}
      ruleset: |
        chain input {
          type filter hook input priority 0; policy accept;
          ip saddr @bans4 drop
          ip6 saddr @bans6 drop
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
              self: false

  cluster_events:
    type: cluster
    options:
      listen_port: 4160
      nodes: []
      # After the first successful start, replace `nodes: []` with the peers:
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

Stream options:

| Key | Default | Description |
| --- | --- | --- |
| `listen_port` | required | UDP port used for the iroh endpoint. |
| `bind_ipv4` | `0.0.0.0` | IPv4 bind address. Set to `null` to disable IPv4. |
| `bind_ipv6` | `::` | IPv6 bind address. Set to `null` to disable IPv6. |
| `nodes` | required | List of cluster nodes; empty only for the first load that generates the secret key. |
| `message_timeout` | required | Drop queued messages once they are older than this duration, e.g. `30m`. |

At least one of `bind_ipv4` and `bind_ipv6` must be enabled. Stream names cannot contain `.`; this is a core constraint.

Node options:

| Key | Default | Description |
| --- | --- | --- |
| `public_key` | required | Base64url public key of a cluster node. |
| `addresses` | `[]` | Optional direct `SocketAddr` hints for that node. |

Action options:

| Key | Default | Description |
| --- | --- | --- |
| `send` | required | Line template, e.g. `ban <ip>`. `<name>` placeholders are replaced by the filter's pattern values; missing values render as empty. |
| `to` | required | Name of a `cluster` stream declared in the same configuration. An unknown name fails config loading. |
| `self` | `false` | Also send the rendered line to the local node's own `cluster` stream named by `to`. |

### Configuration validation

- Entries matching this node's public key are ignored before duplicate checks, so duplicated local entries are harmless. Duplicate remote peer public keys and reused `listen_port` values are rejected.
- A configuration containing only this node's public key is rejected because no remote peer remains.
- An empty `nodes` list is accepted only for the load that generates `secret_key_<stream_name>.txt`; later loads require at least one remote peer.
- Stream names must not contain `/` or `\` because they are used in the secret key filename.
- A peer without `addresses` is accepted but logs a WARN; relays are disabled, so direct connectivity may fail.
- Public keys may be base64url with or without padding.

Keep the `cluster` stream's filters distinct from the filters that trigger `cluster_send`. If a cluster stream can match its own received lines and send them back to the same cluster, messages will loop.

## Using with `hostfw`

The example above stays independent of any action plugin. A receiving `cluster` stream can run any action, including a core `cmd`. To ban locally with `hostfw` and propagate the same event to peers, put both actions in the detecting filter and give every peer a `cluster` stream whose filter runs `hostfw`.

```yaml
patterns:
  ip:
    type: ip

plugins:
  hostfw:
    path: /usr/bin/reaction-plugin-hostfw
    systemd: false
    options:
      sets:
        bans: {}
      ruleset: |
        chain input {
          type filter hook input priority 0; policy accept;
          ip saddr @bans4 drop
          ip6 saddr @bans6 drop
        }
  cluster:
    path: /usr/bin/reaction-plugin-cluster
    # No top-level options.

streams:
  ssh:
    cmd: ['journalctl', '-n0', '-fu', 'sshd.service']
    filters:
      failedlogin:
        regex: ['Failed password for .* from <ip>']
        retry: 3
        retryperiod: 6h
        actions:
          ban:
            type: hostfw
          to_peers:
            type: cluster_send
            options:
              send: 'ban <ip>'
              to: cluster_events
              self: false

  cluster_events:
    type: cluster
    options:
      listen_port: 4160
      nodes:
        - public_key: <peer-public-key>
          addresses: ['192.0.2.10:4160']
      message_timeout: 30m
    filters:
      peer_ban:
        regex: ['^ban <ip>$']
        actions:
          ban:
            type: hostfw
```

- Keep `self: false` here: the detecting node bans locally through its own `ban` action, and peers ban through their `cluster_events` filter. With `self: true`, the detecting node also receives the rendered line; remove its direct `ban` action unless a duplicate submission is intended.
- reaction schedules every applicable action of a matched filter, so both actions run for the same match. Plugin actions do not wait for completion; do not rely on the local ban finishing before the cluster send.
- See [`reaction-plugin-hostfw`'s README](../reaction-plugin-hostfw/README.md) for hostfw set, rule and deployment requirements.

## Key setup

Self-filtering uses only the secret key file in the local plugin working directory. Each node must keep the secret key that produced its own public key in the shared `nodes` list.

1. On each node, add a `cluster` stream with `nodes: []` and start reaction once. This empty list is accepted only while `secret_key_<stream_name>.txt` does not exist. The plugin creates the file and prints the node's public key.
2. Stop reaction. Build one `nodes` list from all printed public keys and reachable addresses, then deploy the same list to every node. Entries matching a node's own public key are ignored; other entries become remote peers.
3. Start all nodes. Preserve the secret key files across restarts; replacing one changes that node's identity and requires updating the shared list.

If keys are generated outside reaction, install each generated secret key in the corresponding node's plugin working directory before using the shared `nodes` list. A key generated on first startup will not match a public key generated elsewhere, so that node's own entry would be treated as a peer.

## Deployment

- The plugin path must be absolute and the binary must be root-owned and not writable by group or others. In containers set `systemd: false` because `run0` is unavailable.
- `listen_port` must be reachable over UDP. With host networking this is usually direct; otherwise map the UDP port on each host.
- The state directory must be writable: treedb writes the per-peer message queues there and the plugin writes the secret key file there.
- This fork includes `reaction-plugin-cluster` in the published container image and release packages. It can also be built from source:

```shell
cargo build --locked --release -p reaction-plugin-cluster
```

## Known limitations

- Relays are disabled; connectivity depends on directly reachable peer addresses.
- Received peer addresses are not persisted. If a peer reconnects from an address not present in its configured `addresses`, the address must be updated in the configuration.
- Incoming connection validation is handled inline; slow or invalid handshake attempts are not rate-limited.
- The `n_nodes_simultaneous_startup` test is ignored because an upstream QUIC race can drop the first message when three or more nodes start simultaneously. Two-node simultaneous startup is covered by an active test.
- There is no delivery acknowledgement or receiver-side deduplication. Offline peers receive queued messages only until `message_timeout` expires.

## Testing

Plugin tests use temporary directories and localhost QUIC; they do not require external services.

```shell
cargo test --locked -p reaction-plugin-cluster
cargo test --locked --workspace
```

Coverage includes configuration validation, duplicate peers and ports, invalid stream names, secret-key encoding and storage, self-send, timestamp handling and a two-node end-to-end exchange. `tests/test-conf/test-cluster.jsonnet` is loaded by `reaction test-config` in `tests/conf_load.rs`.

## Module layout

```text
plugins/reaction-plugin-cluster/
├── Cargo.toml
└── src/
    ├── main.rs          # options, PluginInfo implementation, main_loop
    ├── cluster.rs       # endpoint binding and task wiring
    ├── connection.rs    # per-peer connection, queue, retry and wire format
    ├── endpoint.rs      # incoming connection acceptance
    ├── key.rs           # secret/public key storage and base64url codec
    └── tests/           # config, self-send and two-node tests
```

Repository-wide contracts are in [`AGENTS.md`](../../AGENTS.md) and [`docs/RUNTIME_CONTRACT.md`](../../docs/RUNTIME_CONTRACT.md); plugin-specific behavior stays in this file.
