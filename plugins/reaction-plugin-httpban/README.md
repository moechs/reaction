# reaction-plugin-httpban

Soft-ban HTTP reverse proxy plugin for reaction. It embeds a Pingora HTTP proxy and keeps banned IP networks in memory. Matching requests receive a static response or are sent to a tarpit upstream; other requests are forwarded to a normal upstream. The ban affects only this proxy and does not change host firewall rules. Upstream marks this plugin as alpha.

## Contract with reaction core

- `manifest()` advertises no stream types and one action type, `httpban`.
- Top-level plugin `options` are required. Multiple option objects are merged with the normal reaction plugin merge rules.
- `load_config()` validates options, creates one channel per action and builds the proxy configuration. It does not bind the proxy socket.
- `start()` runs the Pingora server and aborts reaction startup if it cannot start.
- `close()` requests a graceful Pingora shutdown and waits for the server task.
- Action execution errors are logged to stderr and do not stop the action task.
- stdin/stdout are reserved for remoc. Runtime logs go to stderr with `DEBUG `, `INFO `, `WARN ` or `ERROR ` prefixes.

## Requirements

- The plugin path must be absolute. In containers, set `systemd: false` because `run0` is unavailable.
- The plugin needs no extra capabilities, but it exposes a Unix domain socket that the reverse proxy must be able to access. With systemd, set `systemd_options.Group` to the reverse proxy's group and use `RuntimeDirectory` for the socket directory. With `systemd: false`, set that group on the reaction process instead; the plugin inherits its parent's group.
- Ensure the parent directory of `socket.path` exists before startup. The plugin does not create it. The socket mode must be an octal string from `600` to `777`.
- Client IPs are taken from `X-Forwarded-For`. Only deploy behind a proxy that sets or overwrites this header correctly; otherwise clients can forge the address used for bans.

## Configuration

```yaml
patterns:
  ip:
    type: ip

plugins:
  httpban:
    path: /usr/bin/reaction-plugin-httpban
    systemd: false
    options:
      socket:
        path: /run/reaction/httpban.sock
        mode: '600'
      downstream_count: 1
      graceful_shutdown_seconds: 3
      upstreams:
        backend:
          host: 127.0.0.1:8080
        tarpit:
          host: unix:/run/tarpit/tarpit.sock
      locations:
        'example.com':
          case:
            set: banned
            code: 403
            inline: Forbidden
          default:
            upstream: backend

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
            type: httpban
            options:
              set: banned
          unban:
            after: 24h
            type: httpban
            options:
              set: banned
              action: delete
```

### Top-level options

| Option | Default | Description |
| --- | --- | --- |
| `socket.path` | required | Unix socket path on which Pingora listens; an absolute path is recommended. |
| `socket.mode` | required | Octal socket mode as a string, `600` to `777`. |
| `downstream_count` | required | Number of trusted downstream proxies, at least `1`. The last `downstream_count` entries are removed from `X-Forwarded-For`, and the last remaining entry is used as the client IP. |
| `graceful_shutdown_seconds` | `3` | Graceful shutdown timeout. |
| `upstreams` | required | Named upstreams. Each `host` must be `IP:PORT`, including bracketed IPv6 such as `[::1]:8080`, or `unix:PATH` such as `unix:/run/tarpit/tarpit.sock`. An empty object is valid when every response is static. |
| `locations` | required | Host and host/path routing rules. |

### Location and case options

A location key is `host` or `host/path`. Paths are normalized with a leading `/`, and the longest matching path wins.

`case` may be one object or an array of objects:

| Option | Default | Description |
| --- | --- | --- |
| `set` | required | IP set whose members trigger this case. |
| `upstream` | none | Send matching requests to this named upstream. |
| `code` | none | HTTP status code for a static response, `100` to `599`. |
| `inline` | none | Static response body. Requires `code`. |
| `page` | none | File containing the static response body. Requires `code`. |

Each case must specify either `upstream` alone or `code` with exactly one of `inline` or `page`. Within one location, a set can be used only once. Cases are matched in set-name order.

`default` uses the same response options but has no `set`.

### Action options

| Option | Default | Description |
| --- | --- | --- |
| `set` | required | Logical IP set to update. It must also be referenced by at least one location case. |
| `action` | `add` | `add` or `delete`. |
| `pattern` | `ip` | Name of the filter pattern containing the IP. |

Every set referenced by a location must be referenced by an action, and every set referenced by an action must be used by a location. Configuration loading fails otherwise.

## Runtime behavior

- Bare IPs are stored as `/32` or `/128`; CIDRs are stored as supplied.
- A request is routed by `Host` and the longest matching location path. The first case whose set contains the client IP wins; otherwise the location default is used.
- Missing `Host` or an insufficient number of `X-Forwarded-For` addresses produces an error response.
- IP sets live only in memory. A restart clears all bans, and `reaction show` and `reaction flush` do not manage these sets.
- Use delayed `delete` actions, as in the example, for temporary bans.

## Reverse proxy deployment

The intended chain is `client → reverse proxy → reaction-plugin-httpban → web app`. The reverse proxy must connect to the Unix socket and forward `Host` and `X-Forwarded-For`. Set `downstream_count` to the number of trusted proxies that append addresses to that header.

The plugin lifecycle follows reaction's lifecycle: a configuration change requires a reaction restart and can cause a short downtime. Configure the reverse proxy to fall back to the web application when the httpban socket is unavailable. Ban enforcement is inactive while traffic uses the fallback path.

```nginx
upstream blog {
  server unix:/run/httpban/httpban.sock max_fails=1 fail_timeout=5s;
  server 127.0.0.1:8080 backup;
}

server {
  listen 443 ssl;
  server_name blog.example.com;

  location / {
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_pass http://blog;
  }
}
```

## Testing

```shell
cargo test --locked -p reaction-plugin-httpban
cargo test --locked --workspace
```

Tests cover configuration validation, IP/CIDR membership, `X-Forwarded-For` parsing, location selection and a real Unix-socket proxy exchange.
