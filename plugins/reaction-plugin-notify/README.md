# reaction-plugin-notify

Notification action plugin for reaction. It merges repeated action events by pattern values and stream scope, then delivers one notification to one or more configured channels.

## Contract with reaction core

- `manifest()` advertises action type `notify` and no stream types.
- Each `notify` action is an ordinary action. Reaction core still owns matching, `retryperiod`, `duplicate`, `after` and all filter state.
- The plugin receives `Exec { match_, time }` and maps pattern names to values using `ActionConfig.patterns`.
- Delayed recovery notifications are expressed as additional `notify` actions with `after`; the plugin has no `unban` or resolved state.
- Lifecycle is `manifest` → `load_config` → `start` → `close`. Configuration and receiver setup are validated before `start`; runtime delivery errors are logged to stderr and do not stop reaction. An error in `start`, such as an unwritable `state_dir`, aborts reaction startup.
- stdin/stdout are reserved for remoc. Logs go to stderr with `DEBUG `, `INFO `, `WARN ` or `ERROR ` prefixes.

## Event merging

The merge key is:

```text
(scope, [(pattern_name, pattern_value) ...])
```

- `scope` is `stream` by default, so the same pattern value from different filters and actions in one stream merges into one notification. Set `merge_scope: global` to merge across streams.
- `key_patterns` defaults to the plugin-level value, which defaults to `["ip"]`. If the configured key pattern is unavailable, the plugin falls back to `ip` when present and otherwise rejects the action.
- `filter_name` and `action_name` are intentionally not part of the key. Their names are preserved in the notification's `sources` field.
- `merge_window` defaults to `1m`. Set it to `0s` to send immediately, or set it on an individual action for delayed recovery notifications that must not merge into an earlier alert.
- Repeated events in a pending window increment `count`, update `last_seen` and append the source; they do not reset the timer. When an event joins an existing entry with a shorter `merge_window`, the earlier deadline wins and the title and message stay from the first event.
- The window uses the plugin's local receive time. `Exec.time` is carried as `trigger_time` in the payload.

## Ignore whitelist

```yaml
ignore:
  - stream: nginx
    cidr:
      ip: [192.0.2.0/24]
    exact:
      user: [root, admin]
    regex:
      appname: ['^nginx(-edge)?$']
```

Within one rule, non-empty fields are ANDed and values for one pattern are ORed. Rules are ORed. `cidr` accepts IP addresses and CIDR networks and also matches pattern values carrying a mask, such as `192.0.2.0/24`; `exact` and `regex` apply to string pattern values. Ignored events do not create pending state and are not delivered.

## Configuration

```yaml
patterns:
  ip:
    type: ip

plugins:
  notify:
    path: /usr/bin/reaction-plugin-notify
    systemd: false
    options:
      key_patterns: [ip]
      merge_scope: stream
      merge_window: 1m
      state_dir: /var/lib/reaction

      ignore:
        - stream: ssh
          cidr:
            ip: [192.0.2.0/24]

      receivers:
        webhook:
          type: webhook
          url: https://hooks.example.com/reaction
          method: POST
          headers:
            X-Source: reaction
          body:
            text: "<stream>: <ip> count=<count>"
          timeout: 5s
          retry: 3
        alertmanager:
          type: alertmanager
          url: http://alertmanager.example.com:9093
        slack:
          type: slack
          webhook_url: https://hooks.slack.com/services/...
          message: "<stream>: <ip> count=<count>"
        dingtalk:
          type: dingtalk
          webhook_url: https://oapi.dingtalk.com/robot/send
          secret: "SEC..."
        feishu:
          type: feishu
          webhook_url: https://open.feishu.cn/open-apis/bot/v2/hook/...
          secret: "..."
        telegram:
          type: telegram
          bot_token: "..."
          chat_id: "..."
          api_url: https://api.telegram.org
          parse_mode: MarkdownV2
          title: "reaction: <stream> <action>"
        mail:
          type: email
          smtp: smtp.example.com
          port: 587
          tls: starttls
          auth: login
          username: reaction@example.com
          password_file: smtp.password
          from: reaction@example.com
          to: [ops@example.com]
          format: text

streams:
  ssh:
    cmd: ['tail', '-F', '/var/log/auth.log']
    filters:
      failedlogin:
        regex: ['Failed password for .* from <ip>']
        actions:
          alert:
            type: notify
            options:
              receivers: [webhook, slack, mail]
              key_patterns: [ip]
              title: "SSH alert: <ip>"
              message: "SSH alert: <ip> count=<count>"
          alert_expired:
            after: 10m
            type: notify
            options:
              receivers: [slack, mail]
              message: "SSH ban expired for <ip>"
              merge_window: 0s
```

Plugin options:

| Key | Default | Description |
| --- | --- | --- |
| `key_patterns` | `[ip]` | Pattern names forming the merge key. |
| `merge_scope` | `stream` | `stream` or `global`. |
| `merge_window` | `1m` | Delay before a pending entry is delivered; `0s` sends on the next tick. |
| `dedup_window` | `7d` | How long a successfully delivered or terminally failed event key is retained to suppress replayed triggers. Set it longer than the longest action `after` that can be replayed. |
| `ignore` | `[]` | Whitelist rules described above. |
| `receivers` | `{}` | Named receivers described below. |
| `state_dir` | `/var/lib/reaction` | Absolute directory holding the state files; `REACTION_STATE_DIR` replaces the default. |
| `user_agent` | `reaction/<version>` | `User-Agent` header sent with every HTTP request. |

Action options:

| Key | Default | Description |
| --- | --- | --- |
| `receivers` | `all` | Receiver names to notify; a single name, a list, or `all` to notify every configured receiver. |
| `key_patterns` | plugin default | Pattern names forming the merge key; must not be empty. |
| `merge_scope` | plugin default | `stream` or `global`. |
| `merge_window` | plugin default | Duration string; `0s` sends immediately. |
| `title` | `reaction: <stream> <action>` | Title template used by all receivers unless overridden. |
| `message` | per-receiver default | Message template used by all receivers unless overridden. |

Common receiver options:

| Key | Default | Description |
| --- | --- | --- |
| `timeout` | `5s` | Per-attempt timeout. |
| `retry` | `3` | Extra attempts; `0` retries until success or shutdown. |
| `retry_delay` | `5s` | Initial backoff; values below 5 seconds are raised to 5 seconds. |
| `max_retry_delay` | `5m` | Backoff cap. |
| `max_in_flight` | `4` | Concurrent deliveries per receiver; values above `1` do not preserve delivery order. |
| `title` | action title | Overrides the action title for this receiver. |
| `message` | built-in | Overrides the action message for this receiver. |

Receiver-specific options:

| Receiver | Key | Default | Description |
| --- | --- | --- | --- |
| `webhook` | `url` | required | Absolute `http://` or `https://` URL. |
| `webhook` | `method` | `POST` | `GET`, `POST` or `PUT`. |
| `webhook` | `headers` | `{}` | Additional request headers. |
| `webhook` | `body` | notification | JSON template rendered from notification fields and pattern values. |
| `alertmanager` | `url` | required | Base URL; a URL without a path is completed with `/api/v2/alerts`. |
| `slack` | `webhook_url` | required | Incoming webhook URL. |
| `dingtalk` | `webhook_url` | required | Robot webhook URL. |
| `dingtalk` | `secret` | none | Signing secret; adds `timestamp` and `sign` query parameters. |
| `feishu` | `webhook_url` | required | Bot webhook URL. |
| `feishu` | `secret` | none | Signing secret; adds `timestamp` and `sign` to the body. |
| `telegram` | `bot_token` | required | Bot token. |
| `telegram` | `chat_id` | required | Target chat. |
| `telegram` | `api_url` | `https://api.telegram.org` | API base URL. |
| `telegram` | `parse_mode` | empty | Empty sends plain text; `MarkdownV2` and `HTML` escape the rendered title and message. |
| `email` | `smtp` | required | SMTP host. |
| `email` | `port` | `587` | SMTP port. |
| `email` | `tls` | `starttls` | `starttls`, `tls` or `none` for relays without TLS. |
| `email` | `auth` | `login` | Only `login` is supported. |
| `email` | `username` | required | SMTP user. |
| `email` | `password` / `password_file` | exactly one | Secret; a relative `password_file` resolves against `state_dir`. |
| `email` | `from` | required | Sender mailbox. |
| `email` | `to` | required | Recipient mailboxes. |
| `email` | `format` | `text` | `text` or `html`; the body is sent as `text/plain` or `text/html`. |

Unknown receiver fields, unknown action options and unknown plugin options are rejected while the configuration is loaded. DingTalk and Feishu must answer with `errcode` or `code`; a 200 response without that field is retried as a transient failure.

Duration syntax is reaction's own format, for example `500ms`, `10s`, `1m` or `1h`.

## Message placeholders

Both `title` and `message` use reaction's `<pattern>` syntax. Built-in placeholders are `<stream>`, `<filter>`, `<action>`, `<count>`, `<first_seen>`, `<last_seen>`, `<trigger_time>`, `<sources>` and `<event_id>`. Unknown placeholders are left unchanged. Generic webhooks may also place these names inside a JSON `body` object; values are JSON-encoded, not raw-interpolated. Body templates resolve pattern values as `<ip>`, `<key.ip>` and `<values.ip>`, plus every notification field. Rendering is centralized in one context, so reading title and body templates from files can be added later without changing receiver modules.

## Notification payload

The default webhook body, and the source of every channel's message, is:

```json
{
  "source": "reaction",
  "event_id": "3a2b82556a81d7d2",
  "scope": "stream",
  "stream": "ssh",
  "filter": "failedlogin",
  "action": "alert",
  "key": {"ip": "192.0.2.10"},
  "values": {"ip": "192.0.2.10", "user": "root"},
  "sources": ["ssh.failedlogin.alert"],
  "count": 2,
  "title": "SSH alert: 192.0.2.10",
  "first_seen": "2026-01-01T00:00:00+00:00",
  "last_seen": "2026-01-01T00:00:30+00:00",
  "trigger_time": "2026-01-01T00:00:00+00:00",
  "message": "SSH alert: 192.0.2.10 count=2"
}
```

`key` holds the key patterns of the merge key, `values` holds every pattern of the filter, and `sources` lists the `stream.filter.action` triples that contributed to the notification.

## Delivery and state

- Each receiver has an independent bounded queue and `max_in_flight` workers, so a slow SMTP server does not block webhooks. With `max_in_flight` above `1`, notifications of one receiver may arrive out of order; set it to `1` when order matters.
- HTTP requests set `User-Agent` to the configured `user_agent` (default `reaction/<version>`).
- Transient errors (network failures, timeouts, HTTP `408`, `429` and `5xx`) are retried with capped exponential backoff; other errors are not retried. Channels that report failures inside an HTTP 200 response (DingTalk `errcode`, Feishu `code`) are treated as failures.
- `retry: 0` keeps retrying until success or plugin shutdown. The attempt counter is persisted, so a restart does not reset the retry budget.
- Pending merge state is stored in `pending.json`; delivery state is appended to `deliveries.jsonl` in `state_dir` and fsynced. Both are replayed on restart. The delivery log is compacted to one record per live delivery, one per retained terminal event key and one per retained finished delivery id.
- Each action execution receives an internal, stable event key derived from the action source, all pattern values and the core trigger time. The public `event_id` remains based on the merge window's first-seen time and is unchanged. A replayed trigger with the same event key is suppressed before it can create a second delivery, including after a daemon restart or a cluster retransmission that carries the original trigger time. Pending entries written by older versions can reconstruct only the key from their stored first trigger.
- Suppression is local to one plugin instance. Each node must use its own `state_dir`; sharing it across nodes is unsupported.
- Successful and terminally failed event keys are retained for `dedup_window`. Set it longer than the longest action `after` that core may replay.
- Channel retries remain at-least-once within a single delivery. Receivers can still deduplicate those repeats by the public `event_id`.
- An unreadable `pending.json` is moved to `pending.json.corrupt` and unreadable `deliveries.jsonl` lines are skipped, so a truncated write never blocks startup.
- The ingest queue holds 1024 events. When it is full, events are dropped and a WARN is logged on the first drop and every 100 drops.

## Deployment

- The plugin path must be absolute. In containers set `systemd: false` because `run0` is unavailable.
- `state_dir` must be absolute and defaults to `/var/lib/reaction`, which systemd and the Compose example already provide; mount or create it when running the plugin elsewhere. If it cannot be created or written, `start` fails and reaction aborts startup.
- The plugin needs outbound network access for HTTP and SMTP channels.
- Store SMTP secrets in a file protected from group and other access. Tokens and passwords are never logged.
- In a cluster, notifications can be converged onto one node: configure `notify` actions both in the local detection filter and in the `cluster_events` filter that receives peer bans. Keep `cluster_send` with `self: false` so the notifier does not receive its own ban line and emit twice. Other nodes can omit `notify` and still fan out bans with `cluster_send`. Each node's dedup state is independent; this topology does not provide cluster-wide "one notification per logical ban" semantics.

## Testing

```shell
cargo test --locked -p reaction-plugin-notify
cargo test --locked --workspace
cargo build --locked --release --workspace
docker build --check -f Dockerfile.release .
```

Tests use in-process HTTP and SMTP servers and do not require external notification services. Integration configuration lives in `tests/test-conf/test-notify.jsonnet` and is loaded by `tests/conf_load.rs`.
