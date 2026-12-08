# reaction-plugin-notify

Notification action plugin for reaction. It merges repeated action events by pattern values and stream scope, then delivers one notification to one or more configured channels.

## Contract with reaction core

- `manifest()` advertises action type `notify` and no stream types.
- Each `notify` action is an ordinary action. Reaction core still owns matching, `retryperiod`, `duplicate`, `after` and all filter state.
- The plugin receives `Exec { match_, time }` and maps pattern names to values using `ActionConfig.patterns`.
- Delayed recovery notifications are expressed as additional `notify` actions with `after`; the plugin has no `unban` or resolved state.
- Lifecycle is `manifest` → `load_config` → `start` → `close`. Configuration and receiver setup are validated before `start`; runtime delivery errors are logged to stderr and do not stop reaction.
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
plugins:
  notify:
    path: /usr/bin/reaction-plugin-notify
    systemd: false
    options:
      key_patterns: [ip]
      merge_scope: stream
      merge_window: 1m
      state_dir: /var/lib/reaction

      receivers:
        webhook:
          type: webhook
          url: https://hooks.example.com/reaction
          method: POST
          headers:
            X-Source: reaction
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
          secret: "..."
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
    filters:
      failedlogin:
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

Action options:

| Key | Default | Description |
| --- | --- | --- |
| `receivers` | required | Receiver names to notify. |
| `key_patterns` | plugin default | Pattern names forming the merge key. |
| `merge_scope` | plugin default | `stream` or `global`. |
| `merge_window` | plugin default | Duration string; `0s` sends immediately. |
| `title` | `reaction: <stream> <action>` | Title template used by all receivers unless overridden. |
| `message` | per-receiver default | Message template used by all receivers unless overridden. |

Common receiver options:

| Key | Default | Description |
| --- | --- | --- |
| `timeout` | `5s` | Per-attempt timeout. |
| `retry` | `3` | Extra attempts; `0` retries until success or shutdown. |
| `retry_delay` | `1s` | Initial backoff. |
| `max_retry_delay` | `5m` | Backoff cap. |
| `max_in_flight` | `4` | Concurrent deliveries per receiver. |
| `title` | action title | Overrides the action title for this receiver. |
| `message` | built-in | Overrides the action message for this receiver. |

`state_dir` defaults to `/var/lib/reaction` and may be overridden by `REACTION_STATE_DIR`. Relative `password_file` paths resolve against this directory, never against the process working directory.

Email receivers accept `format: text` (default) or `format: html`; the rendered body is sent as `text/plain` or `text/html`. `tls` accepts `starttls` (default), `tls` or `none` for relays without TLS. Telegram receivers accept `api_url` to replace the default `https://api.telegram.org` endpoint. `parse_mode` defaults to an empty value, which sends plain text; `MarkdownV2` and `HTML` escape the rendered title and message so that IP addresses and punctuation are not rejected. All other HTTP receivers already take their full URL through `url` or `webhook_url`; an Alertmanager URL without a path is completed with `/api/v2/alerts`.

Duration syntax is reaction's own format, for example `500ms`, `10s`, `1m` or `1h`.

## Message placeholders

Both `title` and `message` use reaction's `<pattern>` syntax. Built-in placeholders are `<stream>`, `<filter>`, `<action>`, `<count>`, `<first_seen>`, `<last_seen>`, `<trigger_time>`, `<sources>` and `<event_id>`. Unknown placeholders are left unchanged. Generic webhooks may also place these names inside a JSON `body` object; values are JSON-encoded, not raw-interpolated. Body templates resolve pattern values as `<ip>`, `<key.ip>` and `<values.ip>`, plus every notification field. Rendering is centralized in one context, so reading title and body templates from files can be added later without changing receiver modules.

## Delivery and state

- Each receiver has an independent bounded queue and `max_in_flight` workers, so a slow SMTP server does not block webhooks.
- Transient errors are retried with capped exponential backoff. Permanent errors are not retried. Channels that report failures inside an HTTP 200 response (DingTalk `errcode`, Feishu `code`) are treated as failures.
- `retry: 0` keeps retrying until success or plugin shutdown. The attempt counter is persisted, so a restart does not reset the retry budget.
- Pending merge state is stored in `pending.json`; delivery state is appended to `deliveries.jsonl` in `state_dir` and fsynced. Both are replayed on restart, and the delivery log is compacted to one record per live delivery.
- Every notification carries an `event_id` so receivers can deduplicate occasional at-least-once repeats.

## Deployment

- The plugin path must be absolute. In containers set `systemd: false` because `run0` is unavailable.
- The plugin needs outbound network access for HTTP and SMTP channels.
- `state_dir` defaults to `/var/lib/reaction`, which systemd and the Compose example already provide; mount or create it when running the plugin elsewhere.
- Store SMTP secrets in a file protected from group and other access. Tokens and passwords are never logged.

## Testing

```shell
cargo test --locked -p reaction-plugin-notify
cargo test --locked --workspace
cargo build --locked --release --workspace
docker build --check -f Dockerfile.release .
```

Tests use in-process HTTP and SMTP servers and do not require external notification services. Integration configuration lives in `tests/test-conf/test-notify.jsonnet` and is loaded by `tests/conf_load.rs`.
