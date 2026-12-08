{
  patterns: {
    ip: {
      type: 'ip',
    },
  },

  plugins: {
    notify: {
      path: './target/debug/reaction-plugin-notify',
      check_root: false,
      systemd: false,
      options: {
        key_patterns: ['ip'],
        merge_scope: 'stream',
        merge_window: '1m',
        state_dir: './target/test-notify-state',

        ignore: [
          {
            cidr: {
              ip: ['203.0.113.0/24'],
            },
          },
        ],

        receivers: {
          webhook: {
            type: 'webhook',
            url: 'http://127.0.0.1:18080/notify',
            timeout: '2s',
            retry: 3,
          },
          alertmanager: {
            type: 'alertmanager',
            url: 'http://127.0.0.1:9093',
          },
          slack: {
            type: 'slack',
            webhook_url: 'http://127.0.0.1:18081/slack',
            message: '<stream>: <ip> count=<count>',
          },
          telegram: {
            type: 'telegram',
            bot_token: 'token',
            chat_id: 'chat',
            parse_mode: 'MarkdownV2',
          },
          mail: {
            type: 'email',
            smtp: '127.0.0.1',
            port: 2525,
            tls: 'starttls',
            auth: 'login',
            username: 'reaction@example.com',
            password_file: 'smtp.password',
            from: 'reaction@example.com',
            to: ['ops@example.com'],
            format: 'text',
          },
        },
      },
    },
  },

  streams: {
    ssh: {
      cmd: ['bash', '-c', 'echo 192.0.2.10; sleep 1'],
      eof: {
        behavior: 'exit',
      },
      filters: {
        auth: {
          regex: ['^<ip>$'],
          actions: {
            alert: {
              type: 'notify',
              options: {
                receivers: ['webhook', 'slack', 'mail'],
                key_patterns: ['ip'],
                title: 'SSH alert: <ip>',
                message: 'SSH alert: <ip> count=<count>',
              },
            },
            alert_expired: {
              after: '100ms',
              type: 'notify',
              options: {
                receivers: ['webhook'],
                message: 'SSH alert expired for <ip>',
                merge_window: '0s',
              },
            },
          },
        },
        repeated: {
          regex: ['^<ip>$'],
          actions: {
            alert_from_second_filter: {
              type: 'notify',
              options: {
                receivers: ['webhook'],
                key_patterns: ['ip'],
              },
            },
          },
        },
      },
    },
  },
}
