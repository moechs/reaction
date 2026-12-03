{
  patterns: {
    ip: {
      type: 'ip',
    },
  },

  plugins: {
    cluster: {
      path: '/usr/bin/reaction-plugin-cluster',
      check_root: false,
      systemd: false,
    },
  },

  streams: {
    s0: {
      cmd: ['bash', '-c', 'sleep 1'],
      filters: {
        f0: {
          regex: ['^<ip>$'],
          actions: {
            to_peers: {
              type: 'cluster_send',
              options: {
                send: 'ban <ip>',
                to: 's1',
              },
            },
          },
        },
      },
    },
    s1: {
      type: 'cluster',
      options: {
        listen_port: 2048,
        nodes: [{
          public_key: 'HhVh7ghqpXM9375HZ82OOeB504HBSS25wgug-1vUggY=',
          addresses: ['127.0.0.1:2048'],
        }],
        message_timeout: '30m',
      },
      filters: {
        f1: {
          regex: ['^ban <ip>$'],
          actions: {
            print: {
              cmd: ['echo', '<ip>'],
            },
          },
        },
      },
    },
  },
}
