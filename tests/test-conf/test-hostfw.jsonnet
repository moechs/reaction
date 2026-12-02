{
  patterns: {
    ip: {
      type: 'ip',
    },
  },

  plugins: {
    hostfw: {
      path: '/usr/bin/reaction-plugin-hostfw',
      check_root: false,
      options: {
        sets: {
          bans: {},
        },
        ruleset: |||
          chain input {
            type filter hook input priority -10; policy drop;
            ct state established,related accept
            ip saddr @bans4 drop
            ip6 saddr @bans6 drop
          }
        |||,
      },
    },
  },

  streams: {
    s0: {
      cmd: ['bash', '-c', 'sleep 1'],
      filters: {
        f0: {
          regex: ['^<ip>$'],
          actions: {
            ban: {
              type: 'hostfw',
            },
            unban: {
              after: '2s',
              type: 'hostfw',
              options: {
                op: 'delete',
              },
            },
          },
        },
      },
    },
  },
}
