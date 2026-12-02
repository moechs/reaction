{
  state_directory: '.',
  runtime_directory: '.',

  patterns: {
    ip: {
      type: 'ipv4',
    },
  },

  plugins: {
    file: {
      path: './target/debug/reaction-plugin-file',
      check_root: false,
      systemd: false,
      options: {
        poll_interval: '50ms',
        retry_delay: '100ms',
      },
    },
  },

  start: [
    ['/bin/sh', '-c', 'echo "Failed password for root from 10.0.0.5" > app.log'],
  ],

  streams: {
    app: {
      type: 'file',
      options: {
        path: '__APP_LOG__',
        start: 'beginning',
      },
      filters: {
        failedlogin: {
          regex: ['Failed password for .* from <ip>'],
          actions: {
            log: {
              cmd: ['/bin/sh', '-c', 'echo triggered > triggered'],
            },
          },
        },
      },
    },
  },
}
