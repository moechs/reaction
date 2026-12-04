{
  state_directory: '.',
  runtime_directory: '.',

  plugins: {
    container: {
      path: './target/debug/reaction-plugin-container',
      check_root: false,
      systemd: false,
      options: {
        wait_for_runtime: true,
        podman: {
          host: 'unix:///tmp/reaction-test-podman-missing.sock',
        },
      },
    },
  },

  patterns: {
    all: {
      regex: @'.*',
    },
  },

  streams: {
    containers: {
      type: 'podman',
      options: {
        match: {
          names: ['nginx'],
        },
      },
      filters: {
        f0: {
          regex: ['never matched <all>'],
          actions: {
            a0: {
              cmd: ['true'],
            },
          },
        },
      },
    },
  },
}
