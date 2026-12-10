# reaction

A daemon that scans program outputs for repeated patterns, and takes action.

A common usage is to scan ssh and webserver logs, and to ban hosts that cause multiple authentication errors.

## About this fork

This repository is a fork of [reaction](https://framagit.org/ppom/reaction), maintained independently as the 3.x series. Prebuilt multi-architecture images are published on Docker Hub as [`moechs/reaction`](https://hub.docker.com/r/moechs/reaction); source and issue tracking are on [GitHub](https://github.com/moechs/reaction).

This fork adds five plugins: three input plugins, a host firewall action plugin and a notification plugin:

- `reaction-plugin-container`: feeds stdout/stderr from running containers into reaction streams via the Docker Engine API or Podman's Docker-compatible API. See [`plugins/reaction-plugin-container/README.md`](plugins/reaction-plugin-container/README.md).
- `reaction-plugin-file`: follows text files and glob patterns, handling rotation, truncation and start position without an external `tail` process. See [`plugins/reaction-plugin-file/README.md`](plugins/reaction-plugin-file/README.md).
- `reaction-plugin-syslog`: receives syslog messages over UDP or TCP and feeds them into reaction streams. See [`plugins/reaction-plugin-syslog/README.md`](plugins/reaction-plugin-syslog/README.md).
- `reaction-plugin-hostfw`: owns one nftables table, manages IP lists and file watchers, and provides host firewall ban/unban actions. See [`plugins/reaction-plugin-hostfw/README.md`](plugins/reaction-plugin-hostfw/README.md).
- `reaction-plugin-notify`: merges repeated events by pattern values and stream scope, then sends notifications to webhooks, chat platforms and authenticated SMTP. See [`plugins/reaction-plugin-notify/README.md`](plugins/reaction-plugin-notify/README.md).

The published image also includes these upstream plugins:

- `reaction-plugin-cluster`: propagates match events between reaction nodes. See [`plugins/reaction-plugin-cluster/README.md`](plugins/reaction-plugin-cluster/README.md).
- `reaction-plugin-httpban`: soft-bans IPs in an embedded Pingora reverse proxy. See [`plugins/reaction-plugin-httpban/README.md`](plugins/reaction-plugin-httpban/README.md).
- `reaction-plugin-ipset`: maintains `ipset` sets and iptables/ip6tables rules for ban actions. See [`plugins/reaction-plugin-ipset/README.md`](plugins/reaction-plugin-ipset/README.md).
- `reaction-plugin-nftables`: maintains sets and rules in a dedicated nftables table for ban actions. See [`plugins/reaction-plugin-nftables/README.md`](plugins/reaction-plugin-nftables/README.md).
- `reaction-plugin-virtual`: forwards action lines to in-process virtual streams. See [`plugins/reaction-plugin-virtual/README.md`](plugins/reaction-plugin-virtual/README.md).

The daemon runtime is organized around explicit ownership boundaries: each filter's state is owned by a single task, database writes are serialized by one persistence actor, and delayed actions are admitted through a central scheduler. This removes lock-holding across asynchronous writes, makes time-dependent behavior deterministically testable with injected clocks and timers, and gives persistence failures stable diagnostic events. Configuration directories apply filename-ordered replacement for named objects, so environment-specific overrides can live in separate files; see [`docs/RUNTIME_CONTRACT.md`](docs/RUNTIME_CONTRACT.md).

Review configuration and privileges carefully before production deployment.

## Installation

### Container image

Prebuilt multi-architecture images are available on Docker Hub as [`moechs/reaction`](https://hub.docker.com/r/moechs/reaction). See [`docker-compose.example.yml`](./docker-compose.example.yml) for a minimal deployment example and [`docs/DEPLOYMENT_EXAMPLE.md`](docs/DEPLOYMENT_EXAMPLE.md) for the full reaction configuration used with Docker Compose, combining `container`, `hostfw` and `cluster`; host firewall deployment notes are in [`plugins/reaction-plugin-hostfw/README.md`](plugins/reaction-plugin-hostfw/README.md).

Firewall plugins require host networking and `CAP_NET_ADMIN`. When `iptables` or `ip6tables` are installed, they must use the `nf_tables` backend. Plugins running inside containers must set `systemd: false` because `run0` is unavailable.

### From source

The Rust toolchain is pinned in `rust-toolchain.toml`; `rustup` is the recommended way to install it.

```shell
make
make install          # daemon only
make install_all      # daemon and all bundled plugins
make install_systemd
```

`make install` keeps its existing daemon-only behavior. Use `make install_all` when configuring bundled plugins. See the [`Makefile`](./Makefile) for details.

## Configuration

`.yml`, `.yaml`, `.json` and [`.jsonnet`](https://jsonnet.org/) files are supported.

Configuration files are loaded from `/etc/reaction` by default (on BSD/illumos, `/usr/local/etc/reaction` is also searched). They must not be accessible by group or others (`chmod 600` is typical); when reaction runs as root, they must be owned by root. See [`config/example.yml`](./config/example.yml), [`config/example.jsonnet`](./config/example.jsonnet) and [`config/README.md`](./config/README.md) for format notes and examples. The [project wiki](https://reaction.ppom.me/intro/) covers configuration concepts; fork-specific runtime behavior is documented in [`docs/RUNTIME_CONTRACT.md`](docs/RUNTIME_CONTRACT.md). The minimal examples below are environment-neutral; container-specific settings are described under [Container image](#container-image).

This minimal example (ipv4 only) shows what's needed to prevent brute force attacks on an ssh server:

<details open>

<summary><code>/etc/reaction/ssh.yml</code></summary>

```yaml
patterns:
  ip:
    type: ipv4

start:
  - [ 'iptables', '-w', '-N', 'reaction' ]
  - [ 'iptables', '-w', '-I', 'INPUT',   '-p', 'all', '-j', 'reaction' ]
  - [ 'iptables', '-w', '-I', 'FORWARD', '-p', 'all', '-j', 'reaction' ]

stop:
  - [ 'iptables', '-w', '-D', 'INPUT',   '-p', 'all', '-j', 'reaction' ]
  - [ 'iptables', '-w', '-D', 'FORWARD', '-p', 'all', '-j', 'reaction' ]
  - [ 'iptables', '-w', '-F', 'reaction' ]
  - [ 'iptables', '-w', '-X', 'reaction' ]

streams:
  ssh:
    cmd: [ 'journalctl', '-n0', '-fu', 'sshd.service' ]
    filters:
      failedlogin:
        regex:
          - 'authentication failure;.*rhost=<ip>'
          - 'Failed password for .* from <ip>'
          - 'Invalid user .* from <ip>'
          - 'banner exchange: Connection from <ip> port [0-9]*: invalid format'
        retry: 3
        retryperiod: '6h'
        actions:
          ban:
            cmd: [ 'iptables', '-w', '-A', 'reaction', '-s', '<ip>', '-j', 'DROP' ]
          unban:
            cmd: [ 'iptables', '-w', '-D', 'reaction', '-s', '<ip>', '-j', 'DROP' ]
            after: '48h'
```

</details>

<details>

<summary><code>/etc/reaction/ssh.jsonnet</code></summary>

```jsonnet
local banFor(time) = {
  ban: {
    cmd: ['iptables', '-w', '-A', 'reaction', '-s', '<ip>', '-j', 'DROP'],
  },
  unban: {
    cmd: ['iptables', '-w', '-D', 'reaction', '-s', '<ip>', '-j', 'DROP'],
    after: time,
  },
};

{
  patterns: {
    ip: {
      type: 'ipv4',
    },
  },
  start: [
    ['iptables', '-w', '-N', 'reaction'],
    ['iptables', '-w', '-I', 'INPUT', '-p', 'all', '-j', 'reaction'],
    ['iptables', '-w', '-I', 'FORWARD', '-p', 'all', '-j', 'reaction'],
  ],
  stop: [
    ['iptables', '-w', '-D', 'INPUT', '-p', 'all', '-j', 'reaction'],
    ['iptables', '-w', '-D', 'FORWARD', '-p', 'all', '-j', 'reaction'],
    ['iptables', '-w', '-F', 'reaction'],
    ['iptables', '-w', '-X', 'reaction'],
  ],
  streams: {
    ssh: {
      cmd: ['journalctl', '-n0', '-fu', 'sshd.service'],
      filters: {
        failedlogin: {
          regex: [
            @'authentication failure;.*rhost=<ip>',
            @'Failed password for .* from <ip>',
            @'Invalid user .* from <ip>',
            @'banner exchange: Connection from <ip> port [0-9]*: invalid format',
          ],
          retry: 3,
          retryperiod: '6h',
          actions: banFor('48h'),
        },
      },
    },
  },
}
```

</details>

> For better performance, set up [`nftables`](https://reaction.ppom.me/examples/actions/nftables/) or [`ipset` + `iptables`](https://reaction.ppom.me/examples/actions/ipset/) instead of plain `iptables`.

### Database

The embedded database defaults to `/var/lib/reaction` and can be relocated with the `state_directory` config option. Runtime files such as the client socket and database lock default to `/run/reaction` and can be relocated with `runtime_directory`. A database task failure shuts the daemon down with exit code 1.

### CLI

- `reaction start` runs the server
- `reaction show` shows current matches and pending actions (ie. current bans)
- `reaction flush` runs pending actions immediately (ie. clears bans); pattern arguments limit both flushed state and pending actions to matching items
- `reaction trigger <STREAM.FILTER> [NAME=PATTERN...]` manually triggers a filter (ie. runs a custom ban)
- `reaction rotate` rotates the state database
- `reaction test-regex` tests regexes against sample lines
- `reaction test-filter` tests a filter definition
- `reaction test-config` shows the loaded configuration
- `reaction help` for full usage.

## Project documentation

- [`AGENTS.md`](AGENTS.md) — authoritative contributor and AI specification: architecture boundaries, development checks, tests, documentation rules and Git conventions.
- [`docs/RUNTIME_CONTRACT.md`](docs/RUNTIME_CONTRACT.md) — stable runtime and configuration contracts.
- [`docs/DEPLOYMENT_EXAMPLE.md`](docs/DEPLOYMENT_EXAMPLE.md) — reaction configuration for a Docker Compose deployment combining `container`, `hostfw` and `cluster`.
- [`ARCHITECTURE.md`](ARCHITECTURE.md) — codebase tour; does not override `AGENTS.md`.
- [`CHANGELOG.md`](CHANGELOG.md) — release history.

## Contributing

Contributions are welcome. For any substantial feature, please open an issue in [the GitHub repository](https://github.com/moechs/reaction/issues) first. Read [`AGENTS.md`](AGENTS.md), [`ARCHITECTURE.md`](ARCHITECTURE.md) and [`docs/RUNTIME_CONTRACT.md`](docs/RUNTIME_CONTRACT.md) before making changes.

## Origin and license

reaction was originally created by [ppom](https://framagit.org/ppom/reaction). This fork is distributed under the [GNU Affero General Public License v3.0](LICENSE); the original copyright notice (`Copyright (C) 2023 ppom`) and the full license text are preserved in `LICENSE`.

Historical and community resources from the original project:

- [Rationale](https://framagit.org/ppom/reaction#rationale), [introduction](https://blog.ppom.me/en-reaction) and [v2 article](https://blog.ppom.me/en-reaction-v2)
- [Documentation wiki](https://reaction.ppom.me) and [NixOS module](https://search.nixos.org/options?channel=26.05&query=services.reaction)
- [Packaging status](https://repology.org/project/reaction-fail2ban/versions)
- Community: [Matrix rooms](https://matrix.to/#/#reaction-users-en:club1.fr), `reaction` at `ppom.me`, [Fediverse](https://rivals.space/@reaction)
- [Legacy `ip46tables`/`nft46` helpers](https://framagit.org/ppom/reaction/-/tree/b7d997ca5e9a69c8572bb2ec9d27d0eb03b3cb9f/helpers_c)
- Funding: [NGI0 Core / NLnet](https://nlnet.nl/core) (2025–2026); see the [original README](https://framagit.org/ppom/reaction#funding)

![NLnet logo](logo/nlnet.svg)

### Contribution principles

The following principles are inherited from the original project:

> We, as participants in the open source ecosystem, are ethically responsible for the software
> and hardware we help create - as it can be used to perpetuate inequalities or help empower
> marginalized communities, and fight against patriarchy, capitalism, sexism, gender violence,
> racism, ableism, homophobia, colonialism, fascism, surveillance, and oppressive control.

- [NGI's Diversity and Inclusion Guide](https://nlnet.nl/NGI0/bestpractices/DiversityAndInclusionGuide-v4.pdf)
