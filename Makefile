PREFIX ?= /usr/local
BINDIR = $(PREFIX)/bin
MANDIR = $(PREFIX)/share/man/man1
SYSTEMDDIR ?= /etc/systemd

# DESTDIR stages installs only. GNU make exports command-line variables to
# recipes and CMake-based build scripts honor DESTDIR, so leaking it into
# `cargo build` installs vendored libraries outside their expected prefix.
unexport DESTDIR

# Keep in sync with packaging/Makefile and Dockerfile.release.
PLUGINS = reaction-plugin-cluster reaction-plugin-container reaction-plugin-file reaction-plugin-hostfw reaction-plugin-httpban reaction-plugin-ipset reaction-plugin-nftables reaction-plugin-notify reaction-plugin-syslog reaction-plugin-virtual
BINS = reaction $(PLUGINS)

all: reaction

clean:
	cargo clean --locked

reaction:
	cargo build --locked --release

all_binaries:
	cargo build --locked --release --workspace

install: reaction
	install -Dm755 target/release/reaction $(DESTDIR)$(BINDIR)/reaction

install_all: all_binaries
	for binary in $(BINS); do install -Dm755 target/release/$$binary $(DESTDIR)$(BINDIR)/$$binary; done

install_systemd: install
	install -d $(DESTDIR)$(SYSTEMDDIR)/system
	sed 's#/usr/local/bin#$(BINDIR)#' packaging/reaction.service > $(DESTDIR)$(SYSTEMDDIR)/system/reaction.service

release:
	nix-shell release.py

.PHONY: all all_binaries clean reaction install install_all install_systemd release
