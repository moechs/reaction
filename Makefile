PREFIX ?= /usr/local
BINDIR = $(PREFIX)/bin
MANDIR = $(PREFIX)/share/man/man1
SYSTEMDDIR ?= /etc/systemd

all: reaction

clean:
	cargo clean --locked

reaction:
	cargo build --locked --release

install: reaction
	install -Dm755 target/release/reaction $(DESTDIR)$(BINDIR)/reaction

install_systemd: install
	install -d $(DESTDIR)$(SYSTEMDDIR)/system
	sed 's#/usr/local/bin#$(BINDIR)#' packaging/reaction.service > $(DESTDIR)$(SYSTEMDDIR)/system/reaction.service

release:
	nix-shell release.py

.PHONY: all clean reaction install install_systemd release
