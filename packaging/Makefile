PREFIX ?= /usr/local
BINDIR = $(PREFIX)/bin
MANDIR = $(PREFIX)/share/man/man1
SYSTEMDDIR ?= $(PREFIX)/lib/systemd

PLUGINS = reaction-plugin-cluster reaction-plugin-container reaction-plugin-file reaction-plugin-hostfw reaction-plugin-httpban reaction-plugin-ipset reaction-plugin-nftables reaction-plugin-notify reaction-plugin-syslog reaction-plugin-virtual

install: reaction $(PLUGINS)
	install -Dm755 reaction $(DESTDIR)$(BINDIR)/reaction
	for plugin in $(PLUGINS); do install -Dm755 $$plugin $(DESTDIR)$(BINDIR)/$$plugin; done
	install -Dm644 reaction*.1 -t $(DESTDIR)$(MANDIR)/
	install -Dm644 reaction.bash  $(DESTDIR)$(PREFIX)/share/bash-completion/completions/reaction
	install -Dm644 reaction.fish  $(DESTDIR)$(PREFIX)/share/fish/vendor_completions.d/reaction.fish
	install -Dm644 _reaction      $(DESTDIR)$(PREFIX)/share/zsh/vendor-completions/_reaction
	install -Dm644 reaction.service $(DESTDIR)$(SYSTEMDDIR)/system/reaction.service

reaction:
	@test -x reaction || { echo "missing reaction binary" >&2; exit 1; }

$(PLUGINS):
	@test -x $@ || { echo "missing $@ binary" >&2; exit 1; }

remove:
	rm -f $(DESTDIR)$(BINDIR)/reaction
	for plugin in $(PLUGINS); do rm -f $(DESTDIR)$(BINDIR)/$$plugin; done
	rm -f $(DESTDIR)$(MANDIR)/reaction*.1
	rm -f $(DESTDIR)$(PREFIX)/share/bash-completion/completions/reaction
	rm -f $(DESTDIR)$(PREFIX)/share/fish/vendor_completions.d/reaction.fish
	rm -f $(DESTDIR)$(PREFIX)/share/zsh/vendor-completions/_reaction
	rm -f $(DESTDIR)$(SYSTEMDDIR)/system/reaction.service

.PHONY: install remove reaction $(PLUGINS)
