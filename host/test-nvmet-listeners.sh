#!/bin/sh
# Test real volctl port functions against fixture configfs directories.
set -eu
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
volctl=$(dirname "$0")/volctl
# Load the port and NQN helpers only; don't run the CLI or touch /sys.
eval "$(sed -n -e '/^die()/p' -e '/^nqn()/p' -e '/^# ---- nvmet /,/^# ---- commands /p' "$volctl")"
NQN_PREFIX=nqn.2026-12.network.yatabe
NVMET=$tmp
LOCK=$tmp/lock
PORT_SVC=4420
VOLCTL_ADDR=192.0.2.10
VOLCTL_LISTENERS='code-runners=2@192.0.2.20 monitoring=3@192.0.2.30'
modprobe() { :; }
mount() { printf 'test on /sys/kernel/config type configfs\n'; }
port() {
	local p=$NVMET/ports/$1
	mkdir -p "$p/subsystems"
	printf '%s\n' tcp > "$p/addr_trtype"
	printf '%s\n' ipv4 > "$p/addr_adrfam"
	printf '%s\n' "$2" > "$p/addr_traddr"
	printf '%s\n' 4420 > "$p/addr_trsvcid"
}
port 1 "$VOLCTL_ADDR"
port 2 192.0.2.20
OWNER=etla-dev
nvmet_select_port
[ "$PORT_ID:$PORT_ADDR" = '1:192.0.2.10' ]
nvmet_up
OWNER=code-runners
nvmet_select_port
[ "$PORT_ID:$PORT_ADDR" = '2:192.0.2.20' ]
nvmet_up
OWNER=monitoring
nvmet_select_port
nvmet_up
[ "$(cat "$NVMET/ports/3/addr_traddr")" = 192.0.2.30 ]
OWNER=code-runners
nvmet_select_port
for config in x='1@192.0.2.20' x='01@192.0.2.20' x='65536@192.0.2.20' \
	x='2@192.0.2.10' x='2@192.0.2.999' x='2@0.0.0.0' x='2@../' \
	'x=2@192.0.2.20 y=2@192.0.2.21' 'x=2@192.0.2.20 x=3@192.0.2.21' \
	'x=2@192.0.2.20 y=3@192.0.2.20'; do
	if (VOLCTL_LISTENERS=$config; nvmet_select_port) 2>/dev/null; then die "accepted $config"; fi
done

PORT_ADDR=192.0.2.21
if (nvmet_up) 2>/dev/null; then die 'reused a mismatched listener'; fi
[ "$(cat "$NVMET/ports/2/addr_traddr")" = 192.0.2.20 ]
nvmet_select_port
v=vol-a
q=$(nqn "$v")
s=$NVMET/subsystems/$q
h=nqn.2014-08.org.nvmexpress:uuid:runner
mkdir -p "$s/namespaces/1" "$s/allowed_hosts" "$NVMET/hosts/$h"
printf '1\n' > "$s/namespaces/1/enable"
printf '/dev/proof\n' > "$s/namespaces/1/device_path"
ln -s "$s" "$NVMET/ports/1/subsystems/$q"
if published "$v"; then die 'other port reported as published'; fi
if nvmet_publish_device "$v" "$h" /dev/proof 2>/dev/null; then die 're-exported a foreign port subsystem'; fi
if nvmet_unpublish "$v" 2>/dev/null; then die 'unpublished a foreign port subsystem'; fi
[ -L "$NVMET/ports/1/subsystems/$q" ]
[ "$(cat "$s/namespaces/1/enable")" = 1 ]
unlink "$NVMET/ports/1/subsystems/$q"
nvmet_publish_device "$v" "$h" /dev/proof
published "$v"
[ ! -L "$NVMET/ports/1/subsystems/$q" ]
PORT_ADDR=192.0.2.21
if nvmet_unpublish "$v" 2>/dev/null; then die 'removed export from a mismatched listener'; fi
published "$v"
nvmet_select_port
# In configfs removal of the namespace directory removes its attributes.
# Model that kernel action for the plain directory fixture.
rmdir() {
	case "$1" in */namespaces/1) rm -f "$1/enable" "$1/device_path";;
		"$s") command rmdir "$1/allowed_hosts" "$1/namespaces";;
	esac
	command rmdir "$@"
}
nvmet_unpublish "$v"
if published "$v"; then die 'runner export not removed'; fi
[ "$(cat "$NVMET/ports/1/addr_traddr")" = 192.0.2.10 ]
