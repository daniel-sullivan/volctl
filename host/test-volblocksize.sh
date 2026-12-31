#!/bin/sh
# A new ZFS volume is 16k unless --volblocksize asks otherwise; other values create nothing.
set -eu
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
volctl=$(dirname "$0")/volctl
eval "$(sed -n -e '/^die()/p' -e '/^parse_opts()/,/^}/p' -e '/^check_min_free()/,/^}/p' -e '/^cmd_create()/,/^}/p' "$volctl")"
LOCK=$tmp/lock OWNER=test VOLROOT=fast/vols POOL=fast ENVIRONMENT= NAME= LIFECYCLE= CLASS=
require_environment() { :; }
init_root() { :; }
newid() { echo vol-ab; }
lock_volume() { :; }
zfs_write_policy() { :; }
class_zfs_opts() { :; }
stamp_new() { :; }
event() { :; }
zfs() { echo "$*" >> "$tmp/zfs"; }

create() { : > "$tmp/zfs"; (cmd_create 1G "$@") >/dev/null 2>"$tmp/err"; }
made() { grep -q -- " -o volblocksize=$1 " "$tmp/zfs" || die "not made with $1: $(cat "$tmp/zfs")"; }
create || die "create failed"
made 16k
for size in 4k 8k 16k 32k 64k 128k; do
	create --volblocksize "$size" || die "refused $size"
	made "$size"
done
# The option does not carry over to the next create.
create || die "create failed"
made 16k
for size in 2k 12k 256k 1M 128K '' '16k -o sync=disabled'; do
	if create --volblocksize "$size"; then die "accepted '$size'"; fi
	[ ! -s "$tmp/zfs" ] || die "refused '$size' touched the pool"
done
echo 'volblocksize passed'
