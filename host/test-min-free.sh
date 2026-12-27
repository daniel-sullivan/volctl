#!/bin/sh
# A pool below its configured minimum refuses a create before anything is written.
set -eu
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
volctl=$(dirname "$0")/volctl
eval "$(sed -n -e '/^die()/p' -e '/^parse_opts()/,/^}/p' -e '/^check_min_free()/,/^}/p' -e '/^cmd_create()/,/^}/p' "$volctl")"
LOCK=$tmp/lock OWNER=test VOLROOT=fast/vols POOL=fast ENVIRONMENT= NAME= LIFECYCLE= CLASS=
require_environment() { :; }
init_root() { :; }
claim_index() { echo 0; }
newid() { echo vol-ab; }
lock_volume() { :; }
zfs_write_policy() { :; }
class_zfs_opts() { :; }
stamp_new() { :; }
event() { :; }
zfs() { echo "$*" >> "$tmp/zfs"; }
zprop() { [ "$1 $2" = "available fast" ] && echo $((10 << 30)); }

create() { (cmd_create 1G --name pvc-test) >/dev/null 2>"$tmp/err"; }
create || die "refused without a minimum"
VOLCTL_MIN_FREE="other=20G fast=10G"
create || die "refused at the minimum"
[ "$(wc -l < "$tmp/zfs")" = 2 ]
VOLCTL_MIN_FREE="other=1G fast=11G"
if create; then die "accepted below the minimum"; fi
grep -q 'less than the minimum' "$tmp/err"
[ "$(wc -l < "$tmp/zfs")" = 2 ] || die "refused create touched the pool"
