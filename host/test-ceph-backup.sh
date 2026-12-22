#!/bin/sh
set -eu
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
umask 077
tmp=$(mktemp -d)
cleanup() { rm -rf -- "$tmp"; }
trap cleanup EXIT HUP INT TERM
POOL=proof OWNER=proof ENVIRONMENT=proof CONF_DIR=/unused
. "$here/volctl-ceph"
. "$here/volctl-ceph-backup"
calls=$tmp/calls
logical_size=4096
raw_size=1048576
source_id=vol-0123456789abcdef0123456789abcdef
new_id=vol-a1b2c3d4e5f60123456789abcdef0011
existing=$tmp/existing-destination
ceph_valid_vol() { case "$1" in vol-????????????????????????????????) return 0;; *) return 1;; esac; }
ceph_need_vol() { ceph_valid_vol "$1"; }
ceph_prop() { [ "$1" = "$source_id" ] && [ "$2" = size ] && printf '%s\n' "$logical_size"; }
volume_crypto_check() { return 0; }
volume_crypto_raw_size() { [ "$1" = "$logical_size" ] && printf '%s\n' "$raw_size"; }
ceph_image() { printf 'proof/%s\n' "$1"; }
ceph_is_block_device() { [ -f "$1" ]; }
ceph_unmap() { printf 'unmap %s\n' "$1" >> "$calls"; }
ceph_map() { : > "$tmp/newmapped"; printf '%s\n' "$tmp/newmapped"; }
ceph_stamp_new() { printf 'stamp %s %s\n' "$1" "$2" >> "$calls"; }
volume_crypto_verify() { [ "$1" = "$new_id" ] && [ -s "$2" ]; }
blockdev() { case "$1" in --getsize64) printf '%s\n' "$raw_size";; --flushbufs) return 0;; esac; }
od() { printf ' %s\n' a1 b2 c3 d4 e5 f6 01 23 45 67 89 ab cd ef 00 11; }
ceph_rbd() {
	printf 'rbd %s\n' "$*" >> "$calls"
	case "$1 $2" in
		device\ map) cp "$tmp/raw" "$tmp/snapshot-mapped"; printf '%s\n' "$tmp/snapshot-mapped";;
		device\ unmap) :;;
		export) cat "$tmp/raw";;
		create) truncate -s "$raw_size" "$tmp/newmapped";;
	 esac
	[ "$1" != rm ] || rm -f "$tmp/newmapped"
}
dd() {
	command dd "$@"
}
printf 'ciphertext-and-luks-header' > "$tmp/raw"
truncate -s "$raw_size" "$tmp/raw"
printf 'pre-existing owned volume bytes' > "$existing"
existing_before=$(cksum "$existing")
ceph_backup "$source_id" snap-1 > "$tmp/backup"
{ printf 'VOLCTL-CEPH-RAW-1\n%s\n%s\n' "$logical_size" "$raw_size"; cat "$tmp/raw"; } > "$tmp/expected"
cmp "$tmp/expected" "$tmp/backup"
ceph_restore < "$tmp/backup" > "$tmp/restored-id"
[ -s "$tmp/restored-id" ]
[ "$(cat "$tmp/restored-id")" = "$new_id" ]
grep -Fx "stamp $new_id $logical_size" "$calls" >/dev/null
grep -Fx "unmap $new_id" "$calls" >/dev/null
cmp "$tmp/raw" "$tmp/newmapped"
[ "$(cksum "$existing")" = "$existing_before" ]
stamps_before=$(grep -c '^stamp ' "$calls")
if { head -c 50 "$tmp/backup"; } | ceph_restore > /dev/null 2>&1; then echo 'truncated backup accepted' >&2; exit 1; fi
[ ! -e "$tmp/newmapped" ]
grep -F "rbd rm proof/$new_id" "$calls" >/dev/null
[ "$(cksum "$existing")" = "$existing_before" ]
if (cat "$tmp/backup"; printf x) | ceph_restore > /dev/null 2>&1; then echo 'overlong backup accepted' >&2; exit 1; fi
[ "$(grep -c '^stamp ' "$calls")" = "$stamps_before" ]
printf '%s\n' 'Ceph encrypted backup/restore fixtures passed'
