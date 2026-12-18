#!/bin/sh
# Fast command-fixture tests for the host Ceph backup helper; needs POSIX shell + coreutils.
set -eu
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
tmp=${TMPDIR:-/tmp}/volctl-ceph-backup-test.$$$$
umask 077
mkdir "$tmp"
cleanup() { rm -rf -- "$tmp"; }
trap cleanup EXIT HUP INT TERM
. "$here/volctl-ceph-backup"
calls=$tmp/calls
image=pool/vols/vol-01234567
size=4096
ceph_need_vol() { [ "$1" = vol-01234567 ]; }
ceph_crypto_check() { [ "$1" = vol-01234567 ]; }
ceph_image() { [ "$1" = vol-01234567 ] && printf '%s\n' "$image"; }
ceph_rbd() { printf '%s\n' "$*" >> "$calls"; case "$1" in export) cat "$tmp/snapshot";; *) return 0;; esac; }
printf 'ciphertext backup fixture\000with header' > "$tmp/snapshot"
ceph_backup vol-01234567 snap-1 > "$tmp/exported"
cmp "$tmp/snapshot" "$tmp/exported"
grep -Fx 'export pool/vols/vol-01234567@snap-1 -' "$calls" >/dev/null
if ceph_backup vol-01234567 '../bad' > /dev/null 2>&1; then
	echo 'backup accepted invalid snapshot name' >&2; exit 1
fi
ceph_map() { printf '%s\n' "$tmp/device"; }
ceph_unmap() { printf 'unmap %s\n' "$1" >> "$calls"; }
ceph_crypto_verify() { [ "$1" = vol-01234567 ] && [ -f "$2" ]; }
blockdev() { case "$1" in --getsize64) wc -c < "$2";; --flushbufs) return 0;; esac; }
truncate -s "$size" "$tmp/device"
head -c "$size" /dev/urandom > "$tmp/expected"
ceph_restore vol-01234567 < "$tmp/expected"
cmp "$tmp/device" "$tmp/expected"
grep -Fx 'unmap vol-01234567' "$calls" >/dev/null
truncate -s "$size" "$tmp/device"
if ceph_restore vol-01234567 < /dev/null > /dev/null 2>&1; then
	echo 'restore accepted a truncated stream' >&2; exit 1
fi
truncate -s "$size" "$tmp/device"
if (cat "$tmp/expected"; printf x) | ceph_restore vol-01234567 > /dev/null 2>&1; then
	echo 'restore accepted an overlong stream' >&2; exit 1
fi
printf '%s\n' 'Ceph encrypted backup/restore fixtures passed'
