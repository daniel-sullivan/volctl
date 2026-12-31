#!/bin/sh
# Ceph encryption provider tests: the hook contract with a recorded cryptsetup, then real
# LUKS2 headers on image files (needs cryptsetup and jq; no devices, root or Ceph cluster).
set -eu
POOL=proof
OWNER=proof-owner
ENVIRONMENT=alpha
CONF_DIR=/unused
here=$(dirname "$0")
. "$here/volctl-ceph"
. "$here/volctl-crypto"
die() { printf '%s\n' "$*" >&2; exit 1; }
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
key_location() {
	[ -f "$tmp/$ENVIRONMENT.key" ] || die "missing encryption key file for $ENVIRONMENT"
	printf 'file://%s/%s.key\n' "$tmp" "$ENVIRONMENT"
}
v=vol-a1b2c3d4

# Image sizes: whole MiB of plaintext plus the pinned 16 MiB header.
[ "$(volume_crypto_raw_size 1)" = 17825792 ]
[ "$(volume_crypto_raw_size 1048576)" = 17825792 ]
[ "$(volume_crypto_raw_size 1048577)" = 18874368 ]
[ "$(volume_crypto_raw_size 10737418240)" = 10754195456 ]
for bad in '' 0 012 -1 1M 1.5; do
	if volume_crypto_raw_size "$bad" >/dev/null; then die "invalid size accepted: $bad"; fi
done

# A missing environment key fails the check before any cryptsetup call.
cryptsetup() { die "cryptsetup called without a key"; }
if volume_crypto_check 2>/dev/null; then die "missing key accepted"; fi
if volume_crypto_format "$v" /dev/rbd0 2>/dev/null; then die "format ran without a key"; fi
if volume_crypto_open "$v" /dev/rbd0 2>/dev/null; then die "open ran without a key"; fi
head -c 32 /dev/urandom > "$tmp/alpha.key"
head -c 32 /dev/urandom > "$tmp/beta.key"
volume_crypto_check

# Contract: exact cryptsetup argv, nothing on stdout but the opened device.
cryptsetup() { printf '%s\n' "$*" >> "$tmp/calls"; printf 'noise\n'; }
volume_crypto_format "$v" /dev/rbd0 > "$tmp/out"
[ ! -s "$tmp/out" ]
[ "$(cat "$tmp/calls")" = "luksFormat --batch-mode --type luks2 --offset 32768 --pbkdf pbkdf2 --pbkdf-force-iterations 1000 --key-file $tmp/alpha.key --keyfile-size 32 /dev/rbd0" ]
VOLUME_CRYPTO_MAPPER=$tmp/mapper
mkdir "$VOLUME_CRYPTO_MAPPER"
: > "$tmp/calls"
[ "$(volume_crypto_open "$v" /dev/rbd0)" = "$VOLUME_CRYPTO_MAPPER/volctl-$v" ]
[ "$(cat "$tmp/calls")" = "open --allow-discards --type luks2 --key-file $tmp/alpha.key --keyfile-size 32 /dev/rbd0 volctl-$v" ]
: > "$tmp/calls"
volume_crypto_close "$v"
[ ! -s "$tmp/calls" ] # not open: nothing to close

# An open mapping is reused only over the same RBD device.
: > "$VOLUME_CRYPTO_MAPPER/volctl-$v"
cryptsetup() {
	printf '%s\n' "$*" >> "$tmp/calls"
	[ "$1" = status ] && printf '/dev/mapper/%s is active.\n  type:    LUKS2\n  device:  /dev/rbd3\n' "$2"
	return 0
}
[ "$(volume_crypto_open "$v" /dev/rbd3)" = "$VOLUME_CRYPTO_MAPPER/volctl-$v" ]
if volume_crypto_open "$v" /dev/rbd4 >/dev/null; then die "mapping over another device reused"; fi
if grep -q '^open' "$tmp/calls"; then die "open mapping reopened"; fi
: > "$tmp/calls"
volume_crypto_close "$v"
[ "$(cat "$tmp/calls")" = "close volctl-$v" ]

# Volume IDs become device-mapper names: reject anything that is not a volctl ID.
[ "$(_volume_crypto_mapper "$v")" = "volctl-$v" ]
for id in '' vol- vol-A1 ../vol-a1 vol-a1/b -vol-a1; do
	if _volume_crypto_mapper "$id" || volume_crypto_format "$id" /dev/rbd0 || volume_crypto_open "$id" /dev/rbd0 || \
		volume_crypto_close "$id" || volume_crypto_verify "$id" /dev/rbd0; then
		die "invalid volume ID accepted: $id"
	fi
done
if volume_crypto_format "$v" '' || volume_crypto_open "$v" ''; then die "empty device accepted"; fi

# Real LUKS2 headers: an image opens only with its own environment's key.
unset -f cryptsetup
command -v cryptsetup >/dev/null || die "cryptsetup is required"
img=$tmp/image
truncate -s "$(volume_crypto_raw_size 1048576)" "$img"
volume_crypto_format "$v" "$img"
volume_crypto_verify "$v" "$img"
[ "$(cryptsetup luksDump --dump-json-metadata "$img" | jq -r '.segments["0"].offset')" = 16777216 ]
if ENVIRONMENT=beta volume_crypto_verify "$v" "$img" 2>/dev/null; then die "another environment's key opened the image"; fi
if grep -q "$(od -An -tx1 "$tmp/alpha.key" | tr -d ' \n')" "$img"; then die "key stored in the image"; fi

# A header with another layout is not a volctl image, even with the right key.
other=$tmp/other
truncate -s 24M "$other"
cryptsetup luksFormat --batch-mode --type luks2 --pbkdf pbkdf2 --pbkdf-force-iterations 1000 \
	--key-file "$tmp/alpha.key" --keyfile-size 32 --offset 40960 "$other"
if volume_crypto_verify "$v" "$other"; then die "foreign LUKS2 layout accepted"; fi
if volume_crypto_verify "$v" "$tmp/beta.key" 2>/dev/null; then die "non-LUKS data accepted"; fi
echo 'volctl-crypto: ok'
