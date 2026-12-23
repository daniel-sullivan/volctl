#!/bin/sh
# Run as root on two disposable ZFS pools with dm-crypt and nvmet.
set -eu
src=$1; dst=$2
[ -n "$src" ] && [ -n "$dst" ] && [ "$src" != "$dst" ]
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export VOLCTL_POOL=$src VOLCTL_POOLS="$src $dst" VOLCTL_ADDR=127.0.0.1 VOLCTL_OWNER=test
export VOLCTL_CONFIG_FILE=$tmp/config-file
export VOLCTL_CONFIG_DIR=$tmp/config VOLCTL_ENCRYPTED_POOLS="$src=test $dst=test"
mkdir -p "$VOLCTL_CONFIG_DIR/keys" "$VOLCTL_CONFIG_DIR/owners" "$VOLCTL_CONFIG_DIR/hosts"
umask 077
dd if=/dev/urandom of="$VOLCTL_CONFIG_DIR/keys/test.key" bs=32 count=1 status=none
printf '%s\n' nqn.test > "$VOLCTL_CONFIG_DIR/owners/test"
printf '%s\n' nqn.test > "$VOLCTL_CONFIG_DIR/hosts/test"
volctl=$(dirname "$0")/volctl
source_cmd() { VOLCTL_SELECT=$src "$volctl" "$@"; }
dest_cmd() { VOLCTL_SELECT=$dst "$volctl" "$@"; }
v=$(source_cmd create 64M --class persistent --environment test)
sdev=/dev/zvol/$src/vols/$v
[ "$(zfs get -H -o value compression "$src/vols/$v")" = off ]
[ "$(zfs get -H -o value dedup "$src/vols/$v")" = off ]
[ "$(cryptsetup luksDump --dump-json-metadata "$sdev" | jq -r '.segments["0"].offset')" = 16777216 ]
source_cmd attach "$v" nqn.test
[ "$(blockdev --getsize64 "/dev/mapper/volctl-$v")" = 67108864 ]
printf 'volctl migration test' | dd of="/dev/mapper/volctl-$v" bs=1 conv=fsync status=none
source_cmd detach "$v"
source_cmd snapshot "$v" base
source_cmd send "$v" base --environment test > "$tmp/stream"
dest_cmd recv "$v" --environment test < "$tmp/stream"
dest_cmd check-received "$v" test
source_cmd attach "$v" nqn.test
printf 'delta' | dd of="/dev/mapper/volctl-$v" bs=1 seek=4096 conv=fsync status=none
source_cmd detach "$v"
source_cmd snapshot "$v" final
source_cmd send "$v" final --from base --environment test > "$tmp/stream"
dest_cmd recv "$v" --environment test < "$tmp/stream"
mkdir -p "$tmp/wrong/keys"
dd if=/dev/urandom of="$tmp/wrong/keys/test.key" bs=32 count=1 status=none
if VOLCTL_CONFIG_DIR=$tmp/wrong dest_cmd check-received "$v" test; then
 echo 'destination accepted wrong key' >&2; exit 1
fi
dest_cmd check-received "$v" test
source_cmd retire "$v" "$dst"
dest_cmd adopt "$v"
dest_cmd attach "$v" nqn.test
[ "$(dd if="/dev/mapper/volctl-$v" bs=1 count=21 status=none)" = 'volctl migration test' ]
[ "$(dd if="/dev/mapper/volctl-$v" bs=1 skip=4096 count=5 status=none)" = delta ]
dest_cmd detach "$v"
dest_cmd delete "$v"
source_cmd delete "$v"
echo 'ZFS LUKS2 migration passed'
