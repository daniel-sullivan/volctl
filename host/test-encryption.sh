#!/bin/sh
# Run as root on a disposable Linux ZFS host with udev. Use two empty test pools.
set -eu
src=${1:?source test pool}; dst=${2:?destination test pool}
[ "$src" != "$dst" ]
volctl=$(dirname "$0")/volctl
for pool in "$src" "$dst"; do
	zfs list -H "$pool" >/dev/null
	if zfs list -H "$pool/vols" >/dev/null 2>&1 || zfs list -H "$pool/images" >/dev/null 2>&1; then
		echo "$pool already has volctl datasets; use empty disposable pools" >&2
		exit 1
	fi
done
tmp=$(mktemp -d)
cleanup() {
	if [ -f "$tmp/owner-volumes" ]; then
		while read -r cleanup_owner cleanup_volume; do
			if [ "$(zfs get -H -o value volctl:state "$src/vols/$cleanup_volume" 2>/dev/null)" = in-use ]; then
				VOLCTL_OWNER=$cleanup_owner VOLCTL_SELECT=$src "$volctl" detach "$cleanup_volume" || return 1
			fi
		done < "$tmp/owner-volumes"
	fi
	for pool in "$src" "$dst"; do
		for ds in "$pool/vols" "$pool/images"; do
			if zfs list -H "$ds" >/dev/null 2>&1; then zfs destroy -r "$ds" || return 1; fi
		done
	done
	rm -r -- "$tmp"
}
trap cleanup EXIT
export VOLCTL_POOL="$src" VOLCTL_POOLS="$src $dst" VOLCTL_ADDR=127.0.0.1 VOLCTL_CONFIG_DIR=$tmp/config
export VOLCTL_OWNER=dev
export VOLCTL_ENCRYPTED_POOLS="$src=dev $dst=dev"
export VOLCTL_ZFS_DISABLE_COMPRESSION_DEDUP=1
install -d -m 0700 "$VOLCTL_CONFIG_DIR/keys" "$VOLCTL_CONFIG_DIR/hosts" "$VOLCTL_CONFIG_DIR/owners"
umask 077
dd if=/dev/urandom of="$VOLCTL_CONFIG_DIR/keys/dev.key" bs=32 count=1 status=none
printf '%s\n' nqn.2014-08.org.nvmexpress:uuid:dev > "$VOLCTL_CONFIG_DIR/hosts/dev"
printf '%s\n' nqn.2014-08.org.nvmexpress:uuid:dev nqn.2014-08.org.nvmexpress:uuid:labs > "$VOLCTL_CONFIG_DIR/owners/dev"
key=file://$VOLCTL_CONFIG_DIR/keys/dev.key
source_cmd() { VOLCTL_SELECT=$src "$volctl" "$@"; }
dest_cmd() { VOLCTL_SELECT=$dst "$volctl" "$@"; }
zprop() { zfs get -H -o value "$1" "$2"; }
assert_volume_policy() {
	[ "$(zprop compression "$1")" = off ]
	[ "$(zprop dedup "$1")" = off ]
}
wait_dev() {
	for i in $(seq 15); do
		[ ! -b "$1" ] || return 0
		udevadm settle
		sleep 1
	done
	echo "$1 did not appear" >&2
	return 1
}
must_fail() {
	local expected=$1; shift
	if "$@" > "$tmp/error" 2>&1; then
		echo "unexpected success: $*" >&2; return 1
	fi
	grep -F "$expected" "$tmp/error"
}

# Every caller is registered in the same encryption environment, so a denial
# must come from the volume owner check, not an unrelated host or key check.
owners='code code-runners etla-dev monitoring'
for owner in $owners; do
	host=nqn.2014-08.org.nvmexpress:uuid:$owner
	printf '%s\n' "$host" > "$VOLCTL_CONFIG_DIR/owners/$owner"
	printf '%s\n' "$host" >> "$VOLCTL_CONFIG_DIR/hosts/dev"
done
owner_cmd() { local owner=$1; shift; VOLCTL_OWNER=$owner source_cmd "$@"; }

# Leave dst/vols unencrypted to exercise both local-root and inherited encrypted create.
zfs create -o mountpoint="/$src/vols" -o encryption=on -o keyformat=raw -o keylocation="$key" -o compression=lz4 -o dedup=on "$src/vols"
for owner in $owners; do
	volume=$(owner_cmd "$owner" create 64M --environment dev --class persistent)
	printf '%s %s\n' "$owner" "$volume" >> "$tmp/owner-volumes"
	subsystem=nqn.2026-12.network.yatabe:$volume
	host=nqn.2014-08.org.nvmexpress:uuid:$owner
	owner_cmd "$owner" attach "$volume" "$host"
	[ -L "/sys/kernel/config/nvmet/subsystems/$subsystem/allowed_hosts/$host" ]
	[ -L "/sys/kernel/config/nvmet/ports/1/subsystems/$subsystem" ]
	owner_cmd "$owner" detach "$volume"
	printf 'PASS owner=%s caller=%s attach and detach\n' "$owner" "$owner"
	for caller in $owners; do
		[ "$caller" != "$owner" ] || continue
		foreign_host=nqn.2014-08.org.nvmexpress:uuid:$caller
		if owner_cmd "$caller" attach "$volume" "$foreign_host" >"$tmp/stdout" 2>"$tmp/stderr"; then
			echo "unexpected attach success: $owner / $caller" >&2; exit 1
		fi
		grep -Fx "volctl: volume $volume is not owned by $caller" "$tmp/stderr"
		[ ! -e "/sys/kernel/config/nvmet/subsystems/$subsystem" ]
		for link in /sys/kernel/config/nvmet/ports/*/subsystems/"$subsystem"; do [ ! -e "$link" ] && [ ! -L "$link" ]; done
		[ ! -e "/sys/kernel/config/nvmet/hosts/$foreign_host" ]
		[ "$(zprop volctl:state "$src/vols/$volume")" = available ]
		printf 'PASS owner=%s caller=%s denied\n' "$owner" "$caller"
	done
done
v=$(source_cmd create 64M --environment dev --class persistent)
local_root=$(dest_cmd create 64M --environment dev --class persistent)
assert_volume_policy "$src/vols/$v"
assert_volume_policy "$dst/vols/$local_root"
[ "$(zprop encryptionroot "$src/vols/$v")" = "$src/vols" ]
[ "$(zprop encryptionroot "$dst/vols/$local_root")" = "$dst/vols/$local_root" ]
[ "$(zprop keyformat "$dst/vols/$local_root")" = raw ]
must_fail 'not allowed in encryption environment' source_cmd attach "$v" nqn.2014-08.org.nvmexpress:uuid:labs
must_fail 'does not serve requested' env VOLCTL_ENCRYPTED_POOLS="$src=dev $dst=labs" VOLCTL_SELECT="$dst" "$volctl" recv "$v" --environment dev
must_fail 'does not serve requested' source_cmd image-create rejected "$v"

sdev=/dev/zvol/$src/vols/$v
ddev=/dev/zvol/$dst/vols/$v
wait_dev "$sdev"
dd if=/dev/urandom of="$tmp/base" bs=16K count=1 status=none
dd if="$tmp/base" of="$sdev" bs=16K count=1 conv=fsync status=none
# A pre-existing source can carry old receive properties; the target must not
# inherit them. Setting properties does not rewrite already allocated blocks.
zfs set compression=lz4 dedup=on "$src/vols/$v"
source_cmd snapshot "$v" base
source_cmd send "$v" base --environment dev > "$tmp/stream"
dest_cmd recv "$v" --environment dev < "$tmp/stream"
assert_volume_policy "$dst/vols/$v"
[ "$(zprop volctl:owner "$dst/vols/$v")" = dev ]
dest_cmd check-received "$v" dev
[ "$(zprop encryptionroot "$dst/vols/$v")" = "$dst/vols/$v" ]
[ "$(zprop keylocation "$dst/vols/$v")" = "$key" ]
[ "$(zprop volmode "$dst/vols/$v")" = none ]

# A correct environment name is not sufficient: a wrong wrapping key must fail even
# if an earlier check succeeded, and must not expose the destination device.
install -d -m 0700 "$tmp/wrong/keys"
dd if=/dev/urandom of="$tmp/wrong/keys/dev.key" bs=32 count=1 status=none
wrong_dest() { VOLCTL_CONFIG_DIR=$tmp/wrong dest_cmd "$@"; }
must_fail 'wrong key' wrong_dest check-received "$v" dev
must_fail 'cannot unlock' wrong_dest adopt "$v"
[ "$(zprop volctl:state "$dst/vols/$v")" = migrated ]
[ "$(zprop keystatus "$dst/vols/$v")" = unavailable ]
[ ! -b "$ddev" ]

dd if=/dev/urandom of="$tmp/final" bs=16K count=1 status=none
dd if="$tmp/final" of="$sdev" bs=16K count=1 conv=fsync status=none
source_cmd snapshot "$v" final
source_cmd send "$v" final --from base --props --environment dev > "$tmp/stream"
dest_cmd recv "$v" --environment dev < "$tmp/stream"
assert_volume_policy "$dst/vols/$v"
dest_cmd check-received "$v" dev
dest_cmd adopt "$v"
wait_dev "$ddev"
dd if="$ddev" of="$tmp/readback" bs=16K count=1 status=none
cmp "$tmp/final" "$tmp/readback"
printf '%s\n' 'Encrypted ZFS full + incremental migration readback passed; wrong key did not expose the zvol'
