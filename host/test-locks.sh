#!/bin/sh
# Probe from a second open file description while the protected action runs.
# A competing exclusive lock would fail even if a writer only took a shared lock.
set -eu
tmp=$(mktemp -d)
trap 'command rm -rf "$tmp"' EXIT
volctl=$(dirname "$0")/volctl
eval "$(sed -n -e '/^die()/p' -e '/^nqn()/p' -e '/^lock_shared()/,/^# ---- commands /p' -e '/^parse_opts()/,/^}/p' -e '/^check_min_free()/,/^}/p' -e '/^cmd_create()/,/^}/p' "$volctl")"
LOCK=$tmp/lock
assert_exclusive() {
	if flock -sn "$1" true; then die "shared access during $2"; else [ $? = 1 ] || die "cannot probe $1"; fi
}

# Exercise create through the final stamp, substituting only storage and logging.
OWNER=test
VOLROOT=pool/vols
ENVIRONMENT= NAME= LIFECYCLE= CLASS=
require_environment() { :; }
init_root() { :; }
claim_index() { echo 0; }
newid() { echo vol-ab; }
zfs_write_policy() { :; }
class_zfs_opts() { :; }
zfs() { [ "$1" = create ]; }
event() { :; }
stamp_new() {
	sum=$(printf '%s/%s' "$OWNER" "$NAME" | sha256sum)
	assert_exclusive "$LOCK.claim.${sum%% *}" claim
	assert_exclusive "$LOCK.$1" volume
	flock -n "$LOCK.vol-cd" true
}
(lock_shared; cmd_create 1G --name pvc-test) >/dev/null

# A retry of a claim whose create finished takes over that volume; another size is refused.
claim_index() { echo 1 vol-ef; }
claim_made() { [ "$1 $2" = "vol-ef 1G" ]; }
[ "$(lock_shared; cmd_create 1G --name pvc-test)" = vol-ef ] || die "retry did not take over the volume"
! (lock_shared; cmd_create 2G --name pvc-test) >/dev/null 2>&1 || die "a claim changed size"

# All properties of a volume go in one zfs set, whatever is empty.
eval "$(sed -n '/^setp()/,/^}/p' "$volctl")"
P=p
zfs() { echo "$*"; }
[ "$(setp vol-ab state=available host= attached=)" = "set p:state=available p:host=- p:attached=- pool/vols/vol-ab" ] || die "properties not set together"

# Check all three configfs critical sections before any real filesystem access.
NVMET=$tmp
PORT_ID=1
NQN_PREFIX=nqn.test
nvmet_setup() { assert_exclusive "$LOCK.configfs" setup; }
mkdir() { assert_exclusive "$LOCK.configfs" initiator; }
ln() { assert_exclusive "$LOCK.configfs" link; }
rm() { assert_exclusive "$LOCK.configfs" unlink; }
nvmet_up
nvmet_link vol-ab "$tmp/subsystem" nqn.host
nvmet_unlink vol-ab "$tmp/subsystem"
