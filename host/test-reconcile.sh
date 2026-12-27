#!/bin/sh
# At boot every export of every owner is complete before the first one opens the port, and a
# volume keeps its namespace UUID. Runs the real script against fixture directories.
set -eu
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
dir=$(cd "$(dirname "$0")" && pwd)
export ZFS_STATE=$tmp/zfs FIXTURE=$tmp
die() { echo "$*" >&2; exit 1; }
sed -e "s|^NVMET=.*|NVMET=$tmp/nvmet|" -e "s|^LOCK=.*|LOCK=$tmp/lock|" -e "s|/dev/zvol/|$tmp/zvol/|" -e "s|VOLROOT_MNT=/|VOLROOT_MNT=$tmp/mnt/|" "$dir/volctl" > "$tmp/volctl"
cp "$dir/volctl-crypto" "$tmp/"
mkdir -p "$tmp/bin" "$tmp/nvmet/ports" "$tmp/nvmet/subsystems" "$tmp/nvmet/hosts" "$tmp/etc/owners"
cp "$dir/testdata/zfs" "$tmp/bin/"
for c in modprobe logger; do printf '#!/bin/sh\n' > "$tmp/bin/$c"; done
printf '#!/bin/sh\necho "none on /sys/kernel/config type configfs"\n' > "$tmp/bin/mount"
# configfs creates the children of a new object.
cat > "$tmp/bin/mkdir" <<'SH'
#!/bin/sh
/bin/mkdir "$@" || exit 1
case "$1" in
	*/ports/*) /bin/mkdir "$1/subsystems" ;;
	*/namespaces/1) echo 0 > "$1/enable" ;;
	*/subsystems/*) /bin/mkdir "$1/namespaces" "$1/allowed_hosts" ;;
esac
SH
cat > "$tmp/bin/ln" <<'SH'
#!/bin/sh
for last; do :; done
case "$last" in */ports/*)
	echo "$(($# - 2)) linked, $(cat "$FIXTURE"/nvmet/subsystems/*/namespaces/1/enable | grep -c 1) ready" >> "$FIXTURE/links" ;;
esac
exec /bin/ln "$@"
SH
chmod +x "$tmp"/bin/*
PATH=$tmp/bin:$PATH
cat > "$tmp/volctl.conf" <<'CONF'
VOLCTL_POOLS="fast shared slow absent"
VOLCTL_CEPH_POOLS="shared=one:one"
VOLCTL_ADDR=192.0.2.10
CONF
volume() { # pool id owner state host
	/bin/mkdir -p "$ZFS_STATE/$1/vols/$2" "$tmp/zvol/$1/vols" "$tmp/mnt/$1/vols"
	echo "$3" > "$ZFS_STATE/$1/vols/$2/volctl:owner"
	echo "$4" > "$ZFS_STATE/$1/vols/$2/volctl:state"
	echo "$5" > "$ZFS_STATE/$1/vols/$2/volctl:host"
	echo 1048576 > "$ZFS_STATE/$1/vols/$2/volsize"
	: > "$tmp/zvol/$1/vols/$2"
}
/bin/mkdir -p "$ZFS_STATE/absent"
echo nqn.a > "$tmp/etc/owners/one"
echo nqn.b > "$tmp/etc/owners/two"
volume fast vol-01 one in-use nqn.a
volume fast vol-02 two in-use nqn.b
volume slow vol-03 one in-use nqn.a
volume slow vol-04 one available -
run() { VOLCTL_CONFIG_FILE=$tmp/volctl.conf VOLCTL_CONFIG_DIR=$tmp/etc sh "$tmp/volctl" "$@"; }

run reconcile
[ "$(cat "$tmp/links")" = '3 linked, 3 ready' ] || die "port opened early: $(cat "$tmp/links")"
uuid() { cat "$tmp/nvmet/subsystems/nqn.2026-12.network.yatabe:$1/namespaces/1/device_uuid"; }
# Fixed for ever: a changed value costs every connected initiator its disk.
[ "$(uuid vol-01)" = 090bc2c2-1c03-8dbd-86b4-ad892e29d799 ] || die "UUID changed: $(uuid vol-01)"
[ "$(uuid vol-01)" != "$(uuid vol-02)" ]

# A volume that cannot be exported does not keep the others away.
rm -r "$tmp/nvmet/ports/1" "$tmp"/nvmet/subsystems/* "$tmp/links"
volume fast vol-05 two in-use nqn.unknown
if run reconcile 2>/dev/null; then die 'a failed export went unreported'; fi
[ "$(cat "$tmp/links")" = '3 linked, 3 ready' ] || die "with a failure: $(cat "$tmp/links")"

# Another run on a serving host changes nothing, and one owner stays with its own volumes.
rm -r "$ZFS_STATE/fast/vols/vol-05" "$tmp/links"
run reconcile
[ ! -e "$tmp/links" ] || die 'linked again'
rm -r "$tmp/nvmet/ports/1" "$tmp"/nvmet/subsystems/*
VOLCTL_OWNER=one run reconcile
[ "$(cat "$tmp/links")" = '2 linked, 2 ready' ] || die "one owner: $(cat "$tmp/links")"
if run list >/dev/null 2>&1; then die 'accepted another command without an owner'; fi
