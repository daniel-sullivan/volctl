# Sourced at the end of the real provider in TestCephTakeover. Hosts
# share image locks, watches and fenced clients in their parent directory.
stat() { echo 0:600; }
ceph_log() { :; }
ceph_need_vol() { CEPH_META='{"name":"pvc-test"}'; ceph_valid_vol "$1" || die 'bad volume'; }
volume_crypto_check() { :; }
_volume_crypto_mapper() { echo "test-$1"; }
volume_crypto_open() { touch "$CONF_DIR/$1.open"; echo "$CONF_DIR/$1.open"; }
volume_crypto_close() { rm -f "$CONF_DIR/$1.open"; }
nvmet_up() { :; }
nvmet_publish_device() { echo "$2" >"$CONF_DIR/$1.export"; }
nvmet_unpublish() { rm -f "$CONF_DIR/$1.export"; }
dd() { :; }
ceph_mapped() { if [ -f "$CONF_DIR/$1.map" ]; then echo /dev/rbd1; fi; }
ceph_rbd() {
	local image owner client
	image=$CONF_DIR/../$v
	owner=$(cat "$image.lock" 2>/dev/null || :)
	case "$1 $2" in
		'device map')
			[ "$6" = noshare,exclusive,lock_on_read,lock_timeout=20 ] || return 1
			[ -s "$(ceph_generation_file "$v")" ] || return 1
			if [ -n "$owner" ]; then
				[ ! -e "$image.watch" ] || return 1
				touch "$image.fenced-$owner"
			fi
			client=$(basename "$CONF_DIR")-$v-$$
			echo "$client" >"$image.lock"
			echo "$client" >"$CONF_DIR/$v.map"
			touch "$image.watch"
			echo /dev/rbd1;;
		'device unmap')
			[ ! -e "$CONF_DIR/$v.open" ] && [ ! -e "$CONF_DIR/$v.export" ] || return 1
			if [ "$(cat "$CONF_DIR/$v.map")" = "$owner" ]; then rm -f "$image.lock" "$image.watch"; fi
			rm -f "$CONF_DIR/$v.map";;
		'lock ls') printf '[{"locker":"%s"}]\n' "$owner";;
		'status --format') echo '{"watchers":[]}' ;;
		*) die "unexpected rbd action $*";;
	esac
}
