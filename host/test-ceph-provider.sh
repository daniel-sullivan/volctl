#!/bin/sh
# Focused provider contract tests; no devices, secrets or Ceph cluster required.
set -eu
POOL=proof
OWNER=proof-owner
ENVIRONMENT=proof-env
CONF_DIR=/unused
NQN_PREFIX=nqn.2026-12.network.yatabe
NVMET=/nonexistent
published() { return 1; }
# The two simulated hosts below have independent lock directories.
lock_volume() { ceph_valid_vol "$1"; }
GRACE=600
. "$(dirname "$0")/volctl-ceph"
die() { printf '%s\n' "$*" >&2; exit 1; }
nqn() { printf '%s:%s\n' "$NQN_PREFIX" "$1"; }
now() { printf '12345\n'; }
parse_opts() { JSON=1; }
v=vol-a1b2c3d4
host=nqn.2014-08.org.nvmexpress:uuid:node1

# Simulated parser diagnostics contain arbitrary sensitive text; only a fixed
# operation label and exit status may escape, while success stdout is intact.
rbd() { printf 'SYNTHETIC_SECRET_SENTINEL\n' >&2; return 17; }
if err=$(ceph_rbd list 2>&1); then die "failed rbd was accepted"; else rc=$?; fi
[ "$rc" -eq 17 ]
[ "$err" = 'rbd list failed (status 17); client diagnostics suppressed' ]
rbd() { printf 'safe-output\n'; }
[ "$(ceph_rbd list)" = safe-output ]

for id in vol- vol-a/b vol-a.. vol-aA -vol-a a; do
	if ceph_valid_vol "$id"; then die "invalid ID accepted: $id"; fi
done
ceph_valid_vol "$v"
new=$(ceph_newid)
ceph_valid_vol "$new"
[ "${#new}" -eq 36 ]
ceph_rbd() { printf '%s\n' "$*"; }
[ "$(ceph_create_raw "$v" 17825792)" = "create --size 17M --image-feature layering,exclusive-lock proof/$v" ]
if ceph_create_raw "$v" 1048577; then die "unaligned RBD size accepted"; fi

# Reject an owner or environment mismatch before touching credentials or RBD.
for scope in foreign:proof-env proof-owner:foreign; do
	if out=$(VOLCTL_POOLS="$POOL" VOLCTL_SELECT="$POOL" VOLCTL_ADDR=127.0.0.1 \
		VOLCTL_CEPH_POOLS="$POOL=$scope" VOLCTL_OWNER="$OWNER" VOLCTL_ENVIRONMENT="$ENVIRONMENT" \
		"$(dirname "$0")/volctl" list --json 2>&1); then
		die "mismatched pool scope accepted: $scope"
	fi
	case "$out" in *'not served for this owner and encryption environment'*) ;; *) die "$out";; esac
done

stub_meta() { jq -cn --argjson payload "$1" '{"volctl.state":($payload|tojson)}'; }
meta=$(jq -cn --arg id "$v" --arg owner "$OWNER" --arg environment "$ENVIRONMENT" --arg format "$CEPH_FORMAT" \
	--arg host "$host" '{$id,$owner,$environment,$format,$host,state:"in-use",size:123,class:"persistent",name:"test"}')
[ "$(stub_meta "$meta" | ceph_decode "$v")" = "$meta" ]
for field in id owner environment format host state; do
	bad=$(printf '%s\n' "$meta" | jq -c --arg field "$field" '.[$field] = "wrong"')
	[ -z "$(stub_meta "$bad" | ceph_decode "$v")" ] || die "wrong $field accepted"
done

# A missing credential/failed cluster call must not look like an empty pool.
ceph_rbd() { echo '[]'; }
[ "$(ceph_watchers)" = complete ] || die 'empty pool not confirmed'
ceph_rbd() {
	case "$1" in
		list) echo '["vol-aa","vol-bb"]';;
		status) case "$4" in
			*/vol-aa) echo '{"watchers":[{"client":7}]}';;
			*) echo "$watch_reply";;
		esac;;
	esac
}
watch_reply='{"watchers":[]}'
[ "$(ceph_watchers)" = '{"image":"vol-aa","clients":[7]}
{"image":"vol-bb","clients":[]}
complete' ] || die 'incomplete project watcher scan'
watch_reply='{}'
if ceph_watchers >/dev/null 2>&1; then die 'missing watcher list accepted'; fi
ceph_rbd() { return 1; }
if ceph_watchers >/dev/null 2>&1; then die 'unreachable Ceph accepted'; fi
if ceph_list --json; then die "unavailable cluster looked empty"; fi
ceph_rbd() {
	case "$1" in
		list) printf '["%s"]\n' "$v";;
		image-meta) stub_meta "$meta";;
		*) return 1;;
	esac
}
[ "$(ceph_list --json | jq -r '.[0].id')" = "$v" ]
ceph_rbd() {
	[ "$1" = image-meta ] && [ "$5" = "$POOL/$v" ] || return 1
	stub_meta "$meta"
}
[ "$(ceph_list --id "$v" --json | jq -r '.[0].id')" = "$v" ] || die "exact lookup read unrelated images"
ceph_rbd() { return 2; }
if ceph_list --id "$v" --json; then die "missing pool looked empty"; fi
ceph_rbd() { if [ "$1" = list ]; then echo '[]'; else return 2; fi; }
[ "$(ceph_list --id "$v" --json)" = '[]' ] || die "absent image not recognized"

# The active RBD mapping holds the exclusive lock. Detach must never write
# image metadata while removing the export and mapping.
ceph_need_vol() { :; }
ceph_store() { die "detach wrote metadata"; }
NVMET=/nonexistent
nvmet_unpublish() { printf 'unpublish\n'; [ "$unpublish_ok" = yes ]; }
volume_crypto_close() { printf 'close\n'; }
ceph_unmap() { printf 'unmap\n'; }
ceph_log() { :; }
unpublish_ok=no
if trace=$(ceph_detach "$v" 2>/dev/null); then die "failed unpublish reported success"; fi
[ "$trace" = 'unpublish' ]
unpublish_ok=yes
[ "$(ceph_detach "$v" "$host")" = 'unpublish
close
unmap' ]

# Failure releases only the mapping acquired by this attempt.
allow_host() { :; }
_volume_crypto_mapper() { printf '%s\n' test-missing-mapper; }
ceph_mapped() { printf '%s\n' "$prior_map"; }
ceph_map() { printf '%s\n' /dev/rbd1; }
volume_crypto_open() { return 1; }
nvmet_unpublish() { printf '%s\n' unpublish; }
volume_crypto_close() { printf '%s\n' close; }
ceph_unmap() { printf '%s\n' unmap; }
prior_map=
if trace=$(ceph_publish "$v" "$host"); then die "failed open accepted"; fi
[ "$trace" = 'unpublish
close
unmap' ] || die "wrong cleanup: $trace"
prior_map=/dev/rbd1
if trace=$(ceph_publish "$v" "$host"); then die "failed open accepted"; fi
[ "$trace" = 'unpublish
close' ] || die "pre-existing mapping was removed: $trace"

# Model RBD's no-replace rename with a hard link. The inode is the immutable
# image identity; the file holds the image metadata. Run a second creator at
# each boundary, either while the first is paused or after it disappears.
. "$(dirname "$0")/volctl-ceph"
root=$(mktemp -d)
trap 'rm -rf -- "$root"' EXIT
claim_name=pvc-11111111-2222-3333-4444-555555555555
claim=$(ceph_claim_id "$claim_name")
ceph_valid_vol "$claim"
parse_opts() { NAME=$claim_name; CLASS=persistent; LIFECYCLE=persistent; JSON=1; }
require_environment() { :; }
volume_crypto_check() { :; }
volume_crypto_raw_size() { printf '%s\n' $(($1 + 16777216)); }

checkpoint() {
	[ "$step" = "$1" ] || return 0
	: >"$pool/.hit"
	case "$mode" in
		die) exit 88;;
		race) (step=; ceph_create 1M) >"$pool/.result" 2>"$pool/.err" || :;;
	esac
}
ceph_rbd() {
	local src dst
	case "$1" in
		create)
			for src do :; done
			src=$pool/${src##*/}
			(set -C; printf '{}\n' >"$src") || return 1
			checkpoint create;;
		image-meta)
			case "$2" in
				list) cat "$pool/${5##*/}";;
				set) stub_meta "$5" >"$pool/${3##*/}" || return 1; checkpoint stamp;;
			esac;;
		list) ls "$pool" | jq -R . | jq -s .;;
		info) printf '{"id":"%s"}\n' "$(stat -c %i "$pool/${4##*/}")";;
		rename)
			src=$pool/${2##*/}; dst=$pool/${3##*/}
			ln "$src" "$dst" 2>/dev/null || return 1
			[ "$mode" != ambiguous ] || return 1
			rm "$src" || return 1
			checkpoint rename;;
		rm)
			src=$pool/${2##*/}
			[ ! -e "$src.mapped" ] && rm "$src";;
		*) return 1;;
	esac
}
ceph_map() {
	: >"$pool/$1.mapped"
	checkpoint map
	printf '%s\n' "$pool/$1"
}
ceph_unmap() {
	# A crash inside the map command substitution also stops the parent.
	if [ "$mode:$step" = die:map ]; then exit 88; fi
	rm -f "$pool/$1.mapped"
	checkpoint unmap
}
volume_crypto_format() {
	[ "$1" = "$claim" ] && [ -e "$2.mapped" ] && [ "$mode" != fail_format ] || return 1
	printf '%s\n' "$step" >"$2"
	checkpoint format
}
volume_crypto_verify() {
	[ "$(cat "$2")" = "$step" ] && [ "$mode" != fail_verify ] || return 1
	checkpoint verify
}

for mode in race die; do
	for step in create map format verify unmap stamp rename; do
		pool=$root/$mode-$step
		mkdir "$pool"
		rc=0
		(ceph_create 1M) >"$pool/.first" 2>"$pool/.first-err" || rc=$?
		[ -e "$pool/.hit" ] || die "missed $mode:$step"
		if [ "$mode" = die ]; then
			[ "$rc" = 88 ] || die "unexpected crash status $rc at $step"
			(step=; ceph_create 1M) >"$pool/.result" 2>"$pool/.err" || :
		else
			[ "$(ls "$pool")" = "$claim" ] || die "leaked staging image at $step"
			if [ "$step" = rename ]; then
				[ "$rc" = 0 ] && [ "$(cat "$pool/.first")" = "$claim" ] || die 'first winner lost'
			else
				[ "$rc" = 1 ] || die "first creator did not lose at $step"
			fi
		fi
		if [ "$step" = rename ]; then
			[ ! -s "$pool/.result" ] || die 'second publish succeeded'
		else
			[ "$(cat "$pool/.result")" = "$claim" ] || die "retry failed at $mode:$step"
		fi
		ceph_list --json | jq -e --arg id "$claim" --arg name "$claim_name" \
			'length == 1 and .[0].id == $id and .[0].name == $name and .[0].state == "available"' >/dev/null || die "bad inventory at $mode:$step"
	done
done

step=
for mode in fail_format fail_verify ambiguous; do
	pool=$root/$mode
	mkdir "$pool"
	if (ceph_create 1M) >/dev/null 2>&1; then die "$mode reported success"; fi
	if [ "$mode" = ambiguous ]; then
		[ "$(stat -c %h "$pool/$claim")" = 2 ] || die 'removed a possible alias of the winner'
	else
		[ -z "$(ls "$pool")" ] || die "$mode left an image behind"
	fi
done

# Reusing a volume on a host requires the same attachment generation.
. "$(dirname "$0")/volctl-ceph"
VOLCTL_ATTACHMENT_DIR=$root/attachments
guarded=yes
ceph_need_vol() { :; }
allow_host() { :; }
ceph_deactivate() { printf 'deactivate\n' >>"$root/generation-trace"; [ "$deactivate_ok" = yes ]; }
ceph_publish() { printf 'publish\n' >>"$root/generation-trace"; }
ceph_log() { :; }
deactivate_ok=yes
ATTACHMENT_NAME=va-test
ATTACHMENT_UID=old-uid
ceph_attach "$v" "$host" >/dev/null
ceph_attach "$v" "$host" >/dev/null
[ "$(tr '\n' ',' <"$root/generation-trace")" = 'deactivate,publish,publish,' ] || die 'retry did not reuse its generation'
ATTACHMENT_UID=new-uid
deactivate_ok=no
if (ceph_attach "$v" "$host") >/dev/null 2>&1; then die 'in-use old generation accepted'; fi
[ "$(cut -d ' ' -f 1 "$(ceph_generation_file "$v")")" = old-uid ] || die 'failed cleanup changed generation'
deactivate_ok=yes
ceph_attach "$v" "$host" >/dev/null
[ "$(cut -d ' ' -f 1 "$(ceph_generation_file "$v")")" = new-uid ] || die 'new generation was not recorded'
if (ceph_reconcile_attachment "$v" old-uid "$host") >/dev/null 2>&1; then die 'stale cleanup removed replacement'; fi
ceph_reconcile_attachment "$v" new-uid "$host"
[ ! -f "$(ceph_generation_file "$v")" ] || die 'obsolete generation remained'

# A cold recovery never retires a different or unrecorded export.
mkdir -p "$root/conf/ceph/$POOL"
touch "$root/conf/ceph/$POOL/ceph.conf" "$root/conf/ceph/$POOL/keyring"
chmod 600 "$root/conf/ceph/$POOL/keyring"
# The runtime insists on a root-owned keyring; this test also runs unprivileged.
stat() {
	case "$*" in "-c %u:%a $CEPH_CONF/keyring") echo 0:600 ;; *) command stat "$@" ;; esac
}
CONF_DIR=$root/conf
CEPH_CONF=$CONF_DIR/ceph/$POOL
NVMET=$root/nvmet
lock_shared() { :; }
ceph_mapped() { printf '%s\n' "${mapped:-}"; }
_volume_crypto_mapper() { echo no-such-test-mapper; }
check_attachment() { ATTACHMENT_UID=new-uid; ATTACHMENT_NAME=va-test; }
ATTACHMENT_UID=new-uid
ATTACHMENT_NAME=va-test
mapped=
ceph_dispatch recover-attach "$v" "$host" new-uid va-test >/dev/null
[ "$(cat "$(ceph_generation_file "$v")")" = "new-uid $host va-test" ] || die 'cold recovery did not record generation'
ceph_dispatch recover-attach "$v" "$host" new-uid va-test >/dev/null
if (ceph_dispatch recover-attach "$v" "$host" old-uid va-test) >/dev/null 2>&1; then die 'recovery replaced another generation'; fi
rm "$(ceph_generation_file "$v")"
mkdir -p "$NVMET/subsystems/$(nqn "$v")"
if (ceph_dispatch recover-attach "$v" "$host" new-uid va-test) >/dev/null 2>&1; then die 'recovery accepted an unrecorded export'; fi
