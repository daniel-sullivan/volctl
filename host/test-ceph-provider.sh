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
ceph_rbd() { return 1; }
if ceph_list --json; then die "unavailable cluster looked empty"; fi
ceph_rbd() {
	case "$1" in
		list) printf '["%s"]\n' "$v";;
		image-meta) stub_meta "$meta";;
		*) return 1;;
	esac
}
[ "$(ceph_list --json | jq -r '.[0].id')" = "$v" ]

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

# One image per claim, whichever host retries. The pool is a directory: an image
# is a file holding its metadata, and rm fails while it is mapped.
. "$(dirname "$0")/volctl-ceph" # drop the stubs above
pool=$(mktemp -d)
trap 'rm -rf -- "$pool"' EXIT
ceph_rbd() {
	case "$1 $2" in
		'create --size') eval "img=\${$#}"; (set -C; printf '{}\n' >"$pool/${img##*/}") 2>/dev/null;;
		'image-meta list') cat "$pool/${5##*/}";;
		'image-meta set') stub_meta "$(printf '%s' "$5" | jq -c .)" >"$pool/${3##*/}";;
		rm\ *) [ ! -e "$pool/mapped" ] && rm "$pool/${2##*/}";;
		*) return 1;;
	esac
}
claim_name=pvc-11111111-2222-3333-4444-555555555555
parse_opts() { NAME=$claim_name; CLASS=persistent; LIFECYCLE=persistent; }
require_environment() { :; }
volume_crypto_check() { :; }
volume_crypto_raw_size() { printf '%s\n' $(($1 + 16777216)); }
volume_crypto_format() { [ "$format_ok" = yes ]; }
ceph_map() { printf '%s\n' /dev/rbd1; }
ceph_unmap() { :; }
images() { ls "$pool" | grep -c '^vol-'; }

# The first host dies between create and stamp: a retry replaces the image.
format_ok=yes
claim=$(ceph_claim_id "$claim_name")
ceph_valid_vol "$claim"
printf '{}\n' >"$pool/$claim"
[ "$(ceph_create 1M)" = "$claim" ]
[ "$(images)" = 1 ]
# A retry after the stamp, before the caller saw the volume, creates nothing.
before=$(cat "$pool/$claim")
if (ceph_create 1M) >/dev/null 2>&1; then die 'second image for one claim'; fi
[ "$(images)" = 1 ] && [ "$(cat "$pool/$claim")" = "$before" ]
# An unfinished image still mapped elsewhere is left alone.
printf '{}\n' >"$pool/$claim"
: >"$pool/mapped"
if (ceph_create 1M) >/dev/null 2>&1; then die 'took over a mapped image'; fi
[ "$(cat "$pool/$claim")" = '{}' ]
rm "$pool/mapped"
# A failed create leaves nothing behind.
rm "$pool/$claim"
format_ok=no
if (ceph_create 1M) >/dev/null 2>&1; then die 'failed format accepted'; fi
[ ! -e "$pool/$claim" ]
