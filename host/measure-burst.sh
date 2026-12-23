#!/bin/bash
# Run on an isolated test target with a scratch pool. Measures host create
# and export, not Kubernetes or guest mounts. No existing volume is used.
# VOLCTL_SELECT=... VOLCTL_OWNER=... VOLCTL_ENVIRONMENT=... bash measure-burst.sh NQN [8 24 80]
set -euo pipefail
: "${VOLCTL_SELECT:?select test pool}" "${VOLCTL_OWNER:?select test owner}" "${VOLCTL_ENVIRONMENT:?select test environment}"
initiator=${1:?supply an allowed test initiator NQN}
shift
if (($# == 0)); then set -- 8 24 80; fi
cleanup() {
    local file id failed=0
    wait
    for file in "$run"/*.id; do
        [[ -e $file ]] || continue
        if [[ ! -s $file ]]; then rm "$file"; continue; fi
        read -r id <"$file" || { failed=1; continue; }
        if [[ $id =~ ^vol-[0-9a-f]+$ ]] && volctl detach "$id" "$initiator" && volctl delete "$id"; then
            rm "$file"
        else
            echo "cleanup failed for $file ($id)" >&2
            failed=1
        fi
    done
    ((failed == 0)) || return 1
    rmdir "$run"
}
measure() {
    local n=$1 start=$2 id created end
    volctl create "${SIZE:-1G}" --class scratch --lifecycle persistent --environment "$VOLCTL_ENVIRONMENT" \
        --name "pvc-$(cat /proc/sys/kernel/random/uuid)" >"$run/$n.id" || return 1
    read -r id <"$run/$n.id" || return 1
    created=$(date +%s%3N)
    volctl attach "$id" "$initiator" >/dev/null || return 1
    end=$(date +%s%3N)
    printf '%s\t%d\t%d\t%d\n' "$id" "$((created-start))" "$((end-created))" "$((end-start))"
}
for count in "$@"; do
    [[ $count =~ ^[1-9][0-9]*$ ]] || exit 2
    run=$(mktemp -d)
    trap cleanup EXIT
    printf '# %d volumes\nid\tcreated_ms\tattach_ms\ttotal_ms\n' "$count"
    pids=()
    start=$(date +%s%3N)
    for ((i=0; i<count; i++)); do
        measure "$i" "$start" &
        pids+=("$!")
    done
    failed=0
    for pid in "${pids[@]}"; do wait "$pid" || failed=1; done
    ((failed == 0)) || exit 1
    trap - EXIT
    cleanup
done
