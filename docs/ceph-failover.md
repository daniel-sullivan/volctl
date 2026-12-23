# Two-host krbd takeover check

Use two Linux targets A and B during a planned outage test. Use the project
client, not an administrator, for every map. Run the same setup on both as
root with POOL, OWNER and RUN (a fresh UUID shared by the two targets) set.
Use the existing Ceph admin environment only for the monitor reads.

~~~bash
set -eu -o pipefail
conf=/etc/volctl/ceph/$POOL
img=$POOL/failover-$RUN
peer=$POOL/control-$RUN
r() { rbd --conf "$conf/ceph.conf" --id "$OWNER" --keyring "$conf/keyring" "$@"; }
map_image() {
    r device map --device-type krbd --options noshare,exclusive,lock_on_read,lock_timeout=20 "$1"
}
inspect() { cat /sys/bus/rbd/devices/"${1#/dev/rbd}"/{name,client_id,client_addr}; }
verify() { dd if="$1" bs=4096 count=1 iflag=direct status=none | sha256sum; }
~~~

On A, create only these two disposable images. Save both client IDs and
addresses (including the nonce after the slash), and the first digest.

~~~bash
r create --size 32M --image-feature layering,exclusive-lock "$img"
r create --size 32M --image-feature layering,exclusive-lock "$peer"
a=$(map_image "$img")
p=$(map_image "$peer")
dd if=/dev/urandom of="$a" bs=4096 count=1 oflag=direct conv=fsync
verify "$a"
verify "$p"
inspect "$a"
inspect "$p"
test "$(cat /sys/bus/rbd/devices/${a#/dev/rbd}/client_id)" != "$(cat /sys/bus/rbd/devices/${p#/dev/rbd}/client_id)"
r lock ls "$img"
r status "$img"
~~~

On B, verify that mapping fails **because A still holds the lock** even if A
has lost contact with Kubernetes. Confirm A's watch and lock before and after.
A must still be able to read both devices. An unrelated error is not a pass.

~~~bash
r status "$img"
if unexpected=$(map_image "$img"); then
    r device unmap "$unexpected"
    echo 'FAIL: mapped while A held the lock' >&2
    exit 1
fi
r lock ls "$img"
r status "$img"
~~~

Now isolate A from Ceph without unmapping, or power A off abruptly in the
planned host test. A graceful unmap releases the lock and does not test
fencing. On B, once the watch disappears, check the old lock still exists,
map and compare the digest with A's. Record the takeover time and new holder.

~~~bash
r status "$img"
r lock ls "$img"
date -u --iso-8601=seconds
b=$(map_image "$img")
verify "$b"
inspect "$b"
r lock ls "$img"
date -u --iso-8601=seconds
~~~

On the admin host, check the blocklist for A's **exact first client address**,
not its peer. Compare the listed expiry to the takeover timestamp plus one year.

~~~bash
ceph config get mon mon_osd_blocklist_default_expire
ceph osd blocklist ls
date -u -d '+31536000 seconds' --iso-8601=seconds
~~~

For an isolation test, restore A's network with B still mapped. On A, a direct
write on the original device must fail with an I/O error; a hung request is
inconclusive. The control image must still work. Skip this block if A rebooted:
old device numbers may have been reassigned. Repeat with isolation if needed.

~~~bash
inspect "$a"
if dd if=/dev/zero of="$a" bs=4096 count=1 oflag=direct conv=fsync; then
    echo 'FAIL: fenced client wrote' >&2
    exit 1
fi
verify "$p"
r device unmap "$a"
r device unmap "$p"
~~~

On B, compare the digest again before cleaning up only this run's images.

~~~bash
verify "$b"
r device unmap "$b"
r rm "$img"
r rm "$peer"
~~~

Separately, time a real reschedulable pod with an encrypted Ceph PVC. Record
its serving-host annotation and a synced file's digest before the outage.
Measure from the last successful file read until the replacement pod reads
the same digest on another host while A stays down, without manual detach or
finalizer edits. Record both hosts, both attachment UIDs and the elapsed time.
A StatefulSet waiting for deletion of the original pod needs node remediation
before Kubernetes requests the replacement attachment.
