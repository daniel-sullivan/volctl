# volctl

EBS-style block volumes: ZFS zvols exported over NVMe/TCP (Linux nvmet), one subsystem per
volume, one allowed host. ZFS user properties (`volctl:*`) are the source of truth.

Runs on every host that offers a ZFS pool to the cluster (volctl-csi selects the backend per
StorageClass). Each host sets, in `/etc/volctl.conf`, `VOLCTL_POOL` (or `VOLCTL_POOLS`) and
`VOLCTL_ADDR`, the address its NVMe/TCP port (4420) listens on. Volumes live in `POOL/vols`.

To give an owner a separate IPv4 listener on the same storage host, set
`VOLCTL_LISTENERS="owner=2@192.0.2.20"` in `/etc/volctl.conf`, replacing the
example owner and address with the real owner and a locally assigned IPv4 address
reachable from authorized initiators. Unlisted owners keep configfs port ID 1 and
`VOLCTL_ADDR`. Each explicit owner needs a distinct configfs port ID (2–65535)
and address; the TCP port remains 4420. Point that owner's CSI backend and Incus
attachment backend at the same address. An existing port with different attributes
is refused, not reconfigured. Detach volumes on their original listener before
moving an owner to a new one. The per-volume owner and per-host NQN checks are unchanged.

Install on a systemd host: `host/install.sh SSH-TARGET POOL ADDR OWNER`;
use the same owner as the agent. A pool without its `POOL/vols` dataset lists as empty.
nvmet-tcp loaded at boot; `volctl reconcile` at boot and `volctl reap` every minute
(systemd units here; cron and an init script elsewhere). Label the host's node
`yatabe.network/volctl-agent=true` (k3s `node-label`).

The cluster never uses SSH. The CSI controller (`--backends pool=node@ip,...`) asks for volctl
work by creating `VolctlOperation` objects; the volctl-agent DaemonSet on each pool's node runs
them against the host's `/usr/sbin/volctl` and writes the result to the object's status. RBAC and
an admission policy let each agent answer only its own node's operations. The controller asks
every pool where a volume lives and gives the node that pool's NVMe/TCP address. StorageClasses
pick a pool with `parameters.pool` (default `--default-pool`).

A host that does not answer the reachability probe within four seconds counts as down.
The subsequent list can take the rest of the caller's time budget. If that expires,
the controller returns `DeadlineExceeded` and discards the incomplete inventory.
For a ZFS pool on several hosts the controller first records the chosen host on the
claim (`volctl.io/create-on`), so a retry goes to that host and waits for it rather than create a
second volume elsewhere. Any host serving a shared Ceph pool can retry a claim.
A volume on a down ZFS host can't be attached, detached or deleted until
that host is back; a guest's own mounts can always be removed.

Moving a volume to another pool: `kubectl annotate pvc NAME volctl.yatabe.network/pool=POOL`.
The migrator (in the controller) pre-copies while the workload runs (zfs send streamed agent to
agent), holds new pods for the PVC with a scheduling gate, deletes the running ones, sends the
final incremental, hands over and releases the pods: about 40 s of downtime. Volume id, NQN and
PV stay the same; replica counts are never touched. Progress is in the PVC's
`volctl.yatabe.network/*` annotations and Events. The source copy is kept (state `migrated`,
never served) for `volctl.yatabe.network/keep-source` (default 168h), then deleted.

### Block size

`parameters.volblocksize` on a StorageClass (`4k` to `128k`, a power of two) sets the
`volblocksize` of its new ZFS volumes; without it they get `16k`. It is fixed when a volume
is made, so existing volumes keep theirs. Large blocks suit large files written in order, and
waste less space on RAID-Z: with five disks in RAID-Z2 and 4K sectors, 16k blocks allocate
about a third more than 128k blocks. Small writes into large blocks are slower. Ceph pools
refuse the parameter. Upgrade the hosts' `volctl` before the driver.

### Several pools for scratch volumes

A class with `class: scratch` can list pools in order of preference:

```yaml
parameters:
  class: scratch
  pool: fast@host-a,overflow
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Delete
```

Each entry is a ZFS pool, or `POOL@HOST` for that pool on one host. A new volume goes to the
first entry with a reachable host that accepts it. Where several hosts serve the entry's
pool, the host of the pod's own node comes first, then the one with the fewest volumes. Here
volumes lie on `host-a`; while it is down, on the `overflow` pool of the node the pod runs
on; and on `host-a` again as soon as it answers. Existing volumes stay where they are. If no
listed pool can take the volume, the pod stays pending and the claim is retried. A pinned claim
(`volctl.io/create-on: POOL@HOST`, a pool of the class) still waits for its host. Classes
with `class: persistent` take one pool only and are placed as described above.

The pod's node reaches the driver through CSI topology. Start the node plugins with
`--topology` (and `--node-name` or `NODE_NAME`), and once each `CSINode` lists the key
`topology.volctl.csi.yatabe.network/node`, start the controller with it. In the other order the
provisioner refuses new claims of every class on nodes without the key; turn it off in reverse.
The node's host is its `--node-host-label`, or the node itself without that label. Volumes
report no topology: PVs get no node affinity, and every node can still use every volume.
Without the flag the list works, but has no preference for the pod's node.

Such a claim does not wait for a host that failed to answer, so an interrupted create can leave
an unused second volume there. Every ten minutes the controller deletes scratch volumes that no
node ever attached and whose claim is gone or bound to another volume.

Volumes are sparse: set `VOLCTL_MIN_FREE="overflow=20G"` in `/etc/volctl.conf` to refuse new
volumes on a pool with less free space, so that they go to the next host.

## Restarting a storage host

A volume on another host's ZFS pool survives that host's restart. The initiator connects with
`ctrl_loss_tmo=-1` and without `fast_io_fail_tmo`: reads and writes wait, for as long as it
takes, and continue once the host exports the volume again. A pod whose storage host never
returns therefore hangs until its volume is disconnected by hand.

Two things make the initiator give up its disk when the host is back, whatever its timeouts:
a namespace UUID other than before, and a connection refused because the volume is not
exported yet. volctl derives the UUID from the volume's NQN, and `volctl reconcile` prepares
all exports before it opens the port. That holds only if nothing else exports a volume first:
run one `volctl reconcile` for the whole host at boot, without `VOLCTL_OWNER`, and start the
agents after it (`After=volctl-reconcile.service`).

Volumes attached before the upgrade keep their random UUID until they are attached again, and
lose their disk at the next restart of their host.

## Shared pools and cluster ownership

Start each agent with a stable, unique `--owner=<cluster-id>` (lowercase letters,
digits and hyphens) and `--environment=<environment>` (empty for plaintext).
For Incus hosts, `--incus-environment` must match. Multiple clusters may use
the same pool; each sees and manages only volumes stamped with its owner.
Configure `/etc/volctl/owners/<owner>` on each storage host with that cluster’s
exact initiator NQNs, one per line; do not share NQNs between clusters. NQNs
are identifiers, so isolate the NVMe/TCP network between untrusted clusters.

Direct host commands require `VOLCTL_OWNER` and may select the encryption
environment with `VOLCTL_ENVIRONMENT`; run reap separately for each owner and
environment. At boot run reconcile once without an owner: it then restores the exports of
every owner. Before upgrading, explicitly stamp every existing
volume and image with `volctl:owner` after verifying its creating cluster.
Unstamped data is inaccessible until stamped; never infer ownership from a
name or an encryption environment. Properties are included in send streams
and checked on receive; backups must preserve ZFS user properties.

## Encrypted volumes

For migration to a specific host, use POOL@NODE in the pool annotation. This
also supports moving between hosts whose ZFS pools have the same name.

Agents select an environment independently of the pool. A legacy pool mapping
remains available to direct commands that do not set `VOLCTL_ENVIRONMENT`:

```sh
VOLCTL_ENCRYPTED_POOLS="dev-fast=dev dev-capacity=dev labs-fast=labs"
```

On each eligible host, provision the environment's 32-byte LUKS2 key at
/etc/volctl/keys/<environment>.key (root-owned, mode 0400 or 0600). Each project
uses its own key. Configure /etc/volctl/hosts/<environment> with allowed
initiator NQNs, one per line, and isolate networks between untrusted projects.
The NVMe export exposes the opened LUKS mapping; transport is plaintext.

Use parameters.environment and parameters.pool on the StorageClass. ZFS and
Ceph use the shared LUKS2 provider; ZFS stores ciphertext and disables compression
and deduplication. Requested capacity excludes the LUKS header. Existing native
ZFS encrypted volumes are not supported.

A new volume passes discards on, so blocks a filesystem trims return to the pool; whoever
reads the raw disks can then tell which blocks are empty, not what the others hold. The flag
is stored in the volume's LUKS2 header. A volume made by an older release keeps its blocks
until it is switched on once, on the host that has it open (I/O pauses for a moment; nothing
is detached):

    cryptsetup refresh --allow-discards --persistent \
        --key-file /etc/volctl/keys/ENVIRONMENT.key --keyfile-size 32 volctl-VOLUME

ZFS send streams carry ciphertext and the LUKS header. Migration requires the same
key on both hosts; the receiving host verifies it before adoption. Backup and
restore use the same stream.

Encrypted `image-create` and `clone` are rejected. In particular, the plaintext golden-image
path cannot silently decrypt an encrypted volume. CSI already rejects clone and snapshot
content sources for all volumes.

## Layout

Repeat a pool name in the controller's backend list for each host offering that
pool. The controller chooses the host with the fewest live ZFS volumes, breaking
ties by node name. Pending creates count toward placement. Subsequent operations
look up only the requested volume on each backend. ZFS placement still reads
the owner, state and claim name of each dataset to find existing claims.

Install the host scripts on all targets before updating agents, controller and
node images. Roll back in reverse order, restoring the host scripts last.
The updated clients pass filters to `list`. Volume locks are
shared across pools and projects on the same physical host. Keep their files
in place while the host is running. Reap and reconcile take the maintenance
lock exclusively; normal volume operations share it.

On an isolated encrypted test pool, run `bash host/measure-burst.sh HOSTNQN`
with `VOLCTL_SELECT`, `VOLCTL_OWNER` and `VOLCTL_ENVIRONMENT` set. This creates,
exports, times and removes batches of 8, 24 and 80 scratch volumes. It measures
host work only. Check provisioning, scheduling and mounts separately with pods.

- `host/` — volctl itself (POSIX sh), systemd units, installer.
- `csi/` — volctl-csi, the CSI driver (controller, node and per-host agent modes; see `--help`).
  Pools are given to the controller as `--backends pool=node@ip,...`. Build with `csi/Dockerfile`.
- `docs/` — notes on CI.

## Unprivileged Incus guests

Run one physical-host service per environment, with a kubeconfig for that
environment's cluster. Each service runs the existing operation agent and a
guest attachment service. Configure the encrypted pools, environment key and
NQN allowlist as described below; the host's NQN must be in that environment's
allowlist. The controller's backend names and addresses must match the host
service's backend list. Use a separate host NQN per environment and share its
hostnqn and hostid files with the corresponding guest node plugin, so CSI
publishes to the physical initiator.

Example host invocation (paths and addresses are deployment-specific):

    KUBECONFIG=/etc/volctl/dev.kubeconfig volctl-csi --mode=incus-host --node-name=host-a --volctl=/usr/sbin/volctl --stream-addr=192.0.2.10:4421 --backends=devpool=host-a@192.0.2.10 --hostnqn-file=/etc/volctl/dev-nvme/hostnqn --incus-environment=dev --incus-project=dev --incus-guests=node-a --incus-listen=/var/lib/volctl/expose

The service requires a running unprivileged guest with contiguous UID and GID
maps, and util-linux mount with ID-mapped bind support. Set the restricted
project's `restricted.devices.disk=allow` and `restricted.devices.disk.paths`
to the root-owned per-guest prefix below; leave proxy devices blocked. These
settings apply to the whole project. The prefix must contain only this guest's
socket and mapped views, never the backing mounts or another guest's files.
For the example, restrict the source path to `/var/lib/volctl/expose/node-a`.
Use a persistent host listen root so the guest can start before the service.
Bind the socket directory, not the socket inode, under a persistent guest path
so guest startup does not cover it with the `/run` tmpfs:

    incus --project dev config device add node-a volctl-socket disk source=/var/lib/volctl/expose/node-a/socket path=/var/lib/volctl/socket shift=false required=false

Run the guest node plugin with --mode=node, the shared --hostnqn-file,
--incus-endpoint=/var/lib/volctl/socket/attach.sock and --incus-guest=node-a. Mount the
socket and /var/lib/volctl/volumes into the node plugin container, with mount
propagation suitable for kubelet. The host must reach the Kubernetes API and
each configured NVMe/TCP target. Its Incus project and guest allowlist must
contain only guests of this environment. Do not expose these sockets to other
guests: the socket itself identifies the guest.

Current limit: one guest per environment per physical host. The service refuses
multiple guest names because CSI currently identifies the node by the physical
host NQN. Supporting more requires unique guest node IDs mapped to the host NQN.

For a staged volume the host verifies its environment and attached NQN, connects
the NVMe device, formats a blank ext4 filesystem if needed, mounts it and adds
an ID-mapped view under the restricted prefix as an Incus disk with `shift=false`.
The private backing mount is under `--incus-mount-root`, outside that prefix.
The guest plugin bind-mounts the passed path;
it does not access or format a block device. Unstage removes the disk device,
unmounts and disconnects it; the controller then unpublishes the volume.

## Upgrading from earlier builds

Before upgrading the Incus host service, unstage affected volumes and manually remove
any remaining volctl volume disk devices created by the earlier shift=true build.
Do not remove their backing volume data. The new service uses shift=false mapped views.

`--backends`, `--target-addr`, `VOLCTL_POOL` and `VOLCTL_ADDR` no longer have built-in defaults.
Existing deployments must set them explicitly (`--default-pool` now defaults to the first
`--backends` pool).

volctl-csi flags (placeholder values):

```
--backends=tank=node-1@192.0.2.10,fast=node-2@192.0.2.20
--default-pool=tank
--target-addr=192.0.2.10   # node mode, only for volumes attached before multi-pool support
```

`/etc/volctl.conf` on each host:

```
VOLCTL_POOL=tank
VOLCTL_ADDR=192.0.2.10
```

## Ceph RBD pools

Volctl can serve an encrypted RBD pool alongside ZFS. Use the same CSI driver,
StorageClass parameters, and host-side Incus attachment as for ZFS. An RBD pool
can have multiple physical NVMe/TCP targets in the controller's backend map; the PVC can
move between workload hosts without moving data between storage pools.

Each create attempt formats a unique `volctl-tmp-` image, verifies that the key
opens it, and writes the final volume metadata. Only then does it rename the
image to the claim's stable volume ID. A competing rename cannot overwrite the
winner. A retry finds the published volume even if the first reply was lost.
Interrupted creates can leave temporary images behind. They are hidden from
volume listings and are not reaped automatically. Check the RBD image IDs
before manual cleanup: an interrupted rename can leave two names for one image.

On the target, add the pool name to the space-separated `VOLCTL_POOLS` and set
`VOLCTL_CEPH_POOLS="pool=owner:environment"` in `/etc/volctl.conf`. For each such
pool, install the Ceph client config and owner-only CephX keyring at
`/etc/volctl/ceph/<pool>/ceph.conf` and `/etc/volctl/ceph/<pool>/keyring`. The
client ID is the volctl owner, and the CephX caps must be scoped to the pool.
Install `volctl-ceph` alongside `volctl`, the Ceph encryption hooks at
`/usr/local/libexec/volctl/volctl-crypto`, and make RBD, krbd, jq and cryptsetup
available on the physical target. Use the existing owner and environment host
NQN allowlists, with both containing every authorized workload node's NQN.

The hooks format each image as a LUKS2 container with cryptsetup on the target's
krbd mapping, keyed by the pool environment's key at
`/etc/volctl/keys/<environment>.key`: the same 32-byte, root-only file that
encrypts that environment's ZFS volumes. cryptsetup reads the key from that file;
nothing copies it. An image formatted for one environment does not open with
another environment's key. Each image holds a 16 MiB LUKS2 header ahead of its
data, so an RBD image is 16 MiB larger than the volume, rounded up to whole MiB.

Configure the pool in CSI as `pool=host@ip` entries, one per host, with `parameters.pool` and
`parameters.environment` set on its StorageClass. Volctl opens the encrypted
image only on the target and exports its logical device over NVMe/TCP; the
unprivileged guest gets an idmapped filesystem, not a key or raw device. The
controller records the serving host in Kubernetes VolumeAttachment metadata;
unpublishing removes the export and closes the mapping on that host.

For Ceph failover, set `mon_osd_blocklist_default_expire` to `31536000` on
the Ceph monitors before upgrading volctl. A host away for longer than a year
must be reinstalled before returning. The project's Ceph client needs
`mon 'profile rbd'` and pool-scoped `osd 'profile rbd pool=<pool>'`.
Kubernetes' unhealthy-node eviction and force-detach can initiate recovery.
When the attachment is deleting, the controller submits a detach. The agent
acknowledges it before waiting on the host lock. With the controller's
`--ceph-failover` flag enabled, after six seconds without completion on a
shared Ceph pool the controller re-reads the operation. It can cancel a
pending or still-running operation only with matching UID and resource
version. API errors, conflicts and failed replies require retry. If a host
can answer but immediately reports a Ceph failure, Kubernetes retries until
Ceph is reachable or the host stops answering. A guest still using its disk
keeps it. A stalled
host cannot prevent another from returning the complete Ceph inventory.
A replacement krbd map waits while the old lock holder has a watch; after its
watch expires krbd blocklists that client before breaking the lock. If a
terminating pod is still reported running, Kubernetes may never start the
force-detach timer. See [opt-in node failover](docs/node-failover.md) for
automatic out-of-service marking and its consequences for all workloads.
Local ZFS volumes wait for their original host.

Each new mapping uses krbd's `noshare` option so fencing one volume does not
fence another. Failover defaults to off. Give the host agents list access to
PersistentVolumes and get/list access to VolumeAttachments. Mount the host's
/run/volctl/attachments at --attachment-dir outside any service's removable
RuntimeDirectory. Upgrade scripts, agents, controller and node plugin, then
cycle legacy mappings to obtain fresh attachment UIDs. On every physical host
run the following for each project, with its agent's KUBECONFIG:

    volctl-csi --mode=audit-mappings --owner="$OWNER" --audit-pool="$POOL"

The audit lists unrecorded mappings, shared clients and stale attachment UIDs.
It exits nonzero until clear. Enable `--ceph-failover` on controllers only
after every audit succeeds. Existing publish contexts without UIDs continue
to work on their original, unrecorded exports.

Incus staging checks the local UID under the same lock as export retirement.
Every 15 seconds agents retry obsolete attachments. Any configured guest disk, even on a stopped guest, is preserved. If the guest disappears, the agent
removes the guest view, backing mount and NVMe controller before retiring
the export, LUKS and RBD mappings. For pre-upgrade mounts without UID records,
it preserves volumes that still have a PersistentVolume. Cleanup never deletes
an image.
See [the two-host krbd check](docs/ceph-failover.md).

For both ZFS and Ceph, give each agent permission to `get`
`volumeattachments` in `storage.k8s.io`. CSI attach and detach operations carry
the attachment name and UID in annotations. Under the volume lock the agent
checks that Kubernetes still has that generation and that its deletion state
matches the request. A late detach cannot remove a replacement export even
when the new attachment has the same name and initiator NQN.

Upgrade the host scripts (`volctl` and `volctl-ceph`) and agent permissions
first, then the host agent binary and controller image. Updated agents reject
old operations without a generation; the new controller retries with it.
The standalone `volctl attach` and `volctl detach` commands are unchanged.

On a credentialed target, `volctl snapshot VOL SNAP` creates an RBD snapshot.
`volctl backup VOL SNAP` streams a versioned backup containing the LUKS header
and ciphertext. `volctl restore < backup` verifies the image with the destination
environment's key and prints a new volume ID; it never writes into an existing
volume. Select the pool and matching owner through `VOLCTL_SELECT` and
`VOLCTL_OWNER` when running these host commands directly.

An attached Ceph volume has an exclusive krbd mapping. A separate `rbd snap
create` or `volctl snapshot` cannot obtain its lock and may fail with `EROFS`;
`volctl backup` needs a snapshot that already exists. To take a consistent copy
while an application remains online, use that application's supported backup
or replication mechanism, such as a database's native online backup, and follow
its restore instructions. A filesystem copy by itself does not make a running
database consistent.

For a storage-level copy, stop or quiesce the application and flush its writes,
then cleanly unmount and detach the volume through the normal CSI lifecycle.
Once the attachment and krbd mapping have been released, create an RBD snapshot
and stream it with `volctl backup`; resume the workload through its normal
attachment. Application-specific recovery may still be needed for a
crash-consistent snapshot. Do not remove the RBD lock or force a detach from a
live writer to make a snapshot: that breaks the single-writer fence.

## Releases

Each `v*` tag publishes a GitHub release with the host files as assets:
`volctl`, `volctl-ceph`, `volctl-ceph-backup`, `volctl-crypto`, the systemd
units and `SHA256SUMS`. Fetch them from
`https://github.com/daniel-sullivan/volctl/releases/download/<tag>/<file>`, for
example with Ansible `get_url` and
`checksum: sha256:https://github.com/daniel-sullivan/volctl/releases/download/<tag>/SHA256SUMS`.

## License

Apache License 2.0; see [LICENSE](LICENSE).
