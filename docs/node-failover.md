# Automatic out-of-service marking

A dead kubelet may leave a terminating pod recorded as running. Kubernetes
can keep that pod's volume in its desired state indefinitely, so the usual
six-minute force-detach timer never starts. The [out-of-service taint](https://kubernetes.io/docs/concepts/cluster-administration/node-shutdown/#non-graceful-node-shutdown)
lets PodGC remove those pods and allows Kubernetes to detach their volumes.

**Off by default.** This affects every workload on a node. Enable only if the
cluster tolerates the partition behavior below. Kubernetes recommends checking
that the host is powered off. These observations cannot prove power loss.

Use one Kubernetes node per physical host, one project Ceph pool shared by
all those hosts, and the same pool configuration on each controller. Upgrade
the host provider and agents first. Complete the [Ceph mapping audit](../README.md)
and enable Ceph failover. Give only the controller service account patch on
nodes, get/list on nodes, and get/create/update on coordination.k8s.io leases
in kube-system. In addition to the existing operation permissions, agents need
get/list on VolumeAttachments. Add to the controller:

    --ceph-failover --node-failover --node-failover-pool=POOL --node-failover-delay=60s

Use the actual pool name for POOL. Check the controller logs and the
kube-system/volctl-node-failover Lease. Only its holder runs the checks.

1. Exactly one node must be Ready=Unknown. All others must be Ready=True,
   with distinct physical hosts and no existing out-of-service taint. Require
   at least three members and an exact match with the configured pool hosts.
   With two silent members there is no action. A partition without an etcd
   majority cannot commit a Lease renewal or a Node patch.
2. An operation submitted to the suspect's physical agent must remain unclaimed.
   Even a Running or failed response stops the attempt. Every surviving agent
   must answer and independently list the pool and inspect every RBD image.
   The scans must agree. Every watcher's numeric client ID and image must
   match a surviving agent's local krbd mapping. A successful empty scan
   counts; missing attachments, a missing reply, an unknown watcher or an
   incomplete scan do not establish absence. The pool must contain only
   volctl images and use the default RBD namespace.
3. After 60 seconds of successful observations by default, the leader
   conditionally deletes the still-unclaimed probe, rechecks membership and
   readiness, and patches the Node by UID and resource version. Errors, a late
   claim, a change of leader or replacement of the Node restart observation.
   The delay starts after the first successful checks, not at the power cut.
4. The marker is node.kubernetes.io/out-of-service=volctl-nodeshutdown:NoExecute.
   Reserve that value for volctl. The same patch records the physical host in
   the volctl.io/out-of-service-host annotation. On Ready=True the controller
   verifies the original host and unique cluster mapping and asks its agent
   for a fresh mapping audit. Only an explicit clean result removes that exact
   marker. Unrecorded, shared, obsolete or deleting mappings prevent return.
   The host agent runs independently of the CSI DaemonSet. Other taints,
   including an operator's nodeshutdown value, remain. Existing cordons stay.
   Retirement removes the Node; volctl drops its observation and never
   recreates the object. Let any active recovery finish before disabling the
   flag: a disabled controller neither sets nor clears taints.

A Ready node is never marked during an agent restart. An isolated guest or
a slow cluster-server restart also stays unmarked while the physical agent
can claim the probe, even after ten minutes. A short host reboot that returns
within the observation window gets no marker. A ten-minute whole-host reboot
may qualify. Once Ready and audited it automatically becomes eligible again,
subject to the ordinary scheduling rules. A living kubelet reporting False
never qualifies.

## Partition consequences

NoExecute evicts pods without a matching toleration. An isolated host can keep
running old processes until kubelet reconnects and terminates them or the host
stops. **There is no time bound on this overlap.** A live watcher vetoes the
marker. If the storage network also fails and the watch expires, a replacement
can start. The taint does not power off the old machine.

| Workload | What can overlap |
| --- | --- |
| Shared Ceph PVC | Processes may coexist. The same image cannot have two krbd writers: takeover requires exclusive locking and fences the old client when breaking its lock. The old process may see I/O errors. A single PostgreSQL instance using that PVC gets crash recovery, not protection for unflushed data, stale reads or external effects. |
| ZFS scratch | A replacement needing the same local volume waits for its original serving host; no other host acquires that disk. An independently provisioned scratch volume is different storage and both tasks could execute. |
| No volume | Both copies may perform work and external side effects for the entire partition. |
| StatefulSet or another fixed name | PodGC can free the name while its former process runs. Two instances may use the same identity. Ceph protects a shared image only; applications relying on unique identity need their own fencing. |
| CSI node DaemonSet | Without this toleration it is evicted too. It returns after the taint clears. The physical agent performs cleanup without waiting for the DaemonSet. |

For a real outage record the cut, Unknown transition, marker, attachment UID
change, replacement host, readiness and synced data readback. Verify the
return audit, marker removal and subsequent scheduling. The observation window
is only part of total recovery time.
