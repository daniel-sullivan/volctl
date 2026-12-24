package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"slices"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

const failoverMarker = "volctl-nodeshutdown"
const markedHost = "volctl.io/out-of-service-host"

func (c *controller) electFailoverLeader(ctx context.Context, label, pool string, delay time.Duration) {
	lock := &resourcelock.LeaseLock{LeaseMeta: metav1.ObjectMeta{Name: "volctl-node-failover", Namespace: "kube-system"}, Client: c.kube.CoordinationV1(), LockConfig: resourcelock.ResourceLockConfig{Identity: string(uuid.NewUUID())}}
	for ctx.Err() == nil {
		leaderelection.RunOrDie(ctx, leaderelection.LeaderElectionConfig{
			Lock: lock, LeaseDuration: 15 * time.Second, RenewDeadline: 10 * time.Second, RetryPeriod: 2 * time.Second,
			Callbacks: leaderelection.LeaderCallbacks{
				OnStoppedLeading: func() { log.Print("node failover leadership ended") },
				OnStartedLeading: func(ctx context.Context) {
					// Observations belong to one leadership term, never to the successor.
					f := nodeFailover{controller: c, label: label, pool: pool, delay: delay}
					defer f.reset()
					wait.UntilWithContext(ctx, func(ctx context.Context) {
						round, cancel := context.WithTimeout(ctx, 20*time.Second)
						defer cancel()
						if err := f.reconcile(round); err != nil {
							log.Printf("node failover: %v", err)
						}
					}, 5*time.Second)
				},
			},
		})
	}
}

type nodeFailover struct {
	*controller
	label, pool string
	delay       time.Duration
	candidate   *v1.Node
	pending     string
	probeUID    types.UID
	since       time.Time
}

func (f *nodeFailover) reset() {
	if f.pending != "" && f.probeUID != "" {
		ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
		defer cancel()
		_ = f.backends[f.pool].ops.dc.Resource(opGVR).Delete(ctx, f.pending, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &f.probeUID}})
	}
	f.probeUID = ""
	f.pending = ""
	f.candidate = nil
	f.since = time.Time{}
}

func nodeReady(n *v1.Node) v1.NodeCondition {
	for _, c := range n.Status.Conditions {
		if c.Type == v1.NodeReady {
			return c
		}
	}
	return v1.NodeCondition{}
}

func outOfService(t v1.Taint) bool { return t.Key == v1.TaintNodeOutOfService }
func ourMarker(t v1.Taint) bool {
	return outOfService(t) && t.Value == failoverMarker && t.Effect == v1.TaintEffectNoExecute
}

func (f *nodeFailover) complete(list *v1.NodeList) bool {
	if list.Continue != "" || len(list.Items) != len(f.servers[f.pool]) {
		return false
	}
	seen := map[string]bool{}
	for i := range list.Items {
		n := &list.Items[i]
		host := n.Labels[f.label]
		if n.UID == "" || host == "" || seen[host] || f.servers[f.pool][host] == nil || n.DeletionTimestamp != nil {
			return false
		}
		seen[host] = true
	}
	return true
}

// A single silent node must be a minority. Existing operator taints count too.
func (f *nodeFailover) suspect(list *v1.NodeList) *v1.Node {
	if len(list.Items) < 3 || !f.complete(list) {
		return nil
	}
	var suspect *v1.Node
	for i := range list.Items {
		n := &list.Items[i]
		if slices.ContainsFunc(n.Spec.Taints, outOfService) {
			return nil
		}
		switch nodeReady(n).Status {
		case v1.ConditionTrue:
		case v1.ConditionUnknown:
			if suspect != nil {
				return nil
			}
			suspect = n
		default:
			return nil
		}
	}
	return suspect
}

func (f *nodeFailover) patch(ctx context.Context, n *v1.Node, mark bool) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if n.ResourceVersion == "" || n.UID == "" {
		return fmt.Errorf("incomplete node identity")
	}
	taints := slices.Clone(n.Spec.Taints)
	var owner any
	if mark {
		owner = n.Labels[f.label]
		taints = append(taints, v1.Taint{Key: v1.TaintNodeOutOfService, Value: failoverMarker, Effect: v1.TaintEffectNoExecute})
	} else {
		taints = slices.DeleteFunc(taints, ourMarker)
	}
	data, err := json.Marshal(map[string]any{"metadata": map[string]any{"uid": n.UID, "resourceVersion": n.ResourceVersion, "annotations": map[string]any{markedHost: owner}}, "spec": map[string]any{"taints": taints}})
	if err != nil {
		return err
	}
	_, err = f.kube.CoreV1().Nodes().Patch(ctx, n.Name, types.MergePatchType, data, metav1.PatchOptions{})
	if err == nil {
		log.Printf("node %s: volctl out-of-service=%t", n.Name, mark)
	}
	return err
}

func (f *nodeFailover) same(n *v1.Node) bool {
	old := f.candidate
	return old != nil && n != nil && old.UID == n.UID && old.Labels[f.label] == n.Labels[f.label] && nodeReady(old).LastTransitionTime.Time.Equal(nodeReady(n).LastTransitionTime.Time)
}

func (f *nodeFailover) reconcile(ctx context.Context) (err error) {
	defer func() {
		if err != nil {
			f.reset()
		}
	}()
	nodes := f.kube.CoreV1().Nodes()
	list, err := nodes.List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	n := f.suspect(list)
	if !f.same(n) {
		f.reset()
	}
	if n == nil {
		if !f.complete(list) {
			return nil
		}
		for i := range list.Items {
			node := &list.Items[i]
			if node.Annotations[markedHost] != node.Labels[f.label] || nodeReady(node).Status != v1.ConditionTrue || !slices.ContainsFunc(node.Spec.Taints, ourMarker) {
				continue
			}
			b := f.servers[f.pool][node.Labels[f.label]]
			if b == nil {
				return fmt.Errorf("unknown host for %s", node.Name)
			}
			result, err := b.ops.run(ctx, b.node, f.pool, "audit-mappings")
			if err != nil {
				return err
			}
			if result != "clean" {
				return fmt.Errorf("incomplete audit for %s", node.Name)
			}
			return f.patch(ctx, node, false)
		}
		return nil
	}
	host := n.Labels[f.label]
	ops := f.backends[f.pool].ops
	probe := []string{"locate-zfs-attachment", "vol-0", "nqn.probe"}
	if f.pending == "" {
		f.candidate = n
		created, err := ops.submitObject(ctx, host, f.pool, probe, nil, nil)
		if err != nil {
			return err
		}
		f.pending, f.probeUID = created.GetName(), created.GetUID()
		if f.pending == "" || f.probeUID == "" {
			return fmt.Errorf("missing probe identity")
		}
	}
	if err := f.checkWatchers(ctx, host); err != nil {
		return err
	}
	res := ops.dc.Resource(opGVR)
	op, err := res.Get(ctx, f.pending, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if _, claimed, err := unstructured.NestedFieldNoCopy(op.Object, "status", "phase"); err != nil || claimed || op.GetDeletionTimestamp() != nil {
		f.reset()
		return nil
	}
	args, _, _ := unstructured.NestedStringSlice(op.Object, "spec", "args")
	to, _, _ := unstructured.NestedString(op.Object, "spec", "host")
	pool, _, _ := unstructured.NestedString(op.Object, "spec", "pool")
	if op.GetUID() != f.probeUID || op.GetName() != f.pending || to != host || op.GetLabels()[hostLabel] != host || pool != f.pool || !slices.Equal(args, probe) {
		return fmt.Errorf("probe identity changed")
	}
	if f.since.IsZero() {
		f.since = time.Now()
		return nil
	}
	if time.Since(f.since) < f.delay {
		return nil
	}
	uid, rv := op.GetUID(), op.GetResourceVersion()
	if uid == "" || rv == "" {
		return fmt.Errorf("missing probe identity")
	}
	// Racing a late claim must fail, even after a full observation window.
	if err := res.Delete(ctx, f.pending, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}}); err != nil {
		return err
	}
	f.pending = ""
	defer f.reset()
	list, err = nodes.List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	if fresh := f.suspect(list); f.same(fresh) {
		return f.patch(ctx, fresh, true)
	}
	return nil
}

// A successful empty pool scan is evidence too. Every survivor must agree
// about every image and watcher; unaccounted clients veto failover.
func (f *nodeFailover) checkWatchers(ctx context.Context, silent string) error {
	var images map[string][]uint64
	local := map[uint64]string{}
	for host, b := range f.servers[f.pool] {
		if host == silent {
			continue
		}
		out, err := b.ops.run(ctx, host, f.pool, "failover-status")
		if err != nil {
			return err
		}
		var r failoverReport
		if json.Unmarshal([]byte(out), &r) != nil || r.Images == nil || r.Local == nil {
			return fmt.Errorf("invalid failover report from %s", host)
		}
		if images != nil && !maps.EqualFunc(images, r.Images, slices.Equal[[]uint64]) {
			return fmt.Errorf("inconsistent Ceph inventory")
		}
		images = r.Images
		for image, id := range r.Local {
			if id == 0 || local[id] != "" || !slices.Contains(images[image], id) {
				return fmt.Errorf("ambiguous client %d", id)
			}
			local[id] = image
		}
	}
	if images == nil {
		return fmt.Errorf("no surviving Ceph inventory")
	}
	for image, clients := range images {
		if !incusVolumeID.MatchString(image) || clients == nil {
			return fmt.Errorf("invalid Ceph image inventory")
		}
		for _, id := range clients {
			if local[id] != image {
				return fmt.Errorf("%s has unaccounted watcher %d", image, id)
			}
		}
	}
	return nil
}
