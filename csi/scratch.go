package main

// Scratch classes may name several pools in order of preference. Their volumes hold nothing
// worth waiting for, so a claim moves on to the next pool while a host is away. A volume
// that turns up later on the host it left is removed by sweepScratch.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// topologyKey names the Kubernetes node. It only tells CreateVolume where the pod will run:
// volumes are served over the network, so no volume reports a topology it is limited to.
const topologyKey = "topology." + driverName + "/node"

// place is one entry of a scratch class's pool list; no node means any host serving the pool.
type place struct{ pool, node string }

func (c *controller) places(param string) ([]place, error) {
	var out []place
	for _, entry := range strings.Split(param, ",") {
		pool, node, qualified := strings.Cut(strings.TrimSpace(entry), "@")
		if c.backends[pool] == nil || qualified && c.servers[pool][node] == nil {
			return nil, status.Errorf(codes.InvalidArgument, "unknown pool %q (have %s)", entry, strings.Join(c.order, ", "))
		}
		out = append(out, place{pool, node})
	}
	return out, nil
}

// nodeHostResolver maps a Kubernetes node to the host whose agent serves its local pools: the
// labelled physical host of a guest, else the node itself.
func nodeHostResolver(cs kubernetes.Interface, label string) func(context.Context, string) (string, error) {
	return func(ctx context.Context, node string) (string, error) {
		n, err := cs.CoreV1().Nodes().Get(ctx, node, metav1.GetOptions{})
		if err != nil {
			return "", err
		}
		if host := n.Labels[label]; host != "" {
			return host, nil
		}
		return node, nil
	}
}

// ownHost is the host of the node the scheduler selected, which the provisioner puts first.
// It is a preference only: without it the least loaded host is used.
func (c *controller) ownHost(ctx context.Context, t *csi.TopologyRequirement) string {
	if len(t.GetPreferred()) == 0 || c.nodeHost == nil {
		return ""
	}
	node := t.GetPreferred()[0].GetSegments()[topologyKey]
	if node == "" {
		return ""
	}
	host, err := c.nodeHost(ctx, node)
	if err != nil {
		log.Printf("no local pool preference for node %s: %v", node, err)
	}
	return host
}

func (c *controller) createScratch(ctx context.Context, name, param, environment, blockSize string, size int64, topology *csi.TopologyRequirement) (*csi.CreateVolumeResponse, error) {
	places, err := c.places(param)
	if err != nil {
		return nil, err
	}
	defer c.mu.lock("claim:" + name)()
	type inventory struct {
		live      []located
		down      []string
		reachable []*volctl
		counts    map[string]int
		shared    bool
	}
	pools := map[string]*inventory{}
	var wg sync.WaitGroup
	for _, p := range places {
		if pools[p.pool] != nil {
			continue
		}
		inv := &inventory{counts: map[string]int{}}
		pools[p.pool] = inv
		wg.Go(func() {
			inv.live, _, inv.down, inv.reachable, inv.shared = c.scanPool(ctx, p.pool, volumeQuery{claim: name}, inv.counts)
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	var down []string
	for _, p := range places {
		inv := pools[p.pool]
		if inv.shared {
			return nil, status.Errorf(codes.InvalidArgument, "pool %s is shared Ceph; a list of scratch pools takes ZFS pools only", p.pool)
		}
		// An earlier attempt may have left a volume on more than one host. None of them has
		// been handed out while the claim is unbound, so the first one serves.
		for _, l := range inv.live {
			if l.v.Name == name {
				return existingVolume(l.v, name, environment, size)
			}
		}
		for _, d := range inv.down {
			if !slices.Contains(down, d) {
				down = append(down, d)
			}
		}
	}

	if c.kube != nil && strings.HasPrefix(name, "pvc-") {
		claim, err := c.findClaim(ctx, name)
		if err != nil {
			return nil, err
		}
		// Only the user pins a claim of such a class, so a pinned one waits for its host.
		if at := claim.Annotations[placementAnnotation]; at != "" {
			pool, node, _ := strings.Cut(at, "@")
			if pools[pool] == nil || c.servers[pool][node] == nil {
				return nil, status.Errorf(codes.Unavailable, "%s: %s is not in this class", placementAnnotation, at)
			}
			places = []place{{pool, node}}
		}
	} else if len(down) > 0 {
		// sweepScratch could not tell whose volume a duplicate is.
		return nil, status.Error(codes.Unavailable, "incomplete inventory and no PVC identity")
	}

	own := c.ownHost(ctx, topology)
	tried := map[*volctl]bool{}
	var refused []string
	for _, p := range places {
		for {
			var left, local []*volctl
			for _, b := range pools[p.pool].reachable {
				if tried[b] || p.node != "" && p.node != b.node {
					continue
				}
				left = append(left, b)
				if b.node == own {
					local = append(local, b)
				}
			}
			if len(left) == 0 {
				break
			}
			if len(local) > 0 {
				left = local
			}
			b, release := c.chooseHost(left, pools[p.pool].counts)
			tried[b] = true
			id, err := b.create(ctx, name, "scratch", environment, blockSize, size)
			release()
			var failed opFailed
			switch {
			case err == nil:
				log.Printf("%s: %s on %s@%s", name, id, b.name, b.node)
				return &csi.CreateVolumeResponse{Volume: &csi.Volume{VolumeId: id, CapacityBytes: size}}, nil
			case !errors.As(err, &failed):
				// No answer. The provisioner retries, and finds the volume or the host down.
				return nil, status.Error(codes.Unavailable, err.Error())
			}
			log.Printf("%s: %v; trying the next host", name, err)
			refused = append(refused, err.Error())
		}
	}
	if len(refused) > 0 {
		// The provisioner lets the scheduler pick again on this code.
		return nil, status.Errorf(codes.ResourceExhausted, "no scratch pool took the volume: %s", strings.Join(append(refused, down...), "; "))
	}
	return nil, status.Errorf(codes.Unavailable, "no scratch pool is reachable: %s", strings.Join(down, "; "))
}

// sweepScratch deletes volumes whose create was never answered and whose claim went on without
// them. A volume qualifies only if no node ever attached it, no PV refers to it, and its claim
// is either gone or bound to another volume. Both are final: a claim UID does not come back and
// a PV cannot change its volume.
func (c *controller) sweepScratch(ctx context.Context) {
	var unused []located
	for _, pool := range c.order {
		live, _, _, _, shared := c.scanPool(ctx, pool, volumeQuery{}, nil)
		if shared {
			continue
		}
		for _, l := range live {
			if l.v.Class == "scratch" && l.v.State == "available" && l.v.Host == "" && strings.HasPrefix(l.v.Name, "pvc-") {
				unused = append(unused, l)
			}
		}
	}
	if len(unused) == 0 {
		return
	}
	claims, err := c.kube.CoreV1().PersistentVolumeClaims("").List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Printf("scratch sweep: %v", err)
		return
	}
	pvs, err := c.kube.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{})
	if err != nil {
		log.Printf("scratch sweep: %v", err)
		return
	}
	pending, bound, handles := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, claim := range claims.Items {
		pending["pvc-"+string(claim.UID)] = true
	}
	for _, pv := range pvs.Items {
		if pv.Spec.CSI != nil && pv.Spec.CSI.Driver == driverName {
			bound[pv.Name], handles[pv.Spec.CSI.VolumeHandle] = true, true
		}
	}
	for _, l := range unused {
		if handles[l.v.ID] || pending[l.v.Name] && !bound[l.v.Name] {
			continue
		}
		properties, err := l.b.run("show", l.v.ID)
		if err != nil {
			log.Printf("scratch sweep: %v", err)
			continue
		}
		if strings.Contains(properties, "volctl:attached\t") || strings.Contains(properties, "volctl:detached\t") {
			continue
		}
		if _, err := l.b.run("delete", l.v.ID); err != nil {
			log.Printf("scratch sweep: %v", err)
			continue
		}
		log.Printf("scratch sweep: deleted %s on %s@%s, never used by %s", l.v.ID, l.b.name, l.b.node, l.v.Name)
	}
}

func existingVolume(v vol, name, environment string, size int64) (*csi.CreateVolumeResponse, error) {
	if v.Environment != environment {
		return nil, status.Errorf(codes.AlreadyExists, "%s exists in a different encryption environment", name)
	}
	if v.Size < size {
		return nil, status.Errorf(codes.AlreadyExists, "%s exists as %s with size %d < %d", name, v.ID, v.Size, size)
	}
	return &csi.CreateVolumeResponse{Volume: &csi.Volume{VolumeId: v.ID, CapacityBytes: v.Size}}, nil
}

// volblocksizes are the values of the StorageClass parameter volblocksize. It can only be
// chosen when a ZFS volume is made; without it the host uses 16k.
var volblocksizes = map[string]bool{"4k": true, "8k": true, "16k": true, "32k": true, "64k": true, "128k": true}

// create asks b for a volume. An opFailed error is the host's own refusal.
func (b *volctl) create(ctx context.Context, name, class, environment, blockSize string, size int64) (string, error) {
	// persistent lifecycle for both classes: Kubernetes decides when a volume is deleted
	args := environmentArgs([]string{"create", fmt.Sprint(size), "--class", class, "--lifecycle", "persistent", "--name", name}, environment)
	if blockSize != "" { // omitted otherwise, so hosts without the option keep working
		args = append(args, "--volblocksize", blockSize)
	}
	id, err := b.ops.run(ctx, b.node, b.name, args...)
	if err == nil && !validID(id) {
		return "", fmt.Errorf("unexpected volctl create output %q", id)
	}
	return id, err
}
