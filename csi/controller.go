package main

import (
	"context"
	"fmt"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sort"
	"strconv"
	"strings"
	"sync"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	mib         = int64(1) << 20
	defaultSize = int64(1) << 30
	// stateMigrated marks a copy left behind on the source pool by a migration (rollback only):
	// never served, deleted together with the volume.
	stateMigrated = "migrated"
)

// controller spreads volumes over several volctl backends (one per storage pool). A volume id is
// unique across them and its live copy may move between them (the migrator), so PVs carry
// only the id: every call locates the volume afresh, and the node is told where to connect.
type controller struct {
	csi.UnimplementedControllerServer
	backends    map[string]*volctl
	servers     map[string]map[string]*volctl // pool -> physical agent -> backend
	nodeServer  func(context.Context, string) (string, error)
	kube        kubernetes.Interface
	order       []string // backend names, stable iteration order
	defaultPool string
	mu          sync.Mutex // volctl locks per host; this keeps create-if-absent atomic across hosts
	// fenced reports a volume the migrator is moving: attaching it must wait
	fenced func(volID string) (bool, string)
}

type located struct {
	b *volctl
	v vol
}

// scanPool lists each independent ZFS host and deduplicates shared Ceph pools.
func (c *controller) scanPool(pool string) (live, migrated []located, down []string) {
	nodes := make([]string, 0, len(c.servers[pool]))
	for node := range c.servers[pool] {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	if len(nodes) == 0 && c.backends[pool] != nil {
		nodes = append(nodes, c.backends[pool].node)
	}
	cephSeen := false
	for _, node := range nodes {
		b := c.servers[pool][node]
		if b == nil {
			b = c.backends[pool]
		}
		vs, err := b.list()
		if err != nil {
			down = append(down, fmt.Sprintf("%s@%s (%v)", pool, node, err))
			continue
		}
		kind, err := b.run("locate-zfs-attachment", "vol-0", "nqn.probe")
		if err != nil {
			down = append(down, fmt.Sprintf("%s@%s (%v)", pool, node, err))
			continue
		}
		if strings.TrimSpace(kind) == "ceph" {
			if cephSeen {
				continue
			}
			cephSeen = true
		}
		for _, v := range vs {
			if v.State == stateMigrated {
				migrated = append(migrated, located{b, v})
			} else {
				live = append(live, located{b, v})
			}
		}
	}
	if cephSeen {
		down = nil
	}
	return
}

func (c *controller) scan() (live, migrated []located, down []string) {
	for _, pool := range c.order {
		l, m, d := c.scanPool(pool)
		live = append(live, l...)
		migrated = append(migrated, m...)
		down = append(down, d...)
	}
	return
}

// locate finds the live copy of a volume by predicate. nil with no error means it exists on
// no backend (all reachable). Two live copies is a failed migration hand-over: refuse to guess.
func (c *controller) locate(pred func(vol) bool) (*located, []located, error) {
	live, migrated, down := c.scan()
	var found []located
	for _, l := range live {
		if pred(l.v) {
			found = append(found, l)
		}
	}
	var old []located
	for _, l := range migrated {
		if pred(l.v) {
			old = append(old, l)
		}
	}
	switch {
	case len(found) > 1:
		return nil, old, status.Errorf(codes.FailedPrecondition, "%s is live on both %s and %s; finish or roll back its migration",
			found[0].v.ID, found[0].b.name, found[1].b.name)
	case len(found) == 1:
		return &found[0], old, nil
	case len(down) > 0:
		return nil, old, status.Errorf(codes.Unavailable, "volume not found on reachable backends; unreachable: %s", strings.Join(down, ", "))
	}
	return nil, old, nil
}

func validID(id string) bool { return strings.HasPrefix(id, "vol-") && argOK.MatchString(id) }

const servingHostAnnotation = "volctl.io/serving-host"

func (c *controller) attachment(ctx context.Context, id string) (string, string, error) {
	if c.kube == nil {
		return "", "", fmt.Errorf("Kubernetes client unavailable")
	}
	vas, err := c.kube.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
	if err != nil {
		return "", "", err
	}
	name, host := "", ""
	for _, va := range vas.Items {
		if va.Spec.Attacher != driverName || va.Spec.Source.PersistentVolumeName == nil {
			continue
		}
		pv, err := c.kube.CoreV1().PersistentVolumes().Get(ctx, *va.Spec.Source.PersistentVolumeName, metav1.GetOptions{})
		if err != nil {
			return "", "", err
		}
		if pv.Spec.CSI == nil || pv.Spec.CSI.VolumeHandle != id {
			continue
		}
		if name != "" {
			return "", "", fmt.Errorf("multiple attachments for %s", id)
		}
		name, host = va.Name, va.Annotations[servingHostAnnotation]
	}
	if name == "" {
		return "", "", fmt.Errorf("no attachment for %s", id)
	}
	return name, host, nil
}

func (c *controller) saveServingHost(ctx context.Context, id, host string) (string, error) {
	name, old, err := c.attachment(ctx, id)
	if err != nil {
		return "", err
	}
	if old != "" {
		return old, nil
	}
	va, err := c.kube.StorageV1().VolumeAttachments().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	if va.Annotations == nil {
		va.Annotations = map[string]string{}
	}
	if old = va.Annotations[servingHostAnnotation]; old != "" {
		return old, nil
	}
	va.Annotations[servingHostAnnotation] = host
	_, err = c.kube.StorageV1().VolumeAttachments().Update(ctx, va, metav1.UpdateOptions{})
	return host, err
}

func (c *controller) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	name := req.GetName()
	if name == "" || !argOK.MatchString(name) {
		return nil, status.Errorf(codes.InvalidArgument, "bad volume name %q", name)
	}
	if msg := checkCaps(req.GetVolumeCapabilities()); msg != "" {
		return nil, status.Error(codes.InvalidArgument, msg)
	}
	if req.GetVolumeContentSource() != nil {
		return nil, status.Error(codes.InvalidArgument, "volume content sources (clones/snapshots) are not supported")
	}
	size := req.GetCapacityRange().GetRequiredBytes()
	if size <= 0 {
		size = defaultSize
	}
	size = (size + mib - 1) / mib * mib // zvol volsize must be a multiple of volblocksize (16k)
	if lim := req.GetCapacityRange().GetLimitBytes(); lim > 0 && size > lim {
		return nil, status.Errorf(codes.OutOfRange, "rounded size %d exceeds limit %d", size, lim)
	}
	class := req.GetParameters()["class"]
	if class == "" {
		class = "persistent"
	}
	if class != "persistent" && class != "scratch" {
		return nil, status.Errorf(codes.InvalidArgument, "class must be persistent or scratch, not %q", class)
	}
	pool := req.GetParameters()["pool"]
	if pool == "" {
		pool = c.defaultPool
	}
	b := c.backends[pool]
	if b == nil {
		return nil, status.Errorf(codes.InvalidArgument, "unknown pool %q (have %s)", pool, strings.Join(c.order, ", "))
	}
	environment := req.GetParameters()["environment"]
	if environment != "" && !environmentOK.MatchString(environment) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid encryption environment %q", environment)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	// An unreachable ZFS host could contain an earlier attempt.
	live, _, down := c.scanPool(pool)
	if len(down) > 0 {
		return nil, status.Errorf(codes.Unavailable, "pool %s: %s", pool, strings.Join(down, ", "))
	}
	var existing *located
	counts := map[string]int{}
	for _, l := range live {
		counts[l.b.node]++
		if l.v.Name == name {
			if existing != nil {
				return nil, status.Errorf(codes.FailedPrecondition, "%s exists on multiple hosts", name)
			}
			copy := l
			existing = &copy
		}
	}
	nodes := make([]string, 0, len(c.servers[pool]))
	for node := range c.servers[pool] {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	if len(nodes) > 0 {
		b = nil
	}
	for _, node := range nodes {
		candidate := c.servers[pool][node]
		if _, err := candidate.list(); err != nil {
			continue
		}
		if b == nil || counts[node] < counts[b.node] || (counts[node] == counts[b.node] && node < b.node) {
			b = candidate
		}
	}
	if b == nil {
		return nil, status.Errorf(codes.Unavailable, "pool %s has no reachable agent", pool)
	}
	if existing != nil {
		if existing.v.Environment != environment {
			return nil, status.Errorf(codes.AlreadyExists, "%s exists in a different encryption environment", name)
		}
		if existing.v.Size < size {
			return nil, status.Errorf(codes.AlreadyExists, "%s exists as %s with size %d < %d", name, existing.v.ID, existing.v.Size, size)
		}
		return &csi.CreateVolumeResponse{Volume: &csi.Volume{VolumeId: existing.v.ID, CapacityBytes: existing.v.Size}}, nil
	}
	// persistent lifecycle for both classes: Kubernetes decides when a volume is deleted
	args := environmentArgs([]string{"create", strconv.FormatInt(size, 10), "--class", class, "--lifecycle", "persistent", "--name", name}, environment)
	id, err := b.run(args...)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !validID(id) {
		return nil, status.Errorf(codes.Internal, "unexpected volctl create output %q", id)
	}
	return &csi.CreateVolumeResponse{Volume: &csi.Volume{VolumeId: id, CapacityBytes: size}}, nil
}

func (c *controller) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	id := req.GetVolumeId()
	if !validID(id) {
		return &csi.DeleteVolumeResponse{}, nil // not ours / never existed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	l, old, err := c.locate(func(v vol) bool { return v.ID == id })
	if err != nil {
		return nil, err
	}
	if l != nil {
		if l.v.Host != "" {
			return nil, status.Errorf(codes.FailedPrecondition, "%s is still attached to %s", id, l.v.Host)
		}
		if _, err := l.b.run("delete", id); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}
	for _, o := range old { // rollback copies left by migrations go with the volume
		if _, err := o.b.run("delete", id); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}
	return &csi.DeleteVolumeResponse{}, nil
}

func (c *controller) ControllerPublishVolume(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
	id, node := req.GetVolumeId(), req.GetNodeId()
	if !validID(id) || !strings.HasPrefix(node, "nqn.") || !argOK.MatchString(node) {
		return nil, status.Errorf(codes.InvalidArgument, "bad volume %q or node %q", id, node)
	}
	if msg := checkCaps([]*csi.VolumeCapability{req.GetVolumeCapability()}); msg != "" {
		return nil, status.Error(codes.InvalidArgument, msg)
	}
	if c.fenced != nil {
		if f, why := c.fenced(id); f {
			return nil, status.Errorf(codes.Unavailable, "%s: %s; attach waits until the move finishes", id, why)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	l, _, err := c.locate(func(v vol) bool { return v.ID == id })
	if err != nil {
		return nil, err
	}
	if l == nil {
		return nil, status.Errorf(codes.NotFound, "no volume %s", id)
	}
	if l.v.Backend != "ceph" && l.v.State == "detaching" {
		return nil, status.Errorf(codes.FailedPrecondition, "%s is detaching", id)
	}
	if l.v.Backend != "ceph" && l.v.Host != "" && l.v.Host != node {
		return nil, status.Errorf(codes.FailedPrecondition, "%s is attached to %s", id, l.v.Host)
	}
	if l.v.Backend == "ceph" && len(c.servers[l.b.name]) > 1 {
		if c.nodeServer == nil {
			return nil, status.Error(codes.FailedPrecondition, "missing node-to-agent mapping")
		}
		_, host, err := c.attachment(ctx, id)
		if err != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "find attachment: %v", err)
		}
		if host == "" {
			host, err = c.nodeServer(ctx, node)
			if err != nil {
				return nil, status.Errorf(codes.FailedPrecondition, "resolve node %s: %v", node, err)
			}
			host, err = c.saveServingHost(ctx, id, host)
		}
		if err != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "record serving host: %v", err)
		}
		b := c.servers[l.b.name][host]
		if b == nil {
			return nil, status.Errorf(codes.FailedPrecondition, "no agent %s for pool %s", host, l.b.name)
		}
		l.b = b
	}
	nqn, err := l.b.run("attach", id, node)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &csi.ControllerPublishVolumeResponse{PublishContext: map[string]string{
		"nqn": nqn, "traddr": l.b.target, "pool": l.b.name, "serving-host": l.b.node}}, nil
}

func (c *controller) ControllerUnpublishVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
	id, node := req.GetVolumeId(), req.GetNodeId()
	if !validID(id) {
		return &csi.ControllerUnpublishVolumeResponse{}, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	l, _, err := c.locate(func(v vol) bool { return v.ID == id })
	if err != nil {
		return nil, err
	}
	if l == nil {
		return &csi.ControllerUnpublishVolumeResponse{}, nil
	}
	if l.v.Backend != "ceph" && (l.v.Host == "" || (node != "" && l.v.Host != node)) {
		return &csi.ControllerUnpublishVolumeResponse{}, nil
	}
	args := []string{"detach", id}
	if l.v.Backend == "ceph" {
		// Recheck the attachment under the physical target's lock, not only
		// against this controller's earlier scan.
		if node == "" {
			return nil, status.Error(codes.FailedPrecondition, "Ceph detach requires node identity")
		}
		args = append(args, node)
		if len(c.servers[l.b.name]) > 1 {
			_, host, err := c.attachment(ctx, id)
			if err != nil || host == "" {
				return nil, status.Errorf(codes.FailedPrecondition, "missing serving host for %s: %v", id, err)
			}
			b := c.servers[l.b.name][host]
			if b == nil {
				return nil, status.Errorf(codes.FailedPrecondition, "no agent %s for pool %s", host, l.b.name)
			}
			l.b = b
		}
	}
	if _, err := l.b.run(args...); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &csi.ControllerUnpublishVolumeResponse{}, nil
}

func (c *controller) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	if !validID(req.GetVolumeId()) {
		return nil, status.Error(codes.InvalidArgument, "invalid volume id")
	}
	l, _, err := c.locate(func(v vol) bool { return v.ID == req.GetVolumeId() })
	if err != nil {
		return nil, err
	}
	if l == nil {
		return nil, status.Error(codes.NotFound, "volume not found")
	}
	if msg := checkCaps(req.GetVolumeCapabilities()); msg != "" {
		return &csi.ValidateVolumeCapabilitiesResponse{Message: msg}, nil
	}
	return &csi.ValidateVolumeCapabilitiesResponse{Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
		VolumeCapabilities: req.GetVolumeCapabilities()}}, nil
}

func (c *controller) ControllerGetCapabilities(context.Context, *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	var caps []*csi.ControllerServiceCapability
	for _, t := range []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME,
	} {
		caps = append(caps, &csi.ControllerServiceCapability{Type: &csi.ControllerServiceCapability_Rpc{
			Rpc: &csi.ControllerServiceCapability_RPC{Type: t}}})
	}
	return &csi.ControllerGetCapabilitiesResponse{Capabilities: caps}, nil
}
