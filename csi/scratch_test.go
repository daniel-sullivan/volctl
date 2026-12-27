package main

import (
	"context"
	"maps"
	"slices"
	"testing"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

const guestLabel = "example.org/physical-host"

// scratchController serves pool fast on host a and pool overflow on hosts b and c. The
// guests node-a, node-b and node-c run on those hosts.
func scratchController(objects ...runtime.Object) (*fakeStorage, *controller) {
	storage, ops := newFakeStorage("a", "b", "c")
	for _, h := range []string{"a", "b", "c"} {
		objects = append(objects, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-" + h, Labels: map[string]string{guestLabel: h}}})
	}
	c := zfsController(ops, []string{"a"}, objects...)
	c.nodeHost = nodeHostResolver(c.kube, guestLabel)
	c.order, c.defaultPool = []string{"fast", "overflow"}, "fast"
	c.backends, c.servers = map[string]*volctl{}, map[string]map[string]*volctl{"fast": {}, "overflow": {}}
	for host, pool := range map[string]string{"a": "fast", "c": "overflow", "b": "overflow"} {
		c.servers[pool][host] = &volctl{name: pool, node: host, target: "192.0.2.1", ops: ops}
		c.backends[pool] = c.servers[pool][host]
	}
	return storage, c
}

func scratchRequest(name, node string) *csi.CreateVolumeRequest {
	r := createRequest(name)
	r.Parameters = map[string]string{"class": "scratch", "pool": "fast@a,overflow"}
	if node != "" {
		r.AccessibilityRequirements = &csi.TopologyRequirement{Preferred: []*csi.Topology{
			{Segments: map[string]string{topologyKey: node}}, {Segments: map[string]string{topologyKey: "node-b"}}}}
	}
	return r
}

func volumes(f *fakeStorage) map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := map[string]int{}
	for host, h := range f.hosts {
		if len(h.vols) > 0 {
			n[host] = len(h.vols)
		}
	}
	return n
}

func TestScratchPlacement(t *testing.T) {
	t.Parallel()
	down := func(h *fakeHost) { h.down = true }
	full := func(h *fakeHost) { h.full = true }
	busy := func(h *fakeHost) {
		h.vols["vol-ee"] = &fakeVol{name: "other", state: "in-use"}
	}
	for _, tc := range []struct {
		name, node string
		hosts      map[string]func(*fakeHost)
		pin        string
		creates    []string
		code       codes.Code
	}{
		{name: "preferred pool", node: "node-c", creates: []string{"a"}},
		{name: "preferred down: own node", node: "node-c", hosts: map[string]func(*fakeHost){"a": down}, creates: []string{"c"}},
		{name: "own node wins over fewer volumes", node: "node-c", hosts: map[string]func(*fakeHost){"a": down, "c": busy}, creates: []string{"c"}},
		{name: "own pool full: other host", node: "node-c", hosts: map[string]func(*fakeHost){"a": down, "c": full}, creates: []string{"c", "b"}},
		{name: "own host unreachable: other host", node: "node-c", hosts: map[string]func(*fakeHost){"a": down, "c": down}, creates: []string{"b"}},
		{name: "own host has no such pool: fewest volumes", node: "node-a", hosts: map[string]func(*fakeHost){"a": full, "b": busy}, creates: []string{"a", "c"}},
		{name: "no topology: fewest volumes", hosts: map[string]func(*fakeHost){"a": down, "b": busy}, creates: []string{"c"}},
		{name: "unknown node: fewest volumes", node: "node-x", hosts: map[string]func(*fakeHost){"a": down, "b": busy}, creates: []string{"c"}},
		{name: "all full: reschedule", node: "node-c", hosts: map[string]func(*fakeHost){"a": down, "b": full, "c": full}, creates: []string{"c", "b"}, code: codes.ResourceExhausted},
		{name: "all down: wait", node: "node-c", hosts: map[string]func(*fakeHost){"a": down, "b": down, "c": down}, code: codes.Unavailable},
		{name: "pinned", node: "node-c", pin: "overflow@b", creates: []string{"b"}},
		{name: "pinned host down: wait", node: "node-c", pin: "fast@a", hosts: map[string]func(*fakeHost){"a": down}, code: codes.Unavailable},
		{name: "pinned outside the class", node: "node-c", pin: "elsewhere@a", code: codes.Unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pvc := claim("data", "1")
			if tc.pin != "" {
				pvc.Annotations = map[string]string{placementAnnotation: tc.pin}
			}
			storage, c := scratchController(pvc)
			for host, change := range tc.hosts {
				storage.set(host, change)
			}
			_, err := c.CreateVolume(t.Context(), scratchRequest("pvc-uid-1", tc.node))
			if status.Code(err) != tc.code {
				t.Fatalf("got %v, want %v", err, tc.code)
			}
			if !slices.Equal(storage.creates, tc.creates) {
				t.Fatalf("creates on %v, want %v", storage.creates, tc.creates)
			}
		})
	}
}

// The preferred host goes down and comes back between claims, and between two tries of one.
func TestScratchFollowsThePreferredHost(t *testing.T) {
	t.Parallel()
	storage, c := scratchController(claim("one", "1"), claim("two", "2"), claim("three", "3"))
	create := func(name string) string {
		t.Helper()
		got, err := c.CreateVolume(t.Context(), scratchRequest(name, "node-c"))
		if err != nil {
			t.Fatal(err)
		}
		return got.Volume.VolumeId
	}
	create("pvc-uid-1")
	storage.set("a", func(h *fakeHost) { h.down = true })
	second := create("pvc-uid-2")
	storage.set("a", func(h *fakeHost) { h.down = false })
	create("pvc-uid-3")
	if !slices.Equal(storage.creates, []string{"a", "c", "a"}) {
		t.Fatalf("creates on %v", storage.creates)
	}
	if again := create("pvc-uid-2"); again != second || len(storage.creates) != 3 {
		t.Fatalf("a retry with the preferred host back returned %s, not %s", again, second)
	}
}

func TestScratchLeftoverIsRemoved(t *testing.T) {
	t.Parallel()
	pvc := claim("data", "1")
	storage, c := scratchController(pvc)
	ctx := t.Context()
	storage.set("a", func(h *fakeHost) { h.loseReply = true })
	if _, err := c.CreateVolume(ctx, scratchRequest("pvc-uid-1", "node-c")); status.Code(err) != codes.Unavailable {
		t.Fatalf("lost reply: %v", err)
	}
	got, err := c.CreateVolume(ctx, scratchRequest("pvc-uid-1", "node-c"))
	if err != nil {
		t.Fatal(err)
	}
	if storage.hosts["c"].vols[got.Volume.VolumeId] == nil {
		t.Fatalf("%s is not on the pod's own host", got.Volume.VolumeId)
	}
	storage.set("a", func(h *fakeHost) { h.down = false })

	// The claim is not bound yet, so either volume may still be the one it gets.
	c.sweepScratch(ctx)
	if n := volumes(storage); !maps.Equal(n, map[string]int{"a": 1, "c": 1}) {
		t.Fatalf("before binding: %v", n)
	}
	pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pvc-uid-1"}, Spec: corev1.PersistentVolumeSpec{
		PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: driverName, VolumeHandle: got.Volume.VolumeId}}}}
	if _, err := c.kube.CoreV1().PersistentVolumes().Create(ctx, pv, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.sweepScratch(ctx)
	if n := volumes(storage); !maps.Equal(n, map[string]int{"c": 1}) {
		t.Fatalf("after binding: %v", n)
	}
}

func TestSweepKeepsEverythingElse(t *testing.T) {
	t.Parallel()
	storage, c := scratchController(claim("pending", "pending"), &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "by-hand"}, Spec: corev1.PersistentVolumeSpec{
		PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: driverName, VolumeHandle: "vol-06"}}}})
	vols := map[string]*fakeVol{
		"vol-01": {name: "pvc-uid-gone", class: "scratch", state: "available"},
		"vol-02": {name: "pvc-uid-gone", class: "persistent", state: "available"},
		"vol-03": {name: "pvc-uid-gone", class: "scratch", state: "available", attached: true},
		"vol-04": {name: "pvc-uid-gone", class: "scratch", state: "in-use", host: "nqn.host", attached: true},
		"vol-05": {name: "pvc-uid-pending", class: "scratch", state: "available"},
		"vol-06": {name: "pvc-uid-gone", class: "scratch", state: "available"},
		"vol-07": {name: "manual", class: "scratch", state: "available"},
		"vol-08": {name: "pvc-uid-gone", class: "scratch", state: stateMigrated},
	}
	want := slices.Sorted(maps.Keys(vols))[1:]
	storage.set("b", func(h *fakeHost) { h.vols = vols })
	storage.set("a", func(h *fakeHost) { h.down = true })
	c.sweepScratch(context.Background())
	if got := slices.Sorted(maps.Keys(vols)); !slices.Equal(got, want) {
		t.Fatalf("kept %v, want %v", got, want)
	}
}

func TestPoolListIsForScratchOnly(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, class, pool string
		ceph              bool
	}{
		{"persistent list", "persistent", "fast,overflow", false},
		{"persistent host", "persistent", "fast@a", false},
		{"unknown pool", "scratch", "fast,missing", false},
		{"unknown host", "scratch", "fast@b,overflow", false},
		{"empty entry", "scratch", "fast,", false},
		{"Ceph pool", "scratch", "fast,overflow", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			storage, c := scratchController(claim("data", "1"))
			storage.set("b", func(h *fakeHost) { h.ceph = tc.ceph })
			r := scratchRequest("pvc-uid-1", "node-c")
			r.Parameters = map[string]string{"class": tc.class, "pool": tc.pool}
			if _, err := c.CreateVolume(t.Context(), r); status.Code(err) != codes.InvalidArgument || len(storage.creates) != 0 {
				t.Fatalf("error %v, creates %v", err, storage.creates)
			}
		})
	}
}

func TestTopologyIsOptIn(t *testing.T) {
	t.Parallel()
	for _, on := range []bool{false, true} {
		n := &node{hostnqn: "nqn.host"}
		if on {
			n.topology = "node-c"
		}
		info, err := n.NodeGetInfo(t.Context(), nil)
		if err != nil || (info.AccessibleTopology.GetSegments()[topologyKey] == "node-c") != on || (info.AccessibleTopology != nil) != on {
			t.Fatalf("topology %v: node info %v, %v", on, info, err)
		}
		got, err := (&identity{controller: true, topology: on}).GetPluginCapabilities(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		announced := slices.ContainsFunc(got.Capabilities, func(p *csi.PluginCapability) bool {
			return p.GetService().GetType() == csi.PluginCapability_Service_VOLUME_ACCESSIBILITY_CONSTRAINTS
		})
		if announced != on {
			t.Fatalf("topology %v: capabilities %v", on, got.Capabilities)
		}
	}
	_, c := scratchController(claim("data", "1"))
	got, err := c.CreateVolume(t.Context(), scratchRequest("pvc-uid-1", "node-c"))
	if err != nil || got.Volume.AccessibleTopology != nil {
		t.Fatalf("a volume must stay usable from every node: %v, %v", got, err)
	}
}
