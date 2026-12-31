package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
)

type fakeVol struct {
	name, state, host, environment string
	class                          string
	attached                       bool // now or earlier
	snaps                          []string
}

type fakeHost struct {
	ceph      bool                     // shared inventory, local export state
	down      bool                     // operations fail
	hung      bool                     // operations are never answered
	full      bool                     // create is refused
	loseReply bool                     // the next create runs, then the host goes down before answering
	delay     map[string]time.Duration // agent service time by command
	slowList  time.Duration            // how long list takes to answer
	vols      map[string]*fakeVol
}

// fakeStorage answers VolctlOperations as the agents of one pool's hosts would.
type fakeStorage struct {
	mu      sync.Mutex
	hosts   map[string]*fakeHost
	ops     map[string]*fakeOp
	creates []string // host of every create operation
	args    []string // last create operation
	exports []string // attach/detach requests, including failed attempts
	next    int
}

type fakeOp struct {
	host, phase, output, message string
	lost                         bool
	delay                        time.Duration
}

func newFakeStorage(hosts ...string) (*fakeStorage, *opClient) {
	f := &fakeStorage{hosts: map[string]*fakeHost{}, ops: map[string]*fakeOp{}}
	for _, h := range hosts {
		f.hosts[h] = &fakeHost{vols: map[string]*fakeVol{}}
	}
	dc := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	dc.PrependReactor("create", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
		o := a.(ktesting.CreateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
		host, _, _ := unstructured.NestedString(o.Object, "spec", "host")
		args, _, _ := unstructured.NestedStringSlice(o.Object, "spec", "args")
		f.mu.Lock()
		defer f.mu.Unlock()
		f.next++
		name := fmt.Sprintf("op-%d", f.next)
		f.ops[name] = f.run(host, args)
		o.SetName(name)
		return true, o, nil
	})
	dc.PrependReactor("get", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		name := a.(ktesting.GetAction).GetName()
		op := f.ops[name]
		if op.lost || f.hosts[op.host].down {
			return true, nil, errors.New("host unreachable")
		}
		phase := op.phase
		if f.hosts[op.host].hung || op.delay > 0 {
			phase = ""
		}
		return true, opObject(name, phase, op), nil
	})
	dc.PrependWatchReactor("volctloperations", func(a ktesting.Action) (bool, watch.Interface, error) {
		name, _ := a.(ktesting.WatchAction).GetWatchRestrictions().Fields.RequiresExactMatch("metadata.name")
		f.mu.Lock()
		op := f.ops[name]
		delay, hung := op.delay, f.hosts[op.host].hung
		f.mu.Unlock()
		w := watch.NewRaceFreeFake()
		if delay > 0 && !hung {
			time.AfterFunc(delay, func() { w.Modify(opObject(name, op.phase, op)) })
		} else {
			// The server closes the watch; the client re-reads until its deadline.
			time.AfterFunc(50*time.Millisecond, w.Stop)
		}
		return true, w, nil
	})
	return f, &opClient{dc: dc}
}

func opObject(name, phase string, op *fakeOp) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "volctl.yatabe.network/v1alpha1", "kind": "VolctlOperation",
		"metadata": map[string]any{"name": name},
		"status":   map[string]any{"phase": phase, "output": op.output, "error": op.message},
	}}
}

// run applies one volctl command to host; the caller holds f.mu.
func (f *fakeStorage) run(host string, args []string) *fakeOp {
	op := &fakeOp{host: host, phase: phaseDone}
	h := f.hosts[host]
	op.delay = h.delay[args[0]]
	if args[0] == "attach" || args[0] == "detach" {
		f.exports = append(f.exports, host+":"+strings.Join(args, " "))
	}
	if args[0] == "create" {
		f.creates = append(f.creates, host)
		f.args = args
	}
	if h.down || h.hung {
		return op
	}
	fail := func(format string, a ...any) *fakeOp {
		op.phase, op.message = phaseFailed, fmt.Sprintf(format, a...)
		return op
	}
	switch args[0] {
	case "locate-zfs-attachment":
		if h.ceph {
			op.output = "ceph"
			break
		}
		op.output = "missing"
		if v := h.vols[args[1]]; v != nil && v.host == args[2] && v.state == "in-use" {
			op.output = "attached"
		}
	case "list":
		if h.slowList != 0 {
			op.delay = h.slowList
		}
		rows := []vol{}
		backend := "zfs"
		if h.ceph {
			backend = "ceph"
		}
		count := 0
		for id, v := range h.vols {
			if v.state != stateMigrated {
				count++
			}
			if args[1] == "--id" && id != args[2] || args[1] == "--claim" && v.name != args[2] {
				continue
			}
			rows = append(rows, vol{ID: id, Name: v.name, State: v.state, Host: v.host, Environment: v.environment, Class: v.class, Size: defaultSize, Backend: backend})
		}
		b, _ := json.Marshal(rows)
		op.output = string(b)
		if args[1] == "--claim" {
			op.output = fmt.Sprintf("%d\n%s", count, b)
		}
	case "create":
		name := args[slices.Index(args, "--name")+1]
		for _, v := range h.vols {
			if v.name == name {
				return fail("claim already exists")
			}
		}
		if h.full {
			return fail("pool has too little free space")
		}
		op.output = fmt.Sprintf("vol-%x", 0xa0+f.next)
		h.vols[op.output] = &fakeVol{name: name, state: "available", class: args[slices.Index(args, "--class")+1]}
		if h.loseReply {
			h.loseReply, h.down, op.lost = false, true, true
		}
	case "snaps":
		op.output = strings.Join(h.vols[args[1]].snaps, "\n")
	case "snapshot":
		h.vols[args[1]].snaps = append(h.vols[args[1]].snaps, args[2])
	case "unsnap":
		v := h.vols[args[1]]
		v.snaps = slices.DeleteFunc(v.snaps, func(s string) bool { return s == args[2] })
	case "retire":
		h.vols[args[1]].state = stateMigrated
	case "adopt":
		h.vols[args[1]].state = "available"
	case "recv":
		op.phase, op.output = phaseRunning, args[1]
	case "send":
		// The only transfer in flight: complete the waiting receiver.
		for _, r := range f.ops {
			if r.phase != phaseRunning {
				continue
			}
			dst := f.hosts[r.host]
			if dst.vols[args[1]] == nil {
				dst.vols[args[1]] = &fakeVol{state: stateMigrated}
			}
			dst.vols[args[1]].snaps = append(dst.vols[args[1]].snaps, args[2])
			r.phase = phaseDone
		}
	case "attach", "detach":
		v := h.vols[args[1]]
		if v == nil || len(args) < 3 || (v.host != "" && v.host != args[2]) {
			return fail("wrong attachment: %v", args)
		}
		if args[0] == "attach" {
			v.host, v.state, v.attached = args[2], "in-use", true
			op.output = nqnPrefix + args[1]
		} else {
			v.host, v.state = "", "available"
		}
	case "show":
		op.output = "volctl:owner\ttest"
		if h.vols[args[1]].attached {
			op.output += "\nvolctl:detached\t1766797200"
		}
	case "delete":
		delete(h.vols, args[1])
	case "check-environment", "check-received":
	default:
		return fail("unexpected command %v", args)
	}
	return op
}

func (f *fakeStorage) set(host string, change func(*fakeHost)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f.hosts[host])
}

func zfsController(ops *opClient, hosts []string, objects ...runtime.Object) *controller {
	c := &controller{defaultPool: "pool", order: []string{"pool"}, backends: map[string]*volctl{}, servers: map[string]map[string]*volctl{"pool": {}}, kube: fake.NewSimpleClientset(objects...)}
	for _, h := range hosts {
		b := &volctl{name: "pool", node: h, target: "192.0.2.1", ops: ops}
		c.servers["pool"][h] = b
		if c.backends["pool"] == nil {
			c.backends["pool"] = b
		}
	}
	return c
}

func claim(name, uid string) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, UID: types.UID("uid-" + uid)}}
}

func createRequest(name string) *csi.CreateVolumeRequest {
	return &csi.CreateVolumeRequest{Name: name, VolumeCapabilities: []*csi.VolumeCapability{{
		AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
		AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER}}}}
}

func TestClaimKeepsItsHostWhenTheReplyIsLost(t *testing.T) {
	t.Parallel()
	storage, ops := newFakeStorage("a", "b")
	c := zfsController(ops, []string{"a", "b"}, claim("first", "1"), claim("second", "2"))
	ctx := context.Background()

	storage.set("a", func(h *fakeHost) { h.loseReply = true })
	if _, err := c.CreateVolume(ctx, createRequest("pvc-uid-1")); err == nil {
		t.Fatal("lost reply reported success")
	}
	if _, err := c.CreateVolume(ctx, createRequest("pvc-uid-1")); status.Code(err) != codes.Unavailable {
		t.Fatalf("retry with the host down: %v", err)
	}
	if _, err := c.CreateVolume(ctx, createRequest("pvc-uid-2")); err != nil {
		t.Fatalf("new claim with a host down: %v", err)
	}
	storage.set("a", func(h *fakeHost) { h.down = false })
	got, err := c.CreateVolume(ctx, createRequest("pvc-uid-1"))
	if err != nil {
		t.Fatalf("retry with the host back: %v", err)
	}
	if v := storage.hosts["a"].vols[got.Volume.VolumeId]; v == nil || v.name != "pvc-uid-1" {
		t.Fatalf("retry returned %s, not the first volume", got.Volume.VolumeId)
	}
	if !slices.Equal(storage.creates, []string{"a", "b"}) || len(storage.hosts["a"].vols) != 1 || len(storage.hosts["b"].vols) != 1 {
		t.Fatalf("creates %v", storage.creates)
	}
}

func TestHungHostIsDownAndSlowListIsNot(t *testing.T) {
	t.Parallel()
	storage, ops := newFakeStorage("a", "b")
	storage.set("a", func(h *fakeHost) { h.hung = true })
	storage.set("b", func(h *fakeHost) { h.slowList = 11 * time.Second })
	c := zfsController(ops, []string{"a", "b"}, claim("data", "1"))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if _, err := c.CreateVolume(ctx, createRequest("pvc-uid-1")); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(storage.creates, []string{"b"}) {
		t.Fatalf("creates %v", storage.creates)
	}
}

func TestListStopsWhenHostFailsAfterProbe(t *testing.T) {
	t.Parallel()
	storage, ops := newFakeStorage("a", "b")
	storage.set("a", func(h *fakeHost) { h.slowList = 5 * time.Second })
	c := zfsController(ops, []string{"a", "b"}, claim("data", "1"))
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := c.CreateVolume(ctx, createRequest("pvc-uid-1"))
	if status.Code(err) != codes.DeadlineExceeded || time.Since(start) > 2*time.Second || len(storage.creates) != 0 {
		t.Fatalf("hung list: error %v, elapsed %v, creates %v", err, time.Since(start), storage.creates)
	}
	storage.set("a", func(h *fakeHost) { h.slowList = 0 })
	if _, err := c.CreateVolume(t.Context(), createRequest("pvc-uid-1")); err != nil {
		t.Fatalf("retry after deadline: %v", err)
	}
}

func TestVolumeNoBackendKnows(t *testing.T) {
	t.Parallel()
	storage, ops := newFakeStorage("a")
	c := zfsController(ops, []string{"a"})
	ctx := context.Background()
	if _, err := c.ControllerUnpublishVolume(ctx, &csi.ControllerUnpublishVolumeRequest{VolumeId: "vol-ab", NodeId: "nqn.guest"}); err != nil {
		t.Fatalf("unpublish: %v", err)
	}
	if _, err := c.DeleteVolume(ctx, &csi.DeleteVolumeRequest{VolumeId: "vol-ab"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	storage.set("a", func(h *fakeHost) { h.down = true })
	if _, err := c.ControllerUnpublishVolume(ctx, &csi.ControllerUnpublishVolumeRequest{VolumeId: "vol-ab", NodeId: "nqn.guest"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("unpublish while its host may be down: %v", err)
	}
}

// Detach in the guest's host touches only local state: with no backend client, any
// backend call would panic.
func TestIncusDetachWithoutBackend(t *testing.T) {
	t.Parallel()
	s := &incusService{root: "/back", expose: "/expose", guests: map[string]bool{"guest": true}}
	r := incusRequest{Guest: "guest", Volume: "vol-ab"}
	device, mounts, connected := true, map[string]bool{s.view(r): true, "/back/vol-ab": true}, true
	var calls []string
	s.testOps = &attachmentOps{
		source: func(context.Context, incusRequest) (string, error) {
			if device {
				return s.view(r), nil
			}
			return "", nil
		},
		device: func(_ context.Context, args ...string) error {
			calls, device = append(calls, args[2]), false
			return nil
		},
		mounted: func(p string) (bool, error) { return mounts[p], nil },
		unmount: func(p string) error {
			calls, mounts[p] = append(calls, "unmount "+p), false
			return nil
		},
		connected:  func(string) bool { return connected },
		disconnect: func(string) error { calls, connected = append(calls, "disconnect"), false; return nil },
	}
	if err := s.detach(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	want := []string{"remove", "unmount " + s.view(r), "unmount /back/vol-ab", "disconnect"}
	if !slices.Equal(calls, want) {
		t.Fatalf("calls %q, want %q", calls, want)
	}
}

func incusOn(ops *opClient) *incusService {
	return &incusService{environment: "dev", expose: "/expose", node: &node{hostnqn: "nqn.host"}, guests: map[string]bool{"guest": true}, ops: ops,
		backends: []incusBackend{{pool: "pool", host: "a", target: "192.0.2.1"}}}
}

func attachedVolume(h *fakeHost) {
	h.vols["vol-ab"] = &fakeVol{state: "in-use", host: "nqn.host", environment: "dev"}
}

func TestCheckConnection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		state func(*fakeHost)
		ok    bool
	}{
		{"attached on the serving host", attachedVolume, true},
		{"serving host down", func(h *fakeHost) { attachedVolume(h); h.down = true }, false},
		{"volume gone", func(*fakeHost) {}, false},
		{"attached elsewhere", func(h *fakeHost) { attachedVolume(h); h.vols["vol-ab"].host = "nqn.other" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			storage, ops := newFakeStorage("a")
			storage.set("a", tc.state)
			err := incusOn(ops).checkConnection(context.Background(), incusRequest{Guest: "guest", Volume: "vol-ab"})
			if (err == nil) != tc.ok {
				t.Fatalf("got %v", err)
			}
		})
	}
}

// The attach socket opens once reconcile returns, so a mounted volume must neither
// delay it nor lose its device when the backend can't confirm it.
func TestReconcileGuestKeepsMountedVolume(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		state func(*fakeHost)
	}{
		{"serving host hung", func(h *fakeHost) { attachedVolume(h); h.hung = true }},
		{"volume gone", func(*fakeHost) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			storage, ops := newFakeStorage("a")
			storage.set("a", tc.state)
			s := incusOn(ops)
			view := s.view(incusRequest{Guest: "guest", Volume: "vol-ab"})
			s.testOps = &attachmentOps{
				source:  func(context.Context, incusRequest) (string, error) { return view, nil },
				mounted: func(string) (bool, error) { return true, nil },
				device: func(_ context.Context, args ...string) error {
					t.Errorf("changed a mounted volume's device: %v", args)
					return nil
				},
			}
			started := time.Now()
			if err := s.reconcileDevices(context.Background(), "guest", map[string]map[string]string{"volctl-vol-ab": {}}); err != nil {
				t.Fatal(err)
			}
			if waited := time.Since(started); waited > time.Second {
				t.Fatalf("reconcile waited %s for the backend", waited)
			}
		})
	}
}

// A restarted controller finds the PVC at any point of a move and finishes it, with
// a host that takes no part in the move down.
func TestMigrationResumes(t *testing.T) {
	t.Parallel()
	const first, final = "mig-x-1", "mig-x-2"
	type state struct {
		phase              string
		srcState, dstState string // "" = no copy
		srcSnaps, dstSnaps []string
	}
	for _, tc := range []struct {
		name string
		state
	}{
		{"copying", state{phaseCopying, "available", "", nil, nil}},
		{"copied, not yet fenced", state{phaseCopying, "available", stateMigrated, []string{first}, []string{first}}},
		{"fenced", state{phaseFenced, "available", stateMigrated, []string{first}, []string{first}}},
		{"switching", state{phaseSwitch, "available", stateMigrated, []string{first}, []string{first}}},
		{"final snapshot taken", state{phaseSwitch, "available", stateMigrated, []string{first, final}, []string{first}}},
		{"final copy sent", state{phaseSwitch, "available", stateMigrated, []string{first, final}, []string{first, final}}},
		{"source retired", state{phaseSwitch, stateMigrated, stateMigrated, []string{first, final}, []string{first, final}}},
		{"destination adopted", state{phaseSwitch, stateMigrated, "available", []string{first, final}, []string{first, final}}},
		{"old snapshots removed", state{phaseSwitch, stateMigrated, "available", []string{final}, []string{final}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			storage, ops := newFakeStorage("a", "b", "c")
			storage.set("c", func(h *fakeHost) { h.down = true })
			storage.set("a", func(h *fakeHost) {
				h.vols["vol-ab"] = &fakeVol{state: tc.srcState, snaps: slices.Clone(tc.srcSnaps)}
			})
			if tc.dstState != "" {
				storage.set("b", func(h *fakeHost) {
					h.vols["vol-ab"] = &fakeVol{state: tc.dstState, snaps: slices.Clone(tc.dstSnaps)}
				})
			}
			pvc := claim("data", "1")
			pvc.Spec.VolumeName = "pv"
			pvc.Annotations = map[string]string{annPool: "pool@b", annPhase: tc.phase, annFrom: "pool@a", annTo: "pool@b", annSnap: "mig-x", annStarted: time.Now().UTC().Format(time.RFC3339)}
			pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv"}, Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: driverName, VolumeHandle: "vol-ab"}}}}
			c := zfsController(ops, []string{"a", "b", "c"}, pvc, pv)
			claims := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
			volumes := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
			if err := volumes.Add(pv); err != nil {
				t.Fatal(err)
			}
			m := &migrator{c: c, kc: &kube{cs: c.kube}, pvcs: corelisters.NewPersistentVolumeClaimLister(claims), pvs: corelisters.NewPersistentVolumeLister(volumes),
				rec: record.NewFakeRecorder(100), queue: make(chan string, 10), queued: map[string]bool{}, lastWarn: map[string]string{}}
			ctx := context.Background()
			now := func() *corev1.PersistentVolumeClaim {
				got, err := c.kube.CoreV1().PersistentVolumeClaims("ns").Get(ctx, "data", metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				return got
			}
			for range 3 { // copying, fenced, switching
				got := now()
				if got.Annotations[annPhase] == "" {
					break
				}
				if err := claims.Update(got); err != nil {
					t.Fatal(err)
				}
				if err := m.reconcile(ctx, "ns/data"); err != nil {
					t.Fatal(err)
				}
			}
			a := now().Annotations
			if a[annPhase] != "" || a[annCurrent] != "pool@b" || a[annLast] == "" || a[annError] != "" {
				t.Fatalf("annotations %v", a)
			}
			src, dst := storage.hosts["a"].vols["vol-ab"], storage.hosts["b"].vols["vol-ab"]
			if src.state != stateMigrated || dst.state != "available" || !slices.Equal(src.snaps, []string{final}) || !slices.Equal(dst.snaps, []string{final}) {
				t.Fatalf("source %+v, destination %+v", src, dst)
			}
			if _, err := c.kube.CoreV1().ConfigMaps("ns").Get(ctx, holdName(pvc), metav1.GetOptions{}); !apierrors.IsNotFound(err) {
				t.Fatalf("pods still held: %v", err)
			}
		})
	}
}
