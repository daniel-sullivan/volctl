package main

import (
	"context"
	"errors"
	"fmt"
	csi "github.com/container-storage-interface/spec/lib/go/csi"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	ktesting "k8s.io/client-go/testing"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestStageGeneration(t *testing.T) {
	dir := t.TempDir()
	a := &agent{attachmentDir: dir, owner: "owner", host: "host", lockPath: dir + "/lock"}
	b := incusBackend{pool: "pool", host: "host", target: "192.0.2.1", ceph: true}
	s := &incusService{agent: a, guests: map[string]bool{"guest": true}, backends: []incusBackend{b}, node: &node{hostnqn: "nqn.host", incusGuest: "guest"}}
	if err := os.MkdirAll(dir+"/owner/pool", 0700); err != nil {
		t.Fatal(err)
	}
	record := dir + "/owner/pool/vol-ab"
	calls := 0
	s.testOps = &attachmentOps{
		pool: func(context.Context, incusRequest) (incusBackend, error) {
			return b, os.WriteFile(record, []byte("replacement nqn.host va\n"), 0600)
		},
		source: func(context.Context, incusRequest) (string, error) { return "", nil }, mounted: func(string) (bool, error) { return false, nil },
		prepare: func(string) error { return nil }, maps: func(context.Context, string) (idMap, idMap, error) { return idMap{}, idMap{}, nil },
		connected: func(string) bool { return true }, connect: func(string, string) (string, error) {
			calls++
			if exec.Command("flock", "-sn", a.lockPath+".vol-ab", "true").Run() == nil {
				t.Error("retirement could interleave with connect")
			}
			return "", errors.New("connected")
		},
	}
	for _, uid := range []string{"old", "", "replacement"} {
		r := s.node.incusAttachment(&csi.NodeStageVolumeRequest{VolumeId: "vol-ab", PublishContext: map[string]string{"pool": "pool", attachmentUID: uid}})
		err := s.attach(t.Context(), r)
		if err == nil || (uid != "replacement" && calls != 0) {
			t.Fatalf("stage %q reached replacement: %v", uid, err)
		}
	}
	if calls != 1 {
		t.Fatal("current generation did not connect")
	}
}

func TestReconcileVanishedGuest(t *testing.T) {
	dir := t.TempDir()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = storagev1.AddToScheme(scheme)
	a := &agent{dc: dynamicfake.NewSimpleDynamicClient(scheme), attachmentDir: dir + "/state", owner: "owner", lockPath: dir + "/lock"}
	s := &incusService{agent: a, root: dir + "/back", expose: dir, guestRoot: "/guest", guests: map[string]bool{"guest": true}, project: "owner"}
	a.incus = s
	if err := os.MkdirAll(s.root+"/vol-ab", 0700); err != nil {
		t.Fatal(err)
	}
	state := serveInstance(t, s, "guest")
	var calls []string
	s.testOps = &attachmentOps{exclusive: fakeExclusive, mounted: func(string) (bool, error) { return true, nil }, connected: func(string) bool { return true }, unmount: func(p string) error { calls = append(calls, p); return nil }, disconnect: func(q string) error { calls = append(calls, q); return nil }}
	view := s.view(incusRequest{Guest: "guest", Volume: "vol-ab"})
	for _, status := range []string{"Stopped", "Running", "Error", "incomplete", "list"} {
		state.Store(status)
		if err := a.reconcileCephAttachments(t.Context()); err == nil || len(calls) != 0 {
			t.Fatalf("%s: %v %v", status, err, calls)
		}
	}
	state.Store("gone")
	s.testOps.exclusive = func(string) (*os.File, error) { return nil, errors.New("guest namespace mounted") }
	if err := a.reconcileCephAttachments(t.Context()); err == nil || len(calls) != 2 {
		t.Fatalf("mount retained in guest: %v %v", err, calls)
	}
	calls = nil
	s.testOps.exclusive = fakeExclusive
	if err := a.reconcileCephAttachments(t.Context()); err != nil {
		t.Fatal(err)
	}
	if strings.Join(calls, ",") != view+","+s.root+"/vol-ab,"+nqnPrefix+"vol-ab" {
		t.Fatal(calls)
	}
}
func TestAuditMappings(t *testing.T) {
	dir := t.TempDir()
	scheme := runtime.NewScheme()
	_ = storagev1.AddToScheme(scheme)
	a := agent{dc: dynamicfake.NewSimpleDynamicClient(scheme, drainAttachment("one"), drainAttachment("two")), sysRBD: dir + "/devices", attachmentDir: dir + "/state", owner: "owner"}
	put := func(path, value string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for n, id := range []string{"vol-ab", "vol-cd"} {
		base := filepath.Join(a.sysRBD, id)
		for k, v := range map[string]string{"name": id, "pool": "pool", "pool_ns": "", "current_snap": "-", "client_id": "client1"} {
			put(filepath.Join(base, k), v)
		}
		if n == 1 {
			put(a.attachmentDir+"/owner/pool/"+id, "one-uid nqn.host one")
		}
	}
	out, err := a.auditMappings("pool")
	if err != nil || len(out) != 2 || !strings.Contains(out[0], "unrecorded") || !strings.Contains(out[1], "shared") {
		t.Fatalf("legacy: %v %v", out, err)
	}
	put(a.sysRBD+"/vol-ab/client_id", "client2")
	put(a.attachmentDir+"/owner/pool/vol-ab", "two-uid nqn.host two")
	if out, err = a.auditMappings("pool"); err != nil || len(out) != 0 {
		t.Fatalf("cycled: %v %v", out, err)
	}
	deleting := drainAttachment("two")
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	a.dc = dynamicfake.NewSimpleDynamicClient(scheme, drainAttachment("one"), deleting)
	if _, err := a.failoverStatus(t.Context(), "pool", true); err == nil {
		t.Fatal("deleting mapping reported clean")
	}
	if active, err := a.present(t.Context(), "two", "two-uid"); err != nil || !active {
		t.Fatal("deleting attachment no longer protects export")
	}
	a.dc = dynamicfake.NewSimpleDynamicClient(scheme, drainAttachment("one"), drainAttachment("two"))
	put(a.attachmentDir+"/owner/pool/vol-ab", "retired nqn.host two")
	if out, err = a.auditMappings("pool"); err != nil || len(out) != 1 || !strings.Contains(out[0], "obsolete UID") {
		t.Fatalf("stale: %v %v", out, err)
	}
}

func fakeExclusive(string) (*os.File, error) { return os.Open(os.DevNull) }

func serveInstance(t *testing.T, s *incusService, name string) *atomic.Value {
	t.Helper()
	state := new(atomic.Value)
	state.Store("gone")
	s.socket = t.TempDir() + "/incus.sock"
	ln, err := net.Listen("unix", s.socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/1.0/instances/"+name || r.URL.Query().Get("project") != s.project {
			t.Error(r.URL)
			w.WriteHeader(500)
			return
		}
		status := state.Load().(string)
		switch status {
		case "gone":
			w.WriteHeader(404)
			fmt.Fprint(w, `{"type":"error","error_code":404}`)
		case "list":
			fmt.Fprint(w, "[]")
		case "incomplete":
			fmt.Fprint(w, "{}")
		default:
			fmt.Fprintf(w, `{"type":"sync","metadata":{"name":%q,"status":%q,"expanded_devices":{"volctl-vol-ab":{"type":"disk"}}}}`, name, status)
		}
	})}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	return state
}

func TestIncompleteLegacyInventory(t *testing.T) {
	for _, resource := range []string{"persistentvolumes", "volumeattachments", "missing-pv"} {
		t.Run(resource, func(t *testing.T) {
			scheme := runtime.NewScheme()
			_ = corev1.AddToScheme(scheme)
			_ = storagev1.AddToScheme(scheme)
			dc := dynamicfake.NewSimpleDynamicClient(scheme, drainAttachment("orphan"))
			dc.PrependReactor("list", resource, func(ktesting.Action) (bool, runtime.Object, error) {
				list := &unstructured.UnstructuredList{}
				list.SetContinue("more")
				return true, list, nil
			})
			if _, err := (&agent{dc: dc}).persistentVolumes(t.Context()); err == nil {
				t.Fatal("incomplete inventory accepted")
			}
		})
	}
}
