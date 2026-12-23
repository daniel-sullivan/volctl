package main

import (
	"context"
	"errors"
	csi "github.com/container-storage-interface/spec/lib/go/csi"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
			return b, os.WriteFile(record, []byte("replacement nqn.host\n"), 0600)
		},
		source: func(context.Context, incusRequest) (string, error) { return "", nil }, mounted: func(string) (bool, error) { return false, nil },
		prepare: func(string) error { return nil }, maps: func(context.Context, string) (idMap, idMap, error) { return idMap{}, idMap{}, nil },
		connected: func(string) bool { return true }, connect: func(string, string) (string, error) {
			calls++
			if exec.Command("flock", "-n", a.lockPath, "true").Run() == nil {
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
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	script := filepath.Join(dir, "incus")
	var calls []string
	s.testOps = &attachmentOps{mounted: func(string) (bool, error) { return true, nil }, connected: func(string) bool { return true }, unmount: func(p string) error { calls = append(calls, p); return nil }, disconnect: func(q string) error { calls = append(calls, q); return nil }}
	view := s.view(incusRequest{Guest: "guest", Volume: "vol-ab"})
	if err := os.WriteFile(script, []byte("#!/bin/sh\necho '[{\"name\":\"guest\",\"status\":\"Running\",\"devices\":{\"volctl-vol-ab\":{\"source\":\""+view+"\",\"type\":\"disk\",\"path\":\"/guest/vol-ab\",\"shift\":\"false\"}}}]'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := a.reconcileCephAttachments(t.Context()); err == nil || !strings.Contains(err.Error(), "guest") || len(calls) != 0 {
		t.Fatalf("active guest: %v %v", err, calls)
	}
	if err := os.WriteFile(script, []byte("#!/bin/sh\necho '[]'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := a.reconcileCephAttachments(t.Context()); err != nil {
		t.Fatal(err)
	}
	if strings.Join(calls, ",") != view+","+s.root+"/vol-ab,"+nqnPrefix+"vol-ab" {
		t.Fatal(calls)
	}
}
func TestAuditMappings(t *testing.T) {
	dir := t.TempDir()
	a := agent{sysRBD: dir + "/devices", attachmentDir: dir + "/state", owner: "owner"}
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
			put(a.attachmentDir+"/owner/pool/"+id, "uid-1 nqn.host")
		}
	}
	out, err := a.auditMappings()
	if err != nil || len(out) != 2 || !strings.Contains(out[0], "unrecorded") || !strings.Contains(out[1], "shared") {
		t.Fatalf("legacy: %v %v", out, err)
	}
	put(a.sysRBD+"/vol-ab/client_id", "client2")
	put(a.attachmentDir+"/owner/pool/vol-ab", "uid-2 nqn.host")
	if out, err = a.auditMappings(); err != nil || len(out) != 0 {
		t.Fatalf("cycled: %v %v", out, err)
	}
}
