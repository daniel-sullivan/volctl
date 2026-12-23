package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestCephTakeover(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	read := func(path string) string {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(data))
	}
	write := func(path, data string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(data), 0700); err != nil {
			t.Fatal(err)
		}
	}
	remove := func(path string) {
		t.Helper()
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	absent := func(path string) {
		t.Helper()
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("%s remains: %v", path, err)
		}
	}
	scheme := runtime.NewScheme()
	if err := storagev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	mustCore := corev1.AddToScheme(scheme)
	if mustCore != nil {
		t.Fatal(mustCore)
	}
	dc := dynamicfake.NewSimpleDynamicClient(scheme)
	vas := dc.Resource(storagev1.SchemeGroupVersion.WithResource("volumeattachments"))
	add := func(name, host string) *storagev1.VolumeAttachment {
		va := drainAttachment(name)
		va.Annotations[servingHostAnnotation] = host
		data, err := runtime.DefaultUnstructuredConverter.ToUnstructured(va)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = vas.Create(ctx, &unstructured.Unstructured{Object: data}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		return va
	}
	drop := func(name string) {
		if err := vas.Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	host := func(name string) *agent {
		dir := filepath.Join(root, name)
		for _, sub := range []string{"ceph/pool", "owners", "hosts", "nvme/nvme1"} {
			if err := os.MkdirAll(filepath.Join(dir, sub), 0700); err != nil {
				t.Fatal(err)
			}
		}
		for _, file := range []string{"owners/owner", "hosts/env"} {
			write(filepath.Join(dir, file), "nqn.old\nnqn.peer\nnqn.next\nnqn.back\n")
		}
		for _, file := range []string{"ceph/pool/ceph.conf", "ceph/pool/keyring", "volctl-crypto"} {
			write(filepath.Join(dir, file), "")
		}
		script := strings.NewReplacer("/var/lock/volctl.lock", dir+"/lock", "/sys/kernel/config/nvmet", dir+"/nvmet").Replace(read("../host/volctl"))
		write(dir+"/volctl", script+"\n")
		provider := strings.NewReplacer("/sys/class/nvme", dir+"/nvme", "[ -b \"$dev\" ]", "[ -n \"$dev\" ]").Replace(read("../host/volctl-ceph"))
		write(dir+"/volctl-ceph", provider+"\n"+read("testdata/krbd.sh")+"\n")
		return &agent{dc: dc, host: name, owner: "owner", environment: "env", attachmentDir: dir + "/records", volctl: []string{"env", "VOLCTL_CONFIG_DIR=" + dir, "VOLCTL_CONFIG_FILE=" + dir + "/missing", "VOLCTL_ATTACHMENT_DIR=" + dir + "/records", "VOLCTL_POOLS=pool", "VOLCTL_CEPH_POOLS=pool=owner:env", "VOLCTL_ADDR=127.0.0.1", dir + "/volctl"}}
	}
	a, b := host("a"), host("b")
	attach := func(agent *agent, va *storagev1.VolumeAttachment, id string) error {
		t.Helper()
		op := &unstructured.Unstructured{}
		op.SetAnnotations(map[string]string{attachmentName: va.Name, attachmentUID: string(va.UID)})
		args := []string{"csi-attach", id, va.Annotations[attachmentNodeID]}
		_, err := agent.runAttachment(ctx, agent.hostCommand(ctx, "pool", args...), op, args)
		return err
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	old, peer := add("old", "a"), add("peer", "a")
	// Upgrade: v0.1.7 exported both disks over one client, without UID files.
	for _, id := range []string{"vol-ab", "vol-cd"} {
		write(root+"/a/"+id+".map", "legacy")
		write(root+"/"+id+".lock", "legacy")
		write(root+"/"+id+".watch", "")
		write(root+"/a/"+id+".open", "")
		write(root+"/a/"+id+".export", "legacy")
	}
	busy := root + "/a/nvme/nvme1/subsysnqn"
	write(busy, nqnPrefix+"vol-ab")
	if err := attach(a, old, "vol-ab"); err == nil || read(root+"/a/vol-ab.export") != "legacy" {
		t.Fatalf("removed a busy legacy export: %v", err)
	}
	remove(busy)
	must(attach(a, old, "vol-ab"))
	must(attach(a, peer, "vol-cd"))
	first, second := read(root+"/vol-ab.lock"), read(root+"/vol-cd.lock")
	if first == second || first == "legacy" || second == "legacy" {
		t.Fatal("did not remap both legacy images")
	}
	must(attach(a, old, "vol-ab"))
	if read(root+"/vol-ab.lock") != first {
		t.Fatal("same generation remapped")
	}
	write(busy, nqnPrefix+"vol-ab")
	now := metav1.Now()
	old.DeletionTimestamp = &now
	old.Finalizers = []string{"test"}
	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(old)
	must(err)
	_, err = vas.Update(ctx, &unstructured.Unstructured{Object: obj}, metav1.UpdateOptions{})
	must(err)
	op := &unstructured.Unstructured{}
	op.SetAnnotations(map[string]string{attachmentName: old.Name, attachmentUID: string(old.UID)})
	detach := []string{"csi-detach", "vol-ab", "nqn.old"}
	if _, err := a.runAttachment(ctx, a.hostCommand(ctx, "pool", detach...), op, detach); err == nil || read(root+"/a/vol-ab.export") != "nqn.old" {
		t.Fatal("guarded detach bypassed a live initiator")
	}
	drop("old")
	next := add("next", "b")
	if err := attach(b, next, "vol-ab"); err == nil || !strings.Contains(err.Error(), "RBD lock holder: "+first) {
		t.Fatalf("live holder: %v", err)
	}
	absent(root + "/b/vol-ab.export")
	absent(root + "/vol-ab.fenced-" + first)
	// A reconnects during takeover. Don't remove an active local initiator.
	write(busy, nqnPrefix+"vol-ab")
	if err := a.reconcileCephAttachments(ctx); err == nil || read(root+"/a/vol-ab.export") != "nqn.old" {
		t.Fatalf("busy export: %v", err)
	}
	remove(root + "/vol-ab.watch") // the old host disappears from Ceph too
	must(attach(b, next, "vol-ab"))
	read(root + "/vol-ab.fenced-" + first)
	replacement := read(root + "/vol-ab.lock")
	if replacement == first || read(root+"/b/vol-ab.export") != "nqn.next" {
		t.Fatal("no takeover")
	}
	remove(busy)
	must(a.reconcileCephAttachments(ctx))
	absent(root + "/a/vol-ab.map")
	absent(root + "/a/vol-ab.export")
	if read(root+"/vol-cd.lock") != second || read(root+"/a/vol-cd.export") != "nqn.peer" || read(root+"/vol-ab.lock") != replacement {
		t.Fatal("cleanup affected another client")
	}
	drop("next")
	must(b.reconcileCephAttachments(ctx))
	back := add("back", "a")
	must(attach(a, back, "vol-ab"))
	if err := attach(a, old, "vol-ab"); err == nil || read(root+"/a/vol-ab.export") != "nqn.back" || read(root+"/vol-ab.lock") == first {
		t.Fatalf("late operation: %v", err)
	}
	// Legacy CSI mounts can outlive both a guest and its PV. The agent
	// must retire the export as well as both mounts, without removing RBD data.
	drop("back")
	remove(root + "/a/records/owner/pool/vol-ab")
	a.sysRBD = root + "/rbd"
	must(os.MkdirAll(a.sysRBD+"/1", 0700))
	for k, v := range map[string]string{"pool": "pool", "pool_ns": "", "name": "vol-ab", "client_id": "client1", "current_snap": "-"} {
		write(a.sysRBD+"/1/"+k, v)
	}
	var retired []string
	a.incus = &incusService{agent: a, project: "owner", guests: map[string]bool{"gone": true}, root: root + "/a/mounts", expose: root + "/a/views", backends: []incusBackend{{pool: "pool", host: "a", ceph: true}}, testOps: &attachmentOps{
		mounted: func(string) (bool, error) { return true, nil }, connected: func(string) bool { return true },
		unmount:   func(p string) error { retired = append(retired, p); return nil },
		exclusive: fakeExclusive, disconnect: func(q string) error { read(root + "/a/vol-ab.export"); retired = append(retired, q); return nil },
	}}
	serveInstance(t, a.incus, "gone")
	pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv"}}
	pv.Spec.CSI = &corev1.CSIPersistentVolumeSource{Driver: driverName, VolumeHandle: "vol-cd"}
	data, err := runtime.DefaultUnstructuredConverter.ToUnstructured(pv)
	must(err)
	_, err = dc.Resource(corev1.SchemeGroupVersion.WithResource("persistentvolumes")).Create(ctx, &unstructured.Unstructured{Object: data}, metav1.CreateOptions{})
	must(err)
	must(a.reconcileCephAttachments(ctx))
	if read(root+"/a/vol-cd.export") != "nqn.peer" {
		t.Fatal("legacy cleanup hit live volume")
	}
	if len(retired) != 3 || retired[2] != nqnPrefix+"vol-ab" {
		t.Fatal(retired)
	}
	for _, suffix := range []string{"export", "open", "map"} {
		absent(root + "/a/vol-ab." + suffix)
	}

}

func TestDetachAcknowledgment(t *testing.T) {
	for _, tc := range []string{"silent", "claimed-hung", "off", "late-claim", "slow", "api-failure", "zfs"} {
		t.Run(tc, func(t *testing.T) {
			t.Parallel()
			old := drainAttachment("old")
			old.Annotations[servingHostAnnotation] = "b"
			now := metav1.Now()
			old.DeletionTimestamp = &now
			old.Finalizers = []string{"external-attacher/test"}
			pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv"}}
			pv.Spec.CSI = &corev1.CSIPersistentVolumeSource{Driver: driverName, VolumeHandle: "vol-ab"}
			f, ops := newFakeStorage("a", "b")
			for _, h := range f.hosts {
				h.ceph = true
				h.vols["vol-ab"] = &fakeVol{state: "available"}
			}
			if tc == "zfs" {
				f.hosts["a"].ceph = false
				delete(f.hosts["a"].vols, "vol-ab")
			}
			c := zfsController(ops, []string{"a", "b"}, pv, old)
			c.cephFailover = tc != "off"
			dc := ops.dc.(*dynamicfake.FakeDynamicClient)
			var pending *unstructured.Unstructured
			dc.PrependReactor("create", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
				o := a.(ktesting.CreateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
				args, _, _ := unstructured.NestedStringSlice(o.Object, "spec", "args")
				host, _, _ := unstructured.NestedString(o.Object, "spec", "host")
				if host != "b" {
					return false, nil, nil
				}
				if args[0] != "detach" {
					if tc == "slow" || tc == "claimed-hung" {
						return false, nil, nil
					}
					// This agent didn't answer the inventory probe either.
					return true, nil, errors.New("inventory unavailable")
				}
				o.SetName("detach")
				o.SetUID("operation")
				o.SetResourceVersion("23")
				pending = o
				return true, o, nil
			})
			reads := 0
			dc.PrependReactor("get", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
				if a.(ktesting.GetAction).GetName() != "detach" {
					return false, nil, nil
				}
				reads++
				if tc == "claimed-hung" {
					_ = unstructured.SetNestedField(pending.Object, phaseRunning, "status", "phase")
				}
				if tc == "slow" {
					return true, opObject("detach", phaseRunning, &fakeOp{}), nil
				}
				if tc == "api-failure" && reads > 1 {
					return true, nil, errors.New("API unavailable")
				}
				return true, pending.DeepCopy(), nil
			})
			dc.PrependWatchReactor("volctloperations", func(a ktesting.Action) (bool, watch.Interface, error) {
				name, _ := a.(ktesting.WatchAction).GetWatchRestrictions().Fields.RequiresExactMatch("metadata.name")
				if name != "detach" {
					return false, nil, nil
				}
				w := watch.NewRaceFreeFake()
				if tc == "slow" {
					time.AfterFunc(probeTimeout+100*time.Millisecond, func() { w.Modify(opObject("detach", phaseFailed, &fakeOp{message: "still mounted"})) })
				}
				return true, w, nil
			})
			cancelled := false
			dc.PrependReactor("delete", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
				d := a.(ktesting.DeleteAction)
				if d.GetName() != "detach" {
					return false, nil, nil
				}
				p := d.GetDeleteOptions().Preconditions
				if p != nil && p.UID != nil && *p.UID == "operation" && p.ResourceVersion != nil && *p.ResourceVersion == "23" {
					cancelled = true
					if tc == "late-claim" {
						return true, nil, errors.New("claim conflict")
					}
				}
				return true, nil, nil
			})
			start := time.Now()
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			_, err := c.ControllerUnpublishVolume(ctx, &csi.ControllerUnpublishVolumeRequest{VolumeId: "vol-ab", NodeId: "nqn.old"})
			if tc == "silent" || tc == "claimed-hung" {
				if err != nil || !cancelled || reads < 2 || time.Since(start) < probeTimeout {
					t.Fatalf("unconfirmed silence: %v, %v, %d reads", err, cancelled, reads)
				}
				return
			}
			want := map[string]string{"off": "context deadline exceeded", "late-claim": "claim conflict", "slow": "still mounted", "api-failure": "API unavailable", "zfs": "local ZFS volumes wait"}[tc]
			if err == nil || !strings.Contains(err.Error(), want) || cancelled != (tc == "late-claim") {
				t.Fatalf("detach: %v, cancelled %v", err, cancelled)
			}
		})
	}
}

func TestLookupWithOneCephClientHung(t *testing.T) {
	f, ops := newFakeStorage("a", "b")
	for _, h := range f.hosts {
		h.ceph = true
		h.vols["vol-ab"] = &fakeVol{state: "available"}
	}
	f.hosts["a"].slowList = 4 * time.Second
	c := zfsController(ops, []string{"a", "b"})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if v, _, err := c.locate(ctx, func(v vol) bool { return v.ID == "vol-ab" }); err != nil || v == nil {
		t.Fatalf("healthy shared copy not used: %v", err)
	}
}

func TestFailedOperationClaimCannotRun(t *testing.T) {
	dir := t.TempDir()
	dc := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	a := agent{dc: dc}
	// Claim GET fails: this operation no longer exists.
	o := opObject("gone", "", &fakeOp{})
	_ = unstructured.SetNestedStringSlice(o.Object, []string{"list"}, "spec", "args")
	a.volctl = []string{"sh", "-c", "touch " + filepath.Join(dir, "executed")}
	a.execute(t.Context(), o)
	if _, err := os.Stat(filepath.Join(dir, "executed")); !os.IsNotExist(err) {
		t.Fatal("executed without claiming the operation")
	}
}
