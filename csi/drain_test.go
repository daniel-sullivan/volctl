package main

import (
	"slices"
	"strings"
	"testing"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
)

func drainAttachment(name string) *storagev1.VolumeAttachment {
	pv := "pv"
	return &storagev1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid"), Annotations: map[string]string{"csi.alpha.kubernetes.io/node-id": "nqn." + name}},
		Spec:       storagev1.VolumeAttachmentSpec{Attacher: driverName, NodeName: "guest-" + name, Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: &pv}},
	}
}

func TestUnpublishWithReusedPVName(t *testing.T) {
	storage, ops := newFakeStorage("a")
	storage.hosts["a"].vols["vol-ab"] = &fakeVol{state: "in-use", host: "nqn.old"}
	va := drainAttachment("old")
	now := metav1.Now()
	va.DeletionTimestamp = &now
	va.Finalizers = []string{"external-attacher/test"}
	va.Status.Attached = true
	pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv", UID: "current"}}
	pv.Spec.CSI = &corev1.CSIPersistentVolumeSource{Driver: driverName, VolumeHandle: "vol-ab"}
	c := zfsController(ops, []string{"a"}, pv, va)

	// Kubernetes has replaced the PV, but the informer still sees its predecessor.
	stale := pv.DeepCopy()
	stale.UID, stale.Spec.CSI.VolumeHandle = "previous", "vol-cd"
	index := cache.NewIndexer(cache.MetaNamespaceKeyFunc, nil)
	if err := index.Add(stale); err != nil {
		t.Fatal(err)
	}
	c.pvs = corelisters.NewPersistentVolumeLister(index)
	_, err := c.ControllerUnpublishVolume(t.Context(), &csi.ControllerUnpublishVolumeRequest{VolumeId: "vol-ab", NodeId: "nqn.old"})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(storage.exports, []string{"a:detach vol-ab nqn.old"}) {
		t.Fatalf("successful unpublish sent %v; expected detach for the current PV", storage.exports)
	}
}

func TestDrain(t *testing.T) {
	for _, backend := range []string{"ceph", "zfs"} {
		for _, tc := range []struct {
			name                                          string
			publishFirst, gone, down, reserved, bothHosts bool
		}{
			{name: "detach-first"},
			{name: "publish-first", publishFirst: true},
			{name: "deleted-node", publishFirst: true, gone: true},
			{name: "unreachable-agent", down: true, gone: true},
			{name: "lost-publish-reply", publishFirst: true, reserved: true},
			{name: "different-serving-hosts", publishFirst: true, bothHosts: true},
		} {
			t.Run(backend+"/"+tc.name, func(t *testing.T) {
				ctx := t.Context()
				old, next := drainAttachment("old"), drainAttachment("new")
				now := metav1.Now()
				old.DeletionTimestamp = &now
				old.Finalizers = []string{"external-attacher/test"}
				old.Status.Attached = !tc.reserved
				agent := "b"
				storage, ops := newFakeStorage("a", "b")
				storage.hosts["b"].vols["vol-ab"] = &fakeVol{state: "in-use", host: "nqn.old"}
				if backend == "ceph" {
					// The first copy of shared inventory has no local NVMe export.
					agent = "a"
					storage.hosts["a"].ceph, storage.hosts["b"].ceph = true, true
					storage.hosts["a"].vols["vol-ab"] = &fakeVol{state: "available"}
					old.Annotations[servingHostAnnotation] = "b"
					if tc.bothHosts {
						next.Annotations[servingHostAnnotation] = "a"
					}
				}
				pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv"}}
				pv.Spec.CSI = &corev1.CSIPersistentVolumeSource{Driver: driverName, VolumeHandle: "vol-ab"}
				k := fake.NewSimpleClientset(pv, old, next)
				for guest, host := range map[string]string{"old": "b", "new": "a"} {
					if guest == "old" && tc.gone {
						continue
					}
					meta := metav1.ObjectMeta{Name: "guest-" + guest, Labels: map[string]string{"host": host}}
					if _, err := k.CoreV1().Nodes().Create(ctx, &corev1.Node{ObjectMeta: meta}, metav1.CreateOptions{}); err != nil {
						t.Fatal(err)
					}
					n := &storagev1.CSINode{ObjectMeta: meta, Spec: storagev1.CSINodeSpec{Drivers: []storagev1.CSINodeDriver{{Name: driverName, NodeID: "nqn." + guest}}}}
					if _, err := k.StorageV1().CSINodes().Create(ctx, n, metav1.CreateOptions{}); err != nil {
						t.Fatal(err)
					}
				}
				// A fresh controller on every RPC; only API and host state persist.
				restart := func() *controller {
					c := zfsController(ops, []string{"a", "b"})
					c.kube, c.nodeServer = k, nodeServerResolver(k, "host")
					return c
				}
				publish := func() error {
					_, err := restart().ControllerPublishVolume(ctx, &csi.ControllerPublishVolumeRequest{VolumeId: "vol-ab", NodeId: "nqn.new", VolumeCapability: createRequest("pvc").VolumeCapabilities[0]})
					return err
				}
				detach := func() error {
					_, err := restart().ControllerUnpublishVolume(ctx, &csi.ControllerUnpublishVolumeRequest{VolumeId: "vol-ab", NodeId: "nqn.old"})
					return err
				}
				if tc.down {
					storage.set("b", func(h *fakeHost) { h.down = true })
					// down injects an API read failure, not a silent operation.
					if err := detach(); err == nil || !strings.Contains(err.Error(), "host unreachable") {
						t.Fatalf("unreachable detach: %v", err)
					}
					if err := publish(); err == nil {
						t.Fatal("published with unreachable owner")
					}
					for _, op := range storage.exports {
						if strings.Contains(op, ":attach ") {
							t.Fatal(op)
						}
					}
					storage.exports = nil
					storage.set("b", func(h *fakeHost) { h.down = false })
				}
				if tc.publishFirst {
					if err := publish(); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "nqn.old") {
						t.Errorf("expected single-writer conflict with old node, got %v", err)
					}
				}
				if err := detach(); err != nil {
					t.Fatalf("old detach: %v", err)
				}
				if backend == "ceph" {
					if err := publish(); status.Code(err) != codes.FailedPrecondition {
						t.Fatalf("published before the attacher confirmed detach: %v", err)
					}
				}
				// external-attacher drops its finalizer only after successful unpublish.
				vas := k.StorageV1().VolumeAttachments()
				if err := vas.Delete(ctx, "old", metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
				if err := publish(); err != nil {
					t.Fatalf("new publish: %v", err)
				}
				if err := detach(); err != nil {
					t.Fatalf("late old detach: %v", err)
				}
				if want := []string{"b:detach vol-ab nqn.old", agent + ":attach vol-ab nqn.new"}; !slices.Equal(storage.exports, want) {
					t.Fatalf("exports %v, want %v", storage.exports, want)
				}
				got, err := vas.Get(ctx, "new", metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if backend == "ceph" && got.Annotations[servingHostAnnotation] != "a" {
					t.Fatalf("wrong serving host: %v", got.Annotations)
				}
			})
		}
	}
}
