package main

import (
	"fmt"
	"sync"
	"testing"
	"time"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Exercise the real RPC handlers and operation watchers. Agent
// response delays are rounded means from an eight-volume burst. This isolates
// serialization; API throttling, hardware contention and kubelet aren't modeled.
func TestBurst(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	storage, ops := newFakeStorage("a", "b")
	for _, h := range storage.hosts {
		h.delay = map[string]time.Duration{
			"list": 704 * time.Millisecond, "locate-zfs-attachment": 22 * time.Millisecond,
			"create": 1875 * time.Millisecond, "attach": 1167 * time.Millisecond,
		}
	}
	c := zfsController(ops, []string{"a", "b"})
	var wg sync.WaitGroup
	start := time.Now()
	for i := range 80 {
		wg.Go(func() {
			name := fmt.Sprintf("work-%d", i)
			pvc := claim(name, name)
			if _, err := c.kube.CoreV1().PersistentVolumeClaims("ns").Create(ctx, pvc, metav1.CreateOptions{}); err != nil {
				t.Error(err)
				return
			}
			req := createRequest("pvc-" + string(pvc.UID))
			res, err := c.CreateVolume(ctx, req)
			if err != nil {
				t.Error(err)
				return
			}
			id := res.Volume.VolumeId
			pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: name}}
			pv.Spec.CSI = &corev1.CSIPersistentVolumeSource{Driver: driverName, VolumeHandle: id}
			if _, err := c.kube.CoreV1().PersistentVolumes().Create(ctx, pv, metav1.CreateOptions{}); err != nil {
				t.Error(err)
				return
			}
			va := drainAttachment(name)
			va.Spec.Source.PersistentVolumeName = &name
			va.Annotations[attachmentNodeID] = "nqn.worker"
			if _, err := c.kube.StorageV1().VolumeAttachments().Create(ctx, va, metav1.CreateOptions{}); err != nil {
				t.Error(err)
				return
			}
			if _, err := c.ControllerPublishVolume(ctx, &csi.ControllerPublishVolumeRequest{VolumeId: id, NodeId: "nqn.worker", VolumeCapability: req.VolumeCapabilities[0]}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	t.Logf("80 create + publish: %s, %d operations, placement %d/%d", elapsed, storage.next, len(storage.hosts["a"].vols), len(storage.hosts["b"].vols))
	if elapsed > 10*time.Second || len(storage.creates) != 80 || len(storage.exports) != 80 {
		t.Error("burst did not finish within one provisioner deadline")
	}
}
