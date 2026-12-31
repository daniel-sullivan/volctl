package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	ktesting "k8s.io/client-go/testing"
)

func recoveryFixture(t *testing.T) (*agent, string) {
	t.Helper()
	dir := t.TempDir()
	va := drainAttachment("one")
	va.Annotations[servingHostAnnotation] = "host"
	va.Status.Attached = true
	va.Status.AttachmentMetadata = map[string]string{attachmentUID: "one-uid", "nqn": nqnPrefix + "vol-ab", "pool": "pool", "serving-host": "host", "traddr": "192.0.2.1"}
	pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv"}, Spec: corev1.PersistentVolumeSpec{ClaimRef: &corev1.ObjectReference{Name: "claim", Namespace: "ns", UID: "claim-uid"}, PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: driverName, VolumeHandle: "vol-ab"}}}, Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound}}
	claim := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "claim", Namespace: "ns", UID: "claim-uid"}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "pv"}, Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound}}
	node := &storagev1.CSINode{ObjectMeta: metav1.ObjectMeta{Name: va.Spec.NodeName}, Spec: storagev1.CSINodeSpec{Drivers: []storagev1.CSINodeDriver{{Name: driverName, NodeID: "nqn.one"}}}}
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	_ = storagev1.AddToScheme(scheme)
	a := &agent{host: "host", owner: "owner", attachmentDir: dir, dc: dynamicfake.NewSimpleDynamicClient(scheme, va, pv, claim, node)}
	a.incus = &incusService{node: &nodeAliasForRecovery, guests: map[string]bool{"guest-one": true}, backends: []incusBackend{{pool: "pool", host: "host", target: "192.0.2.1"}}}
	script := filepath.Join(dir, "volctl")
	a.volctl = []string{script}
	return a, dir
}

var nodeAliasForRecovery = node{hostnqn: "nqn.one"}

func TestRecoverExportRetriesAndChecksUnderLock(t *testing.T) {
	a, dir := recoveryFixture(t)
	script := a.volctl[0]
	// First attempt has an unavailable backend. The next succeeds after the
	// locked attachment check and receives the same UID and attachment name.
	body := fmt.Sprintf(`#!/bin/sh
if [ "$1" = locate-zfs-attachment ]; then echo ceph; exit; fi
echo locked
read decision uid name
[ "$decision $uid $name" = 'run one-uid one' ] || exit 1
[ -e %q ] || { touch %q; exit 1; }
echo ok >> %q
`, dir+"/attempt", dir+"/attempt", dir+"/success")
	if err := os.WriteFile(script, []byte(body), 0700); err != nil {
		t.Fatal(err)
	}
	if err := a.recoverCephExports(t.Context()); err == nil {
		t.Fatal("first attempt should fail")
	}
	if err := a.recoverCephExports(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir + "/success"); err != nil {
		t.Fatal(err)
	}
}

func TestRecoverExportRejectsChangedOwner(t *testing.T) {
	a, dir := recoveryFixture(t)
	// Change the serving host as the host command acquires its lock.
	script := a.volctl[0]
	body := fmt.Sprintf(`#!/bin/sh
touch %q
echo locked
read decision uid name
[ "$decision" = run ] && touch %q
`, dir+"/locked", dir+"/ran")
	if err := os.WriteFile(script, []byte(body), 0700); err != nil {
		t.Fatal(err)
	}
	va, err := a.dc.Resource(vaResource).Get(context.Background(), "one", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	va.SetAnnotations(map[string]string{attachmentNodeID: "nqn.one", servingHostAnnotation: "other"})
	if _, err = a.dc.Resource(vaResource).Update(context.Background(), va, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := a.recoverCephExports(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir + "/locked"); !os.IsNotExist(err) {
		t.Fatal("wrong host ran recovery")
	}
}

func TestRecoverExportRechecksAfterLock(t *testing.T) {
	a, dir := recoveryFixture(t)
	body := fmt.Sprintf("#!/bin/sh\nif [ \"$1\" = locate-zfs-attachment ]; then echo ceph; exit; fi\necho locked\nread decision uid name\n[ \"$decision\" = run ] && touch %q\n", dir+"/ran")
	if err := os.WriteFile(a.volctl[0], []byte(body), 0700); err != nil {
		t.Fatal(err)
	}
	dc := a.dc.(*dynamicfake.FakeDynamicClient)
	gets := 0
	dc.PrependReactor("get", "volumeattachments", func(action ktesting.Action) (bool, runtime.Object, error) {
		gets++
		if gets != 2 {
			return false, nil, nil
		}
		replacement := drainAttachment("one")
		replacement.UID = "replacement"
		return true, replacement, nil
	})
	if err := a.recoverCephExports(t.Context()); err == nil {
		t.Fatal("changed attachment was accepted")
	}
	if _, err := os.Stat(dir + "/ran"); !os.IsNotExist(err) {
		t.Fatal("host ran a stale attachment")
	}
}

func TestRecoverExportRechecksPVAfterLock(t *testing.T) {
	a, dir := recoveryFixture(t)
	body := fmt.Sprintf("#!/bin/sh\nif [ \"$1\" = locate-zfs-attachment ]; then echo ceph; exit; fi\necho locked\nread decision uid name\n[ \"$decision\" = run ] && touch %q\n", dir+"/ran")
	if err := os.WriteFile(a.volctl[0], []byte(body), 0700); err != nil {
		t.Fatal(err)
	}
	dc := a.dc.(*dynamicfake.FakeDynamicClient)
	gets := 0
	dc.PrependReactor("get", "persistentvolumes", func(action ktesting.Action) (bool, runtime.Object, error) {
		gets++
		if gets != 2 {
			return false, nil, nil
		}
		pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv"}, Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeReleased}}
		return true, pv, nil
	})
	if err := a.recoverCephExports(t.Context()); err == nil {
		t.Fatal("released PV was accepted")
	}
	if _, err := os.Stat(dir + "/ran"); !os.IsNotExist(err) {
		t.Fatal("host ran stale attachment")
	}
}

func TestRecoverExportRejectsConflictingAttachments(t *testing.T) {
	a, _ := recoveryFixture(t)
	data, err := runtime.DefaultUnstructuredConverter.ToUnstructured(drainAttachment("two"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.dc.Resource(vaResource).Create(t.Context(), &unstructured.Unstructured{Object: data}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	va, err := a.dc.Resource(vaResource).Get(t.Context(), "one", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	candidate, ok := a.recoveryCandidate(va)
	if !ok {
		t.Fatal("missing candidate")
	}
	if err := a.validateRecovery(t.Context(), candidate); err == nil {
		t.Fatal("conflicting attachment accepted")
	}
}

func TestRecoverExportRequiresBoundPVAndClaim(t *testing.T) {
	for _, scenario := range []string{"missing PV", "released PV", "missing claim", "replacement claim", "claim rebound", "claim pending", "missing CSI node", "wrong guest"} {
		t.Run(scenario, func(t *testing.T) {
			a, _ := recoveryFixture(t)
			ctx := t.Context()
			va, err := a.dc.Resource(vaResource).Get(ctx, "one", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			r, ok := a.recoveryCandidate(va)
			if !ok {
				t.Fatal("missing candidate")
			}
			switch scenario {
			case "missing PV":
				err = a.dc.Resource(pvResource).Delete(ctx, "pv", metav1.DeleteOptions{})
			case "released PV":
				pv, e := a.dc.Resource(pvResource).Get(ctx, "pv", metav1.GetOptions{})
				if e != nil {
					t.Fatal(e)
				}
				_ = unstructured.SetNestedField(pv.Object, "Released", "status", "phase")
				_, err = a.dc.Resource(pvResource).Update(ctx, pv, metav1.UpdateOptions{})
			case "missing claim":
				err = a.dc.Resource(pvcResource).Namespace("ns").Delete(ctx, "claim", metav1.DeleteOptions{})
			case "missing CSI node":
				err = a.dc.Resource(csiNodeResource).Delete(ctx, "guest-one", metav1.DeleteOptions{})
			case "wrong guest":
				a.incus.guests = map[string]bool{"another-guest": true}
			default:
				claim, e := a.dc.Resource(pvcResource).Namespace("ns").Get(ctx, "claim", metav1.GetOptions{})
				if e != nil {
					t.Fatal(e)
				}
				switch scenario {
				case "replacement claim":
					claim.SetUID("new-uid")
				case "claim rebound":
					_ = unstructured.SetNestedField(claim.Object, "other", "spec", "volumeName")
				case "claim pending":
					_ = unstructured.SetNestedField(claim.Object, "Pending", "status", "phase")
				}
				_, err = a.dc.Resource(pvcResource).Namespace("ns").Update(ctx, claim, metav1.UpdateOptions{})
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = a.validateRecovery(ctx, r); err == nil {
				t.Fatal("invalid binding was accepted")
			}
		})
	}
}
