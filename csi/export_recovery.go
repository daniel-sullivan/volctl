package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

var vaResource = storagev1.SchemeGroupVersion.WithResource("volumeattachments")
var pvResource = corev1.SchemeGroupVersion.WithResource("persistentvolumes")
var pvcResource = corev1.SchemeGroupVersion.WithResource("persistentvolumeclaims")
var csiNodeResource = storagev1.SchemeGroupVersion.WithResource("csinodes")

type exportRecovery struct{ name, uid, node, pv, volume, pool string }

func (a *agent) recoveredExportPresent(r exportRecovery) bool {
	data, err := os.ReadFile(filepath.Join(a.attachmentDir, a.owner, r.pool, r.volume))
	if err != nil || strings.TrimSpace(string(data)) != r.uid+" "+r.node+" "+r.name {
		return false
	}
	links, err := filepath.Glob(filepath.Join("/sys/kernel/config/nvmet/ports", "*", "subsystems", nqnPrefix+r.volume))
	if err != nil {
		return false
	}
	for _, link := range links {
		if info, err := os.Lstat(link); err == nil && info.Mode()&os.ModeSymlink != 0 {
			return true
		}
	}
	return false
}

func (a *agent) recoveryCandidate(va *unstructured.Unstructured) (exportRecovery, bool) {
	var r exportRecovery
	if a.incus == nil || va.GetDeletionTimestamp() != nil || va.GetUID() == "" {
		return r, false
	}
	attacher, _, _ := unstructured.NestedString(va.Object, "spec", "attacher")
	attached, _, _ := unstructured.NestedBool(va.Object, "status", "attached")
	meta, _, _ := unstructured.NestedStringMap(va.Object, "status", "attachmentMetadata")
	ann := va.GetAnnotations()
	r = exportRecovery{name: va.GetName(), uid: string(va.GetUID()), node: ann[attachmentNodeID], pool: meta["pool"]}
	r.pv, _, _ = unstructured.NestedString(va.Object, "spec", "source", "persistentVolumeName")
	r.volume = strings.TrimPrefix(meta["nqn"], nqnPrefix)
	if attacher != driverName || !attached || !argOK.MatchString(r.name) || !argOK.MatchString(r.uid) || !argOK.MatchString(r.node) || !argOK.MatchString(r.pool) || r.pv == "" || !incusVolumeID.MatchString(r.volume) || meta["nqn"] != nqnPrefix+r.volume || r.uid != meta[attachmentUID] || r.node != a.incus.node.hostnqn || ann[servingHostAnnotation] != a.host || meta["serving-host"] != a.host {
		return exportRecovery{}, false
	}
	matches := 0
	for _, b := range a.incus.backends {
		if b.pool == r.pool && b.host == a.host && b.target == meta["traddr"] {
			matches++
		}
	}
	if matches != 1 {
		return exportRecovery{}, false
	}
	return r, true
}

func (a *agent) validateRecovery(ctx context.Context, expected exportRecovery) error {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	va, err := a.dc.Resource(vaResource).Get(ctx, expected.name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	r, ok := a.recoveryCandidate(va)
	nodeName, _, _ := unstructured.NestedString(va.Object, "spec", "nodeName")
	if !ok || r != expected || !a.incus.guests[nodeName] {
		return fmt.Errorf("attachment changed")
	}
	pv, err := a.dc.Resource(pvResource).Get(ctx, r.pv, metav1.GetOptions{})
	if err != nil {
		return err
	}
	driver, _, _ := unstructured.NestedString(pv.Object, "spec", "csi", "driver")
	id, _, _ := unstructured.NestedString(pv.Object, "spec", "csi", "volumeHandle")
	phase, _, _ := unstructured.NestedString(pv.Object, "status", "phase")
	claimName, _, _ := unstructured.NestedString(pv.Object, "spec", "claimRef", "name")
	claimNS, _, _ := unstructured.NestedString(pv.Object, "spec", "claimRef", "namespace")
	claimUID, _, _ := unstructured.NestedString(pv.Object, "spec", "claimRef", "uid")
	if pv.GetDeletionTimestamp() != nil || driver != driverName || id != r.volume || phase != "Bound" || claimName == "" || claimNS == "" || claimUID == "" {
		return fmt.Errorf("PV changed")
	}
	claim, err := a.dc.Resource(pvcResource).Namespace(claimNS).Get(ctx, claimName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	claimPV, _, _ := unstructured.NestedString(claim.Object, "spec", "volumeName")
	claimPhase, _, _ := unstructured.NestedString(claim.Object, "status", "phase")
	if string(claim.GetUID()) != claimUID || claimPV != r.pv || claimPhase != "Bound" {
		return fmt.Errorf("claim changed")
	}
	node, err := a.dc.Resource(csiNodeResource).Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	drivers, _, err := unstructured.NestedSlice(node.Object, "spec", "drivers")
	if err != nil {
		return err
	}
	matches := 0
	for _, d := range drivers {
		m, ok := d.(map[string]any)
		if ok && m["name"] == driverName && m["nodeID"] == r.node {
			matches++
		}
	}
	if matches != 1 {
		return fmt.Errorf("CSI node changed")
	}
	vas, err := a.dc.Resource(vaResource).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	if vas.GetContinue() != "" {
		return fmt.Errorf("incomplete attachment inventory")
	}
	for _, other := range vas.Items {
		pvName, _, _ := unstructured.NestedString(other.Object, "spec", "source", "persistentVolumeName")
		attacher, _, _ := unstructured.NestedString(other.Object, "spec", "attacher")
		if attacher == driverName && pvName == r.pv && (other.GetName() != r.name || string(other.GetUID()) != r.uid) {
			return fmt.Errorf("multiple attachments")
		}
	}
	return nil
}

func (a *agent) recoverCephExports(ctx context.Context) error {
	if a.incus == nil {
		return nil
	}
	vas, err := a.dc.Resource(vaResource).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	if vas.GetContinue() != "" {
		return fmt.Errorf("incomplete attachment inventory")
	}
	var failures []error
	poolKinds := make(map[string]string)
	for i := range vas.Items {
		r, ok := a.recoveryCandidate(&vas.Items[i])
		if !ok {
			continue
		}
		if a.recoveredExportPresent(r) {
			continue
		}
		kind, checked := poolKinds[r.pool]
		if !checked {
			probe, cancel := context.WithTimeout(ctx, probeTimeout)
			out, err := a.hostCommand(probe, r.pool, "locate-zfs-attachment", r.volume, r.node).Output()
			cancel()
			if err != nil {
				failures = append(failures, fmt.Errorf("%s: inspect pool: %w", r.pool, err))
				poolKinds[r.pool] = "unknown"
				continue
			}
			kind = strings.TrimSpace(string(out))
			poolKinds[r.pool] = kind
		}
		if kind != "ceph" {
			continue
		}
		if err := a.validateRecovery(ctx, r); err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", r.volume, err))
			continue
		}
		cmd := a.hostCommand(ctx, r.pool, "csi-recover-attach", r.volume, r.node, r.uid, r.name)
		_, err = runLocked(cmd, r.uid+" "+r.name, func() (string, error) {
			if err := a.validateRecovery(ctx, r); err != nil {
				return "", err
			}
			return "run", nil
		})
		if err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", r.volume, err))
		}
	}
	return errors.Join(failures...)
}
