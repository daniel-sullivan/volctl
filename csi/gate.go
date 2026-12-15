package main

// Holding pods during a migration's switch. Deleting a pod is not enough: its controller
// recreates it at once on the same node, so the volume never detaches. While a PVC is fenced
// the migrator keeps a ConfigMap "volctl-hold-<pvc>" (label volctl.yatabe.network/hold) in the
// PVC's namespace; the MutatingAdmissionPolicy volctl-hold-pods (deployment-specific,
// config/volctl-csi/hold.yaml) adds the scheduling gate below to every new pod that uses a held
// claim. Gated pods stay Pending without a node, so nothing keeps the volume attached. When the
// switch ends (or is aborted) the migrator deletes the ConfigMap and removes the gates; the
// pods then schedule and attach on the new pool. Replica counts are never touched.

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	holdGate  = annPrefix + "migration"
	holdLabel = annPrefix + "hold"
)

func holdName(pvc *corev1.PersistentVolumeClaim) string {
	n := "volctl-hold-" + pvc.Name
	if len(n) > 253 {
		n = n[:253]
	}
	return n
}

// hold makes the admission policy gate new pods that use pvc.
func (m *migrator) hold(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: holdName(pvc), Namespace: pvc.Namespace,
			Labels: map[string]string{holdLabel: "true"}},
		Data: map[string]string{"claim": pvc.Name, "to": pvc.Annotations[annTo],
			"since": time.Now().UTC().Format(time.RFC3339)},
	}
	_, err := m.kc.cs.CoreV1().ConfigMaps(pvc.Namespace).Create(ctx, cm, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("hold pods of %s: %w", pvc.Name, err)
	}
	return nil
}

// release ends the hold and lets gated pods schedule. Safe to call when nothing is held.
// Gates are removed before and after the ConfigMap goes, so a pod admitted in between is not
// left gated; the ConfigMap is the record that a release is still owed.
func (m *migrator) release(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	if err := m.ungate(ctx, pvc); err != nil {
		return err
	}
	err := m.kc.cs.CoreV1().ConfigMaps(pvc.Namespace).Delete(ctx, holdName(pvc), metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	time.Sleep(5 * time.Second) // the policy's view of holds lags by an informer
	return m.ungate(ctx, pvc)
}

func (m *migrator) ungate(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	pods, err := m.kc.cs.CoreV1().Pods(pvc.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if !usesClaim(p, pvc.Name) || !hasGate(p) {
			continue
		}
		for try := 0; try < 5; try++ {
			gates := p.Spec.SchedulingGates[:0:0]
			for _, g := range p.Spec.SchedulingGates {
				if g.Name != holdGate {
					gates = append(gates, g)
				}
			}
			p.Spec.SchedulingGates = gates
			if _, err = m.kc.cs.CoreV1().Pods(p.Namespace).Update(ctx, p, metav1.UpdateOptions{}); err == nil || apierrors.IsNotFound(err) {
				break
			}
			if p, err = m.kc.cs.CoreV1().Pods(p.Namespace).Get(ctx, p.Name, metav1.GetOptions{}); err != nil {
				break
			}
		}
	}
	return nil
}

func (m *migrator) holding(ctx context.Context, pvc *corev1.PersistentVolumeClaim) bool {
	_, err := m.kc.cs.CoreV1().ConfigMaps(pvc.Namespace).Get(ctx, holdName(pvc), metav1.GetOptions{})
	return err == nil
}

func hasGate(p *corev1.Pod) bool {
	for _, g := range p.Spec.SchedulingGates {
		if g.Name == holdGate {
			return true
		}
	}
	return false
}
