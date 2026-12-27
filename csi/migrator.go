package main

// The migrator moves a volume to the pool named by its PVC's annotation
//
//	volctl.yatabe.network/pool: <pool>
//
// with zfs send/recv between the pools' agents. The volume keeps its id, NQN and PV.
//
//	copying    snapshot + send while the workload runs (incremental if the destination still
//	           has a copy from an earlier move); removing/reverting the annotation cancels
//	fenced     ControllerPublish refuses the volume; new pods using the PVC are held by a
//	           scheduling gate (gate.go); pods using it are deleted; wait for detach
//	switching  final incremental, hand-over (source copy -> migrated, destination -> live),
//	           release: gates removed, the replacement pods attach on the new pool
//
// Phase and progress live in PVC annotations, so a restarted controller resumes. Replica
// counts are never touched, so Argo CD has nothing to undo. Source copies are kept for
// volctl.yatabe.network/keep-source (default 168h) and then deleted.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"

	"k8s.io/client-go/kubernetes/scheme"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
)

const (
	annPrefix     = "volctl.yatabe.network/"
	annPool       = annPrefix + "pool"
	annCurrent    = annPrefix + "current-pool"
	annPhase      = annPrefix + "migration-phase"
	annFrom       = annPrefix + "migration-from"
	annTo         = annPrefix + "migration-to"
	annSnap       = annPrefix + "migration-snapshot"
	annStarted    = annPrefix + "migration-started"
	annLast       = annPrefix + "last-migration"
	annKeep       = annPrefix + "keep-source"
	annError      = annPrefix + "migration-error"
	phaseCopying  = "copying"
	phaseFenced   = "fenced"
	phaseSwitch   = "switching"
	defaultKeep   = 7 * 24 * time.Hour
	detachTimeout = 10 * time.Minute
)

type migrator struct {
	c        *controller
	kc       *kube
	pvcs     corelisters.PersistentVolumeClaimLister
	pvs      corelisters.PersistentVolumeLister
	pvIndex  cache.Indexer
	rec      record.EventRecorder
	queue    chan string
	mu       sync.Mutex
	queued   map[string]bool
	lastWarn map[string]string
}

func newMigrator(c *controller, kc *kube) *migrator {
	f := informers.NewSharedInformerFactory(kc.cs, 10*time.Minute)
	pvcInf, pvInf := f.Core().V1().PersistentVolumeClaims(), f.Core().V1().PersistentVolumes()
	_ = pvcInf.Informer().AddIndexers(cache.Indexers{"claimName": func(o any) ([]string, error) {
		return []string{"pvc-" + string(o.(*corev1.PersistentVolumeClaim).UID)}, nil
	}})
	c.claims, c.pvs = pvcInf.Informer().GetIndexer(), pvInf.Lister()
	_ = pvInf.Informer().AddIndexers(cache.Indexers{"handle": func(o any) ([]string, error) {
		if pv, ok := o.(*corev1.PersistentVolume); ok && pv.Spec.CSI != nil && pv.Spec.CSI.Driver == driverName {
			return []string{pv.Spec.CSI.VolumeHandle}, nil
		}
		return nil, nil
	}})
	b := record.NewBroadcaster()
	b.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: kc.cs.CoreV1().Events("")})
	m := &migrator{c: c, kc: kc, pvcs: pvcInf.Lister(), pvs: pvInf.Lister(), pvIndex: pvInf.Informer().GetIndexer(),
		rec:   b.NewRecorder(scheme.Scheme, corev1.EventSource{Component: "volctl-migrator"}),
		queue: make(chan string, 1024), queued: map[string]bool{}, lastWarn: map[string]string{}}
	enq := func(o any) {
		if k, err := cache.MetaNamespaceKeyFunc(o); err == nil {
			m.enqueue(k)
		}
	}
	_, _ = pvcInf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{AddFunc: enq, UpdateFunc: func(_, n any) { enq(n) }})
	f.Start(nil)
	f.WaitForCacheSync(nil)
	return m
}

func (m *migrator) enqueue(k string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.queued[k] {
		m.queued[k] = true
		m.queue <- k
	}
}

// fenced: ControllerPublish must refuse this volume (its PVC is mid-migration).
func (m *migrator) fenced(volID string) (bool, string) {
	pvc := m.pvcFor(volID)
	if pvc == nil {
		return false, ""
	}
	switch p := pvc.Annotations[annPhase]; p {
	case phaseFenced, phaseSwitch:
		return true, fmt.Sprintf("%s/%s is moving to %s (%s)", pvc.Namespace, pvc.Name, pvc.Annotations[annTo], p)
	}
	return false, ""
}

func (m *migrator) pvcFor(volID string) *corev1.PersistentVolumeClaim {
	objs, _ := m.pvIndex.ByIndex("handle", volID)
	for _, o := range objs {
		pv := o.(*corev1.PersistentVolume)
		if ref := pv.Spec.ClaimRef; ref != nil {
			if pvc, err := m.pvcs.PersistentVolumeClaims(ref.Namespace).Get(ref.Name); err == nil {
				return pvc
			}
		}
	}
	return nil
}

func (m *migrator) run(ctx context.Context) {
	go func() { // periodic resync of migrating/annotated PVCs and the rollback-copy sweep
		for {
			time.Sleep(time.Minute)
			if all, err := m.pvcs.List(everything()); err == nil {
				for _, p := range all {
					if p.Annotations[annPool] != "" || p.Annotations[annPhase] != "" {
						m.enqueue(p.Namespace + "/" + p.Name)
					}
				}
			}
		}
	}()
	go func() {
		for {
			m.sweep(ctx)
			m.c.sweepScratch(ctx)
			time.Sleep(10 * time.Minute)
		}
	}()
	for k := range m.queue { // one at a time: migrations share links and pools
		m.mu.Lock()
		delete(m.queued, k)
		m.mu.Unlock()
		if err := m.reconcile(ctx, k); err != nil {
			log.Printf("migrator %s: %v", k, err)
		}
	}
}

func (m *migrator) patch(pvc *corev1.PersistentVolumeClaim, ann map[string]*string) error {
	b, _ := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": ann}})
	_, err := m.kc.cs.CoreV1().PersistentVolumeClaims(pvc.Namespace).Patch(context.Background(), pvc.Name,
		types.MergePatchType, b, metav1.PatchOptions{})
	return err
}

func sp(s string) *string { return &s }

func (m *migrator) warn(pvc *corev1.PersistentVolumeClaim, reason, msg string) {
	k := pvc.Namespace + "/" + pvc.Name
	if m.lastWarn[k] == msg {
		return
	}
	m.lastWarn[k] = msg
	m.rec.Event(pvc, corev1.EventTypeWarning, reason, msg)
	_ = m.patch(pvc, map[string]*string{annError: sp(msg)})
}

func (m *migrator) reconcile(ctx context.Context, key string) error {
	ns, name, _ := cache.SplitMetaNamespaceKey(key)
	pvc, err := m.pvcs.PersistentVolumeClaims(ns).Get(name)
	if err != nil || pvc.Spec.VolumeName == "" {
		return nil
	}
	pv, err := m.pvs.Get(pvc.Spec.VolumeName)
	if err != nil || pv.Spec.CSI == nil || pv.Spec.CSI.Driver != driverName {
		return nil
	}
	id := pv.Spec.CSI.VolumeHandle
	a := pvc.Annotations
	// During handover both copies may be retired. Discover them before requiring a live copy.
	if a[annPhase] == phaseSwitch {
		return m.switchOver(ctx, pvc, pv, id, a[annSnap])
	}
	unlock := m.c.mu.lock(id)
	l, _, err := m.c.locate(ctx, id)
	unlock()
	if err != nil {
		return err
	}
	if l == nil {
		return fmt.Errorf("%s has no live copy", id)
	}
	cur := l.b.name + "@" + l.b.node
	if a[annCurrent] != cur && a[annPhase] == "" {
		_ = m.patch(pvc, map[string]*string{annCurrent: sp(cur)})
	}
	want := a[annPool]
	switch a[annPhase] {
	case "":
		if want == "" || want == cur || want == l.b.name {
			if m.holding(ctx, pvc) { // left by an interrupted run
				_ = m.release(ctx, pvc)
			}
			if a[annError] != "" {
				_ = m.patch(pvc, map[string]*string{annError: nil})
			}
			return nil
		}
		destination := m.c.migrationBackend(want)
		if destination == nil {
			m.warn(pvc, "UnknownPool", fmt.Sprintf("pool %q does not exist (have %s)", want, strings.Join(m.c.order, ", ")))
			return nil
		}
		if l.v.Backend == "ceph" {
			m.warn(pvc, "UnsupportedPoolMove", "Ceph volumes follow the workload on the same pool; pool migration streams are ZFS-only")
			return nil
		}
		snap := "mig-" + time.Now().UTC().Format("20060102150405")
		m.rec.Eventf(pvc, corev1.EventTypeNormal, "MigrationStarted", "moving %s from %s to %s; copying while the workload runs", id, cur, want)
		if err := m.patch(pvc, map[string]*string{annPhase: sp(phaseCopying), annFrom: sp(cur), annTo: sp(want), annSnap: sp(snap),
			annStarted: sp(time.Now().UTC().Format(time.RFC3339)), annError: nil}); err != nil {
			return err
		}
		m.enqueue(key)
		return nil
	case phaseCopying:
		to := a[annTo]
		if want != to { // annotation removed or changed before the switch: cancel
			_, _ = l.b.run("unsnap", id, a[annSnap]+"-1")
			m.rec.Eventf(pvc, corev1.EventTypeNormal, "MigrationCancelled", "move of %s to %s cancelled; it stays on %s", id, to, cur)
			return m.patch(pvc, map[string]*string{annPhase: nil, annFrom: nil, annTo: nil, annSnap: nil, annStarted: nil})
		}
		return m.copying(ctx, key, pvc, id, l.b, m.c.migrationBackend(to), a[annSnap])
	case phaseFenced:
		return m.fence(ctx, key, pvc, pv, id, l.b)
	}
	return nil
}

func (m *migrator) fail(pvc *corev1.PersistentVolumeClaim, phase string, err error) error {
	m.warn(pvc, "MigrationFailed", fmt.Sprintf("%s: %v (will retry)", phase, err))
	return err
}

func (m *migrator) copying(ctx context.Context, key string, pvc *corev1.PersistentVolumeClaim, id string, src, dst *volctl, snap string) error {
	if dst == nil {
		return m.fail(pvc, phaseCopying, fmt.Errorf("unknown pool %s", pvc.Annotations[annTo]))
	}
	sv, err := find(src, id)
	if err != nil || sv == nil {
		return m.fail(pvc, phaseCopying, fmt.Errorf("source copy missing: %v", err))
	}
	if sv.Environment != "" {
		if _, err := dst.run("check-environment", sv.Environment); err != nil {
			return m.fail(pvc, phaseCopying, fmt.Errorf("destination environment: %w", err))
		}
	}
	srcSnaps, err := snapsOf(src, id)
	if err != nil {
		return m.fail(pvc, phaseCopying, err)
	}
	if !contains(srcSnaps, snap+"-1") {
		if _, err := src.run("snapshot", id, snap+"-1"); err != nil {
			return m.fail(pvc, phaseCopying, err)
		}
	}
	base, err := commonBase(src, dst, id, srcSnaps)
	if err != nil {
		return m.fail(pvc, phaseCopying, err)
	}
	if base != snap+"-1" {
		n, err := m.transfer(ctx, src, dst, id, base, snap+"-1", sv.Environment, false)
		if err != nil {
			return m.fail(pvc, phaseCopying, err)
		}
		m.rec.Eventf(pvc, corev1.EventTypeNormal, "MigrationCopied", "pre-copy to %s done (%s%s); stopping pods using the volume",
			dst.name, human(n), map[bool]string{true: ", incremental from @" + base, false: ""}[base != ""])
	}
	if err := checkReceived(dst, id, sv.Environment); err != nil {
		return m.fail(pvc, phaseCopying, err)
	}
	if err := m.patch(pvc, map[string]*string{annPhase: sp(phaseFenced), annError: nil}); err != nil {
		return err
	}
	m.enqueue(key)
	return nil
}

func (m *migrator) fence(ctx context.Context, key string, pvc *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume, id string, src *volctl) error {
	if sv, err := find(src, id); err != nil || sv == nil {
		return m.fail(pvc, phaseFenced, fmt.Errorf("source copy missing: %v", err))
	} else if err := checkReceived(m.c.migrationBackend(pvc.Annotations[annTo]), id, sv.Environment); err != nil {
		return m.fail(pvc, phaseFenced, err)
	}
	if err := m.hold(ctx, pvc); err != nil {
		return m.fail(pvc, phaseFenced, err)
	}
	time.Sleep(5 * time.Second) // the admission policy sees the hold through an informer
	deadline := time.Now().Add(detachTimeout)
	for {
		pods, err := m.kc.cs.CoreV1().Pods(pvc.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			return err
		}
		for _, p := range pods.Items {
			// any pod placed on a node keeps the volume attached there; gated ones have no node
			if p.DeletionTimestamp != nil || p.Spec.NodeName == "" || !usesClaim(&p, pvc.Name) ||
				p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
				continue
			}
			m.rec.Eventf(pvc, corev1.EventTypeNormal, "MigrationStopping", "deleting pod %s so %s detaches (its replacement waits)", p.Name, id)
			_ = m.kc.cs.CoreV1().Pods(pvc.Namespace).Delete(ctx, p.Name, metav1.DeleteOptions{})
		}
		v, err := find(src, id)
		vas, _ := m.kc.cs.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{})
		va := false
		if vas != nil {
			for _, x := range vas.Items {
				if x.Spec.Source.PersistentVolumeName != nil && *x.Spec.Source.PersistentVolumeName == pv.Name && x.Status.Attached {
					va = true
				}
			}
		}
		if err == nil && v != nil && v.Host == "" && !va {
			break
		}
		if time.Now().After(deadline) {
			m.rec.Eventf(pvc, corev1.EventTypeWarning, "MigrationAborted", "%s did not detach within %s; unfenced, still on %s", id, detachTimeout, src.name)
			_ = m.release(ctx, pvc)
			return m.patch(pvc, map[string]*string{annPhase: nil, annFrom: nil, annTo: nil, annSnap: nil, annStarted: nil,
				annError: sp("volume did not detach; migration aborted")})
		}
		time.Sleep(3 * time.Second)
	}
	if err := m.patch(pvc, map[string]*string{annPhase: sp(phaseSwitch)}); err != nil {
		return err
	}
	m.enqueue(key)
	return nil
}

func (m *migrator) switchOver(ctx context.Context, pvc *corev1.PersistentVolumeClaim, pv *corev1.PersistentVolume, id, snap string) error {
	to := pvc.Annotations[annTo]
	dst := m.c.migrationBackend(to)
	if dst == nil {
		return m.fail(pvc, phaseSwitch, fmt.Errorf("unknown pool %s", to))
	}
	src := m.c.migrationBackend(pvc.Annotations[annFrom])
	if src == nil || src == dst {
		return m.fail(pvc, phaseSwitch, fmt.Errorf("invalid migration source %q", pvc.Annotations[annFrom]))
	}
	sv, err := find(src, id)
	if err != nil {
		return m.fail(pvc, phaseSwitch, err)
	}
	if sv == nil {
		return m.fail(pvc, phaseSwitch, fmt.Errorf("missing source %s", id))
	}
	dv, err := find(dst, id)
	if err != nil || dv == nil || dv.Environment != sv.Environment {
		return m.fail(pvc, phaseSwitch, fmt.Errorf("destination copy missing or wrong environment: %v", err))
	}
	ss, err := snapsOf(src, id)
	if err != nil {
		return m.fail(pvc, phaseSwitch, err)
	}
	ds, err := snapsOf(dst, id)
	if err != nil {
		return m.fail(pvc, phaseSwitch, err)
	}
	var n int64
	final := snap + "-2"
	if sv.State != stateMigrated {
		if !contains(ss, snap+"-1") || !contains(ds, snap+"-1") {
			return m.fail(pvc, phaseSwitch, fmt.Errorf("missing migration base for %s", id))
		}
		if dv.State != stateMigrated {
			return m.fail(pvc, phaseSwitch, fmt.Errorf("both copies live for %s", id))
		}
		if !contains(ss, final) {
			if _, err := src.run("snapshot", id, final); err != nil {
				return m.fail(pvc, phaseSwitch, err)
			}
		}
		if !contains(ds, final) {
			if n, err = m.transfer(ctx, src, dst, id, snap+"-1", final, sv.Environment, true); err != nil {
				return m.fail(pvc, phaseSwitch, err)
			}
		}
	} else if !contains(ss, final) || !contains(ds, final) {
		return m.fail(pvc, phaseSwitch, fmt.Errorf("missing final snapshot for %s", id))
	}
	if dv.State == stateMigrated {
		if err := checkReceived(dst, id, sv.Environment); err != nil {
			return m.fail(pvc, phaseSwitch, err)
		}
		if sv.State != stateMigrated {
			if _, err := src.run("retire", id, dst.name+"@"+dst.node); err != nil {
				return m.fail(pvc, phaseSwitch, err)
			}
		}
		if _, err := dst.run("adopt", id); err != nil {
			return m.fail(pvc, phaseSwitch, err)
		}
	}
	for _, b := range []*volctl{src, dst} { // keep @snap-2 as the base for a later move back
		ss, _ := snapsOf(b, id)
		for _, s := range ss {
			if strings.HasPrefix(s, "mig-") && s != snap+"-2" {
				_, _ = b.run("unsnap", id, s)
			}
		}
	}
	started, _ := time.Parse(time.RFC3339, pvc.Annotations[annStarted])
	summary := fmt.Sprintf("%s@%s -> %s@%s at %s (final %s, %s total)", src.name, src.node, dst.name, dst.node,
		time.Now().UTC().Format(time.RFC3339), human(n), time.Since(started).Round(time.Second))
	if err := m.patch(pvc, map[string]*string{annPhase: nil, annFrom: nil, annTo: nil, annSnap: nil, annStarted: nil,
		annCurrent: sp(dst.name + "@" + dst.node), annLast: sp(summary), annError: nil}); err != nil {
		return err
	}
	if err := m.release(ctx, pvc); err != nil {
		m.warn(pvc, "MigrationRelease", fmt.Sprintf("could not release held pods: %v (retrying)", err))
	}
	m.rec.Eventf(pvc, corev1.EventTypeNormal, "MigrationComplete", "%s is live on %s; the copy on %s is kept as a rollback", id, dst.name, src.name)
	// nudge the attacher: pods waiting for this volume retry now, not at their backoff
	if vas, err := m.kc.cs.StorageV1().VolumeAttachments().List(ctx, metav1.ListOptions{}); err == nil {
		for _, x := range vas.Items {
			if x.Spec.Source.PersistentVolumeName != nil && *x.Spec.Source.PersistentVolumeName == pv.Name {
				b, _ := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": map[string]string{
					annPrefix + "retry": time.Now().UTC().Format(time.RFC3339Nano)}}})
				_, _ = m.kc.cs.StorageV1().VolumeAttachments().Patch(ctx, x.Name, types.MergePatchType, b, metav1.PatchOptions{})
			}
		}
	}
	return nil
}

func checkReceived(dst *volctl, id, environment string) error {
	if environment == "" {
		return nil
	}
	if dst == nil {
		return fmt.Errorf("destination pool is unavailable")
	}
	if _, err := dst.run("check-received", id, environment); err != nil {
		return fmt.Errorf("destination encryption check: %w", err)
	}
	return nil
}

// transfer streams src's VOL@to (incremental from @from if set) into dst's copy.
func (m *migrator) transfer(ctx context.Context, src, dst *volctl, id, from, to, environment string, props bool) (int64, error) {
	tb := make([]byte, 32)
	_, _ = rand.Read(tb)
	tok := hex.EncodeToString(tb)
	ops := src.ops
	rn, err := ops.create(ctx, dst.node, dst.name, environmentArgs([]string{"recv", id}, environment), &stream{Mode: "recv", Token: tok})
	if err != nil {
		return 0, err
	}
	defer ops.remove(rn)
	wctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	r, err := ops.wait(wctx, rn, phaseRunning)
	cancel()
	if err != nil || r.Phase == phaseFailed {
		return 0, fmt.Errorf("receiver on %s: %v %s", dst.node, err, r.Error)
	}
	args := []string{"send", id, to}
	if from != "" {
		args = append(args, "--from", from)
	}
	if props {
		args = append(args, "--props")
	}
	sn, err := ops.create(ctx, src.node, src.name, environmentArgs(args, environment), &stream{Mode: "send", Peer: dst.target + ":" + streamPort, Token: tok})
	if err != nil {
		return 0, err
	}
	defer ops.remove(sn)
	sr, err := ops.wait(ctx, sn)
	if err != nil {
		return 0, err
	}
	rr, err := ops.wait(ctx, rn)
	if err != nil {
		return 0, err
	}
	if sr.Phase != phaseDone || rr.Phase != phaseDone {
		return 0, fmt.Errorf("transfer %s %s->%s failed: send: %s; recv: %s", id, src.name, dst.name, sr.Error, rr.Error)
	}
	return rr.Bytes, nil
}

// sweep deletes rollback copies older than their PVC's keep-source (default 7 days).
func (m *migrator) sweep(ctx context.Context) {
	_, migrated, _ := m.c.scan(ctx, "")
	for _, o := range migrated {
		keep := defaultKeep
		pvc := m.pvcFor(o.v.ID)
		if pvc != nil {
			if pvc.Annotations[annPhase] != "" {
				continue
			}
			if d, err := time.ParseDuration(pvc.Annotations[annKeep]); err == nil {
				keep = d
			}
		}
		out, err := o.b.run("show", o.v.ID)
		if err != nil {
			continue
		}
		var at int64
		for _, line := range strings.Split(out, "\n") {
			if f := strings.Fields(line); len(f) == 2 && f[0] == "volctl:migrated" {
				fmt.Sscan(f[1], &at)
			}
		}
		if at == 0 || time.Since(time.Unix(at, 0)) < keep {
			continue
		}
		unlock := m.c.mu.lock(o.v.ID)
		_, err = o.b.run("delete", o.v.ID)
		unlock()
		log.Printf("sweep: deleted rollback copy of %s on %s (migrated %s ago): %v", o.v.ID, o.b.name, time.Since(time.Unix(at, 0)).Round(time.Minute), err)
		if pvc != nil && err == nil {
			m.rec.Eventf(pvc, corev1.EventTypeNormal, "RollbackCopyDeleted", "deleted the copy of %s on %s after %s", o.v.ID, o.b.name, keep)
		}
	}
}

// --- helpers ----------------------------------------------------------------------------------

// A qualified pool@node identifies a ZFS pool on a particular host.
func (c *controller) migrationBackend(target string) *volctl {
	pool, node, qualified := strings.Cut(target, "@")
	if qualified {
		return c.servers[pool][node]
	}
	return c.backends[pool]
}

func snapsOf(b *volctl, id string) ([]string, error) {
	v, err := find(b, id)
	if err != nil || v == nil {
		return nil, err
	}
	out, err := b.run("snaps", id)
	if err != nil {
		return nil, err
	}
	return strings.Fields(out), nil
}

// commonBase: newest snapshot of src that dst's copy also has ("" = full send). A dst copy
// without one cannot be received into: refuse rather than overwrite something unrelated.
func commonBase(src, dst *volctl, id string, srcSnaps []string) (string, error) {
	dv, err := find(dst, id)
	if err != nil {
		return "", err
	}
	if dv == nil {
		return "", nil
	}
	if dv.State != stateMigrated {
		return "", fmt.Errorf("%s already has a live %s", dst.name, id)
	}
	ds, err := snapsOf(dst, id)
	if err != nil {
		return "", err
	}
	for i := len(srcSnaps) - 1; i >= 0; i-- {
		if contains(ds, srcSnaps[i]) {
			return srcSnaps[i], nil
		}
	}
	return "", fmt.Errorf("%s's copy on %s shares no snapshot with %s; delete it there (volctl delete %s)", id, dst.name, src.name, id)
}

func find(b *volctl, id string) (*vol, error) {
	vs, _, err := b.listContext(context.Background(), volumeQuery{id: id})
	if err != nil {
		return nil, err
	}
	for i := range vs {
		if vs[i].ID == id {
			return &vs[i], nil
		}
	}
	return nil, nil
}

func contains(ss []string, s string) bool {
	for _, x := range ss {
		if x == s {
			return true
		}
	}
	return false
}

func usesClaim(p *corev1.Pod, claim string) bool {
	for _, v := range p.Spec.Volumes {
		if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == claim {
			return true
		}
	}
	return false
}

// attached: the pod got past volume setup (some container started or is running).

func human(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1f GiB", float64(n)/(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MiB", float64(n)/(1<<20))
	}
	return fmt.Sprintf("%d KiB", n>>10)
}
