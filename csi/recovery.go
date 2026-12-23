package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Use the same flock as volctl. Never wait on another agent operation while
// holding it: those commands also need the lock.
func (a *agent) lockHost() (*os.File, error) {
	path := a.lockPath
	if path == "" {
		path = "/var/lock/volctl.lock"
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("host storage busy: %w", err)
	}
	return f, nil
}

func (s *incusService) checkStage(r incusRequest, b incusBackend) error {
	if b.host != s.agent.host || r.AttachmentUID == "" {
		return fmt.Errorf("missing local Ceph attachment generation for %s", r.Volume)
	}
	data, err := os.ReadFile(filepath.Join(s.agent.attachmentDir, s.agent.owner, b.pool, r.Volume))
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(data)) != r.AttachmentUID+" "+s.node.hostnqn {
		return fmt.Errorf("obsolete attachment for %s", r.Volume)
	}
	return nil
}

// A guest can disappear without its kubelet ever calling NodeUnstage. A
// failed instance query is not evidence of deletion: use a successful list.
func (s *incusService) retireLocal(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "incus", "list", "--project", s.project, "--format=json").Output()
	if err != nil {
		return fmt.Errorf("list Incus devices: %w", err)
	}
	var guests []struct {
		Name, Status string
		Devices      map[string]map[string]string
	}
	if err := json.Unmarshal(out, &guests); err != nil {
		return err
	}
	if guests == nil {
		return errors.New("missing Incus instance list")
	}
	o := s.attachmentOps()
	for guest := range s.guests {
		r := incusRequest{Volume: id, Guest: guest}
		for _, g := range guests {
			if g.Name != guest {
				continue
			}
			source, err := lookupVolumeDevice(g.Devices, r, s.guestRoot)
			if err != nil {
				return err
			}
			if source == "" {
				continue
			}
			if source != s.view(r) || g.Status != "Stopped" {
				return fmt.Errorf("%s still used by guest %s (%s)", id, guest, g.Status)
			}
			if err := o.device(ctx, "config", "device", "remove", guest, "volctl-"+id); err != nil {
				return err
			}
		}
		for _, path := range []string{s.view(r), filepath.Join(s.root, id)} {
			mounted, err := o.mounted(path)
			if err != nil {
				return err
			}
			if mounted {
				if err := o.unmount(path); err != nil {
					return fmt.Errorf("unmount %s: %w", path, err)
				}
			}
		}
	}
	if q := nqnPrefix + id; o.connected(q) {
		return o.disconnect(q)
	}
	return nil
}

// Before UID records existed, a host mount could survive removal of both
// its guest and its volume. Preserve every volume Kubernetes still knows.
func (a *agent) persistentVolumes(ctx context.Context) (map[string]bool, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	pvs, err := a.dc.Resource(corev1.SchemeGroupVersion.WithResource("persistentvolumes")).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	keep := map[string]bool{}
	for _, pv := range pvs.Items {
		id, _, err := unstructured.NestedString(pv.Object, "spec", "csi", "volumeHandle")
		if err != nil {
			return nil, err
		}
		keep[id] = true
	}
	return keep, nil
}

func (a *agent) reconcileLegacy(ctx context.Context) error {
	s := a.incus
	files, err := os.ReadDir(s.root)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	candidates := map[string]string{}
	for _, file := range files {
		if incusVolumeID.MatchString(file.Name()) {
			candidates[file.Name()] = ""
		}
	}
	maps, err := a.mappings()
	if err != nil {
		return err
	}
	for _, m := range maps {
		for _, b := range s.backends {
			if m.pool == b.pool && b.host == a.host {
				candidates[m.id] = m.pool
			}
		}
	}
	if len(candidates) == 0 {
		return nil
	}
	keep, err := a.persistentVolumes(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for id, pool := range candidates {
		if keep[id] {
			continue
		}
		if err := a.recoverLegacy(ctx, id, pool); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

func (a *agent) recoverLegacy(ctx context.Context, id, pool string) error {
	s := a.incus
	s.mu.Lock()
	defer s.mu.Unlock()
	check := func() (string, error) {
		keep, err := a.persistentVolumes(ctx)
		if err != nil || keep[id] {
			return "skip", err
		}
		records, err := filepath.Glob(filepath.Join(a.attachmentDir, a.owner, "*", id))
		if err != nil || len(records) != 0 {
			return "skip", err
		}
		return "run", s.retireLocal(ctx, id)
	}
	if pool != "" {
		_, err := runLocked(a.hostCommand(ctx, pool, "csi-retire-legacy", id), "legacy", check)
		return err
	}
	f, err := a.lockHost()
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = check()
	return err
}
