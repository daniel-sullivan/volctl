package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Use the same flock as volctl. Never wait on another agent operation while
// holding it: those commands also need the lock.
func (a *agent) lockVolume(id string) (func(), error) {
	if !incusVolumeID.MatchString(id) {
		return nil, fmt.Errorf("invalid volume id")
	}
	path := a.lockPath
	if path == "" {
		path = "/var/lock/volctl.lock"
	}
	// Share the maintenance barrier; the exclusive lock is keyed by the
	// host-global NQN, never by pool or project.
	gate, err := tryLock(path, syscall.LOCK_SH)
	if err != nil {
		return nil, err
	}
	volume, err := tryLock(path+"."+id, syscall.LOCK_EX)
	if err != nil {
		gate.Close()
		return nil, err
	}
	return func() { volume.Close(); gate.Close() }, nil
}

// Concurrent list --id calls briefly hold the exclusive volume lock.
// Retry both locks together so a waiting stage releases the maintenance gate.
func (a *agent) lockForStage(ctx context.Context, id string) (func(), error) {
	deadline := time.Now().Add(2 * time.Second)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		release, err := a.lockVolume(id)
		if !errors.Is(err, syscall.EWOULDBLOCK) || !time.Now().Before(deadline) {
			return release, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func tryLock(path string, mode int) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), mode|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("host storage busy: %w", err)
	}
	return f, nil
}

func (s *incusService) checkStage(r incusRequest, b incusBackend) error {
	data, err := os.ReadFile(filepath.Join(s.agent.attachmentDir, s.agent.owner, b.pool, r.Volume))
	// Only an unrecorded, pre-upgrade export may accept a legacy context.
	if os.IsNotExist(err) && r.AttachmentUID == "" {
		return nil
	}
	if err != nil {
		return err
	}
	fields := strings.Fields(string(data))
	if b.host != s.agent.host || len(fields) != 3 || fields[0] != r.AttachmentUID || fields[1] != s.node.hostnqn {
		return fmt.Errorf("obsolete attachment for %s", r.Volume)
	}
	return nil
}

// Query just the owning instance. An unavailable cluster member must not
// disappear from the evidence as it can in an aggregate Incus list.
func (s *incusService) guestUnused(ctx context.Context, r incusRequest) error {
	socket := s.socket
	if socket == "" {
		socket = "/var/lib/incus/unix.socket"
	}
	client := http.Client{Timeout: probeTimeout, Transport: &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", socket)
	}}}
	req, err := http.NewRequestWithContext(ctx, "GET", "http://unix/1.0/instances/"+url.PathEscape(r.Guest)+"?project="+url.QueryEscape(s.project), nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var response struct {
		Type      string
		ErrorCode int `json:"error_code"`
		Metadata  struct {
			Name, Status string
			Devices      map[string]map[string]string `json:"expanded_devices"`
		}
	}
	if err := json.NewDecoder(resp.Body).Decode(&response); err != nil {
		return err
	}
	if resp.StatusCode == 404 && response.Type == "error" && response.ErrorCode == 404 {
		return nil
	}
	g := response.Metadata
	if resp.StatusCode != 200 || response.Type != "sync" || g.Name != r.Guest || g.Devices == nil || g.Status == "" || g.Status == "Error" {
		return fmt.Errorf("cannot confirm devices on guest %s", r.Guest)
	}
	for name, d := range g.Devices {
		if name == "volctl-"+r.Volume || d["source"] == s.view(r) || d["source"] == filepath.Join(s.root, r.Volume) {
			return fmt.Errorf("%s still configured on guest %s (%s)", r.Volume, r.Guest, g.Status)
		}
	}
	return nil
}

// O_EXCL checks all mount namespaces, including those retained by a guest.
// Hold the claim through disconnect to prevent a concurrent mount.
func exclusiveNVMe(q string) (*os.File, error) {
	dev := blockDevice(q)
	if dev == "" {
		return nil, fmt.Errorf("cannot identify block device for %s", q)
	}
	return os.OpenFile(dev, os.O_RDONLY|os.O_EXCL, 0)
}

func (s *incusService) retireLocal(ctx context.Context, id string, verify func() error) error {
	if len(s.guests) != 1 {
		return fmt.Errorf("ambiguous guest for %s", id)
	}
	var guest string
	for guest = range s.guests {
	}
	r := incusRequest{Volume: id, Guest: guest}
	check := func() error {
		if err := verify(); err != nil {
			return err
		}
		return s.guestUnused(ctx, r)
	}
	o := s.attachmentOps()
	for _, path := range []string{s.view(r), filepath.Join(s.root, id)} {
		mounted, err := o.mounted(path)
		if err != nil {
			return err
		}
		if mounted {
			if err := check(); err != nil {
				return err
			}
			if err := o.unmount(path); err != nil {
				return fmt.Errorf("unmount %s: %w", path, err)
			}
		}
	}
	if q := nqnPrefix + id; o.connected(q) {
		if err := check(); err != nil {
			return err
		}
		claim, err := o.exclusive(q)
		if err != nil {
			return fmt.Errorf("cannot claim %s exclusively: %w", q, err)
		}
		defer claim.Close()
		if err := o.disconnect(q); err != nil {
			return err
		}
	}
	return check()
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
	if pvs.GetContinue() != "" {
		return nil, errors.New("incomplete PV inventory")
	}
	vas, err := a.dc.Resource(storagev1.SchemeGroupVersion.WithResource("volumeattachments")).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	if vas.GetContinue() != "" {
		return nil, errors.New("incomplete VA inventory")
	}
	pvNames := map[string]bool{}
	keep := map[string]bool{}
	for _, pv := range pvs.Items {
		id, _, err := unstructured.NestedString(pv.Object, "spec", "csi", "volumeHandle")
		if err != nil {
			return nil, err
		}
		pvNames[pv.GetName()] = true
		keep[id] = true
	}
	for _, va := range vas.Items {
		driver, _, _ := unstructured.NestedString(va.Object, "spec", "attacher")
		if driver != driverName {
			continue
		}
		pv, _, _ := unstructured.NestedString(va.Object, "spec", "source", "persistentVolumeName")
		if !pvNames[pv] {
			return nil, fmt.Errorf("attachment %s has no PV %s", va.GetName(), pv)
		}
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
	defer s.mu.lock(id)()
	check := func() (string, error) {
		keep, err := a.persistentVolumes(ctx)
		if err != nil || keep[id] {
			return "skip", err
		}
		records, err := filepath.Glob(filepath.Join(a.attachmentDir, a.owner, "*", id))
		if err != nil || len(records) != 0 {
			return "skip", err
		}
		return "run", s.retireLocal(ctx, id, func() error {
			keep, err := a.persistentVolumes(ctx)
			if err != nil {
				return err
			}
			if keep[id] {
				return fmt.Errorf("PV for %s exists", id)
			}
			return nil
		})
	}
	if pool != "" {
		_, err := runLocked(a.hostCommand(ctx, pool, "csi-retire-legacy", id), "legacy", check)
		return err
	}
	release, err := a.lockVolume(id)
	if err != nil {
		return err
	}
	defer release()
	_, err = check()
	return err
}
