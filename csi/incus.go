package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"time"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	mount "k8s.io/mount-utils"
)

type incusRequest struct{ Volume, Pool, ServingHost, Traddr, Guest, FSType, AttachmentUID string }
type incusBackend struct {
	pool, host, target string
	ceph               bool
}
type incusService struct {
	socket                                        string
	environment, project, root, guestRoot, expose string
	guests                                        map[string]bool
	backends                                      []incusBackend
	ops                                           *opClient
	node                                          *node
	mu                                            keyedLocks
	devices                                       keyedLocks // Incus device add/remove rewrites the guest config
	testOps                                       *attachmentOps
	agent                                         *agent
}

var incusGuestName = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9-]*$")
var incusVolumeID = regexp.MustCompile("^vol-[0-9a-f]+$")

func (b incusBackend) matches(r incusRequest) bool {
	return (r.Pool == "" || r.Pool == b.pool) && (r.ServingHost == "" || r.ServingHost == b.host) && (r.Traddr == "" || r.Traddr == b.target)
}

func (s *incusService) validate(r incusRequest) error {
	if !incusVolumeID.MatchString(r.Volume) || !incusGuestName.MatchString(r.Guest) || !s.guests[r.Guest] {
		return fmt.Errorf("invalid volume or guest")
	}
	if r.Pool != "" {
		matches := 0
		for _, b := range s.backends {
			if b.matches(r) {
				matches++
			}
		}
		if matches != 1 {
			return fmt.Errorf("unknown or ambiguous backend %s@%s", r.Pool, r.ServingHost)
		}
	}
	if r.FSType != "" && r.FSType != "ext4" {
		return fmt.Errorf("unsupported filesystem %q", r.FSType)
	}
	return nil
}
func (s *incusService) volumePool(ctx context.Context, r incusRequest) (incusBackend, error) {
	var found incusBackend
	for _, b := range s.backends {
		if !b.matches(r) {
			continue
		}
		out, err := s.ops.run(ctx, b.host, b.pool, "list", "--id", r.Volume, "--json")
		if err != nil {
			return incusBackend{}, fmt.Errorf("list pool: %w", err)
		}
		var volumes []vol
		if err := json.Unmarshal([]byte(out), &volumes); err != nil {
			return incusBackend{}, fmt.Errorf("parse pool volumes: %w", err)
		}
		for _, v := range volumes {
			if v.ID == r.Volume && v.Environment == s.environment && v.Host == s.node.hostnqn && (v.State == "in-use" || v.State == "in-use?") {
				if found.pool != "" {
					return incusBackend{}, fmt.Errorf("ambiguous attachment for %s", r.Volume)
				}
				found = b
				found.ceph = v.Backend == "ceph"
			}
		}
	}
	if found.pool != "" {
		return found, nil
	}
	return incusBackend{}, fmt.Errorf("volume not found in pool")
}

// Legacy CSI unpublish has no pool. Query exact scoped metadata; the
// probe classifies Ceph without reading or parsing any Ceph credential.
func (s *incusService) detachPool(ctx context.Context, r incusRequest) (incusRequest, error) {
	var match incusBackend
	for _, backend := range s.backends {
		if !backend.matches(r) {
			continue
		}
		pool := backend.pool
		out, err := s.ops.run(ctx, backend.host, pool, "locate-zfs-attachment", r.Volume, s.node.hostnqn)
		if err != nil {
			return r, fmt.Errorf("look up legacy attachment in pool %q: %w", pool, err)
		}
		switch strings.TrimSpace(string(out)) {
		case "ceph":
			out, err := s.ops.run(ctx, backend.host, pool, "list", "--id", r.Volume, "--json")
			if err != nil {
				return r, fmt.Errorf("list Ceph pool %q: %w", pool, err)
			}
			var volumes []vol
			if err := json.Unmarshal([]byte(out), &volumes); err != nil {
				return r, err
			}
			for _, v := range volumes {
				if v.ID == r.Volume && v.Environment == s.environment && v.Host == s.node.hostnqn && (v.State == "in-use" || v.State == "in-use?") {
					if match.pool != "" {
						return r, fmt.Errorf("ambiguous attachment for %s", r.Volume)
					}
					match = backend
				}
			}
		case "missing":
		case "attached":
			if match.pool != "" {
				return r, fmt.Errorf("ambiguous legacy ZFS attachment for %s", r.Volume)
			}
			match = backend
		default:
			return r, fmt.Errorf("unexpected attachment lookup response for pool %q", pool)
		}
	}
	if match.pool == "" {
		return r, fmt.Errorf("no unique attachment pool for legacy volume %s", r.Volume)
	}
	r.Pool, r.ServingHost, r.Traddr = match.pool, match.host, match.target
	return r, nil
}
func (s *incusService) checkConnection(ctx context.Context, r incusRequest) error {
	d := subsystemDir(nqnPrefix + r.Volume)
	if d != "" {
		for _, b := range s.backends {
			if b.matches(r) && connectedTo(d, b.target) {
				r.Traddr = b.target
				break
			}
		}
		if r.Traddr == "" || !connectedTo(d, r.Traddr) {
			return fmt.Errorf("unrecognized connection for %s", r.Volume)
		}
	}
	r, err := s.detachPool(ctx, r)
	if err != nil {
		return err
	}
	_, err = s.volumePool(ctx, r)
	return err
}
func (s *incusService) command(ctx context.Context, args ...string) error {
	cmd := exec.CommandContext(ctx, "incus", append([]string{"--project", s.project}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("incus: %s: %w", strings.TrimSpace(string(out)), err)
	}
	return nil
}
func (s *incusService) instance(ctx context.Context, guest, suffix string, dst any) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "incus", "query", "/1.0/instances/"+guest+suffix+"?project="+s.project)
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return fmt.Errorf("query Incus instance: %s: %w", strings.TrimSpace(string(exitErr.Stderr)), err)
		}
		return fmt.Errorf("query Incus instance: %w", err)
	}
	if err := json.Unmarshal(out, dst); err != nil {
		return fmt.Errorf("parse Incus instance: %w", err)
	}
	return nil
}
func (s *incusService) deviceSource(ctx context.Context, r incusRequest) (string, error) {
	var instance struct{ Devices map[string]map[string]string }
	if err := s.instance(ctx, r.Guest, "", &instance); err != nil {
		return "", err
	}
	return lookupVolumeDevice(instance.Devices, r, s.guestRoot)
}
func lookupVolumeDevice(devices map[string]map[string]string, r incusRequest, guestRoot string) (string, error) {
	if devices == nil {
		return "", fmt.Errorf("missing Incus devices")
	}
	dev, ok := devices["volctl-"+r.Volume]
	if !ok {
		return "", nil
	}
	if dev["type"] != "disk" || dev["source"] == "" || dev["path"] != filepath.Join(guestRoot, r.Volume) || dev["shift"] != "false" {
		return "", fmt.Errorf("unexpected Incus volume device configuration")
	}
	return dev["source"], nil
}

type idMap struct{ base, count uint64 }

func parseIDMap(data []byte) (idMap, error) {
	fields := strings.Fields(string(data))
	if len(fields) != 3 {
		return idMap{}, fmt.Errorf("expected one contiguous mapping")
	}
	var values [3]uint64
	for i, f := range fields {
		v, err := strconv.ParseUint(f, 10, 32)
		if err != nil {
			return idMap{}, fmt.Errorf("invalid mapping: %w", err)
		}
		values[i] = v
	}
	if values[0] != 0 || values[1] == 0 || values[2] < 65536 || values[1]+values[2] > 4294967295 {
		return idMap{}, fmt.Errorf("unexpected guest mapping")
	}
	return idMap{values[1], values[2]}, nil
}
func (s *incusService) guestMaps(ctx context.Context, guest string) (idMap, idMap, error) {
	var state struct {
		PID    int
		Status string
	}
	if err := s.instance(ctx, guest, "/state", &state); err != nil {
		return idMap{}, idMap{}, err
	}
	if state.PID <= 0 || !strings.EqualFold(state.Status, "running") {
		return idMap{}, idMap{}, fmt.Errorf("guest is not running")
	}
	read := func(name string) (idMap, error) {
		data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(state.PID), name))
		if err != nil {
			return idMap{}, err
		}
		return parseIDMap(data)
	}
	uid, err := read("uid_map")
	if err != nil {
		return idMap{}, idMap{}, fmt.Errorf("guest uid map: %w", err)
	}
	gid, err := read("gid_map")
	if err != nil {
		return idMap{}, idMap{}, fmt.Errorf("guest gid map: %w", err)
	}
	return uid, gid, nil
}
func (s *incusService) view(r incusRequest) string {
	return filepath.Join(s.expose, r.Guest, "mounts", r.Volume)
}

// Rollback is ordered: disconnecting a device while either mount remains
// would invalidate a live filesystem.
func rollbackAttachment(view, backing, connected bool, unmountView, unmountBacking, disconnect func() error) error {
	if view {
		if err := unmountView(); err != nil {
			return fmt.Errorf("unmount view: %w", err)
		}
	}
	if backing {
		if err := unmountBacking(); err != nil {
			return fmt.Errorf("unmount backing: %w", err)
		}
	}
	if connected {
		if err := disconnect(); err != nil {
			return fmt.Errorf("disconnect: %w", err)
		}
	}
	return nil
}

// attachmentOps isolates the side effects of the attachment state machine.
type attachmentOps struct {
	pool         func(context.Context, incusRequest) (incusBackend, error)
	source       func(context.Context, incusRequest) (string, error)
	maps         func(context.Context, string) (idMap, idMap, error)
	mounted      func(string) (bool, error)
	prepare      func(string) error
	unmount      func(string) error
	connected    func(string) bool
	connect      func(string, string) (string, error)
	exclusive    func(string) (*os.File, error)
	disconnect   func(string) error
	cap          func(string, string) error
	mountBacking func(string, string, string) error
	mapView      func(context.Context, string, string, idMap, idMap) error
	device       func(context.Context, ...string) error
}

func (s *incusService) attachmentOps() attachmentOps {
	if s.testOps != nil {
		return *s.testOps
	}
	return attachmentOps{
		pool: s.volumePool, source: s.deviceSource, maps: s.guestMaps,
		mounted: func(p string) (bool, error) {
			v, e := s.node.m.IsMountPoint(p)
			if os.IsNotExist(e) {
				return false, nil
			}
			return v, e
		},
		prepare:   func(p string) error { return os.MkdirAll(p, 0750) },
		unmount:   func(p string) error { return mount.CleanupMountPoint(p, s.node.m, true) },
		connected: func(q string) bool { return subsystemDir(q) != "" }, connect: s.node.connect, exclusive: exclusiveNVMe, disconnect: s.node.disconnect, cap: capIO,
		mountBacking: func(dev, path, fs string) error {
			return s.node.m.FormatAndMount(dev, path, fs, []string{"nosuid", "nodev"})
		},
		mapView: func(ctx context.Context, backing, view string, uid, gid idMap) error {
			cmd := exec.CommandContext(ctx, "mount", "--bind", "--map-users", fmt.Sprintf("0:%d:%d", uid.base, uid.count), "--map-groups", fmt.Sprintf("0:%d:%d", gid.base, gid.count), backing, view)
			out, err := cmd.CombinedOutput()
			if err != nil {
				return fmt.Errorf("map volume: %s: %w", strings.TrimSpace(string(out)), err)
			}
			return nil
		}, device: s.command,
	}
}

func (s *incusService) changeDevice(ctx context.Context, o attachmentOps, r incusRequest, action string, options ...string) error {
	defer s.devices.lock(r.Guest)()
	return o.device(ctx, append([]string{"config", "device", action, r.Guest, "volctl-" + r.Volume}, options...)...)
}

// reconcileDevice removes only our stale device; an unknown source fails closed.
func (s *incusService) reconcileDevice(ctx context.Context, r incusRequest, o attachmentOps) (bool, error) {
	source, err := o.source(ctx, r)
	if err != nil {
		return false, err
	}
	if source == "" {
		return false, nil
	}
	view := s.view(r)
	if source != view {
		return false, fmt.Errorf("device has another source")
	}
	mounted, err := o.mounted(view)
	if err != nil {
		return false, err
	}
	if mounted {
		return true, nil
	}
	if err := s.changeDevice(ctx, o, r, "remove"); err != nil {
		return false, fmt.Errorf("remove stale device: %w", err)
	}
	return false, nil
}
func (s *incusService) attach(ctx context.Context, r incusRequest) (retErr error) {
	if err := s.validate(r); err != nil {
		return err
	}
	if r.Pool == "" {
		return fmt.Errorf("pool required")
	}
	o := s.attachmentOps()
	b, err := o.pool(ctx, r)
	if err != nil {
		return err
	}
	defer s.mu.lock(r.Volume)()
	if b.ceph {
		release, err := s.agent.lockForStage(ctx, r.Volume)
		if err != nil {
			return err
		}
		defer release()
		if err := s.checkStage(r, b); err != nil {
			return err
		}
	}
	view, backing := s.view(r), filepath.Join(s.root, r.Volume)
	q := nqnPrefix + r.Volume
	for guest := range s.guests {
		other := r
		other.Guest = guest
		active, err := s.reconcileDevice(ctx, other, o)
		if err != nil {
			return err
		}
		if active {
			if guest != r.Guest {
				return fmt.Errorf("volume attached to another guest")
			}
			mounted, err := o.mounted(backing)
			if err != nil {
				return err
			}
			if d := subsystemDir(q); d != "" && !connectedTo(d, b.target) {
				return fmt.Errorf("volume connected to another backend")
			}
			if !mounted {
				return fmt.Errorf("attached volume missing backing mount")
			}
			return nil
		}
	}
	// No device remains: any mounts are a pending rollback from an interrupted attempt.
	for _, p := range []string{view, backing} {
		mounted, err := o.mounted(p)
		if err != nil {
			return err
		}
		if mounted {
			if err := o.unmount(p); err != nil {
				return fmt.Errorf("recover leftover mount: %w", err)
			}
		}
	}
	uid, gid, err := o.maps(ctx, r.Guest)
	if err != nil {
		return err
	}
	for _, p := range []string{backing, view} {
		if err := o.prepare(p); err != nil {
			return err
		}
	}
	connected := !o.connected(q)
	backingMounted, viewMounted := false, false
	defer func() {
		if retErr == nil {
			return
		}
		err := rollbackAttachment(viewMounted, backingMounted, connected, func() error { return o.unmount(view) }, func() error { return o.unmount(backing) }, func() error { return o.disconnect(q) })
		if err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("attachment rollback: %w", err))
		}
	}()
	if b.ceph {
		if err := s.checkStage(r, b); err != nil {
			return err
		}
	}
	dev, err := o.connect(q, b.target)
	if err != nil {
		return err
	}
	if err := o.cap(q, dev); err != nil {
		return err
	}
	fs := r.FSType
	if fs == "" {
		fs = "ext4"
	}
	if err := o.mountBacking(dev, backing, fs); err != nil {
		mounted, checkErr := o.mounted(backing)
		if checkErr != nil {
			connected = false
			return errors.Join(err, checkErr)
		}
		backingMounted = mounted
		return fmt.Errorf("mount volume: %w", err)
	}
	backingMounted = true
	if err := o.mapView(ctx, backing, view, uid, gid); err != nil {
		mounted, checkErr := o.mounted(view)
		if checkErr != nil {
			connected, backingMounted = false, false
			return errors.Join(err, checkErr)
		}
		viewMounted = mounted
		return err
	}
	viewMounted = true
	// Let an accepted add finish even if the caller disconnects; aborting the CLI
	// can leave an Incus operation applying after an apparently absent lookup.
	addCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	err = s.changeDevice(addCtx, o, r, "add", "disk", "source="+view, "path="+filepath.Join(s.guestRoot, r.Volume), "shift=false", "required=false")
	if err != nil {
		lookupCtx, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		source, lookupErr := o.source(lookupCtx, r)
		if lookupErr != nil || source != "" || addCtx.Err() != nil {
			connected, backingMounted, viewMounted = false, false, false
			return errors.Join(err, lookupErr)
		}
		return err
	}
	return nil
}
func (s *incusService) detach(ctx context.Context, r incusRequest) error {
	if err := s.validate(r); err != nil {
		return err
	}
	defer s.mu.lock(r.Volume)()
	o := s.attachmentOps()
	view, backing := s.view(r), filepath.Join(s.root, r.Volume)
	source, err := o.source(ctx, r)
	if err != nil {
		return err
	}
	for guest := range s.guests {
		if guest == r.Guest {
			continue
		}
		other := r
		other.Guest = guest
		otherSource, err := o.source(ctx, other)
		if err != nil {
			return err
		}
		if otherSource != "" {
			return fmt.Errorf("volume is attached to guest %s", guest)
		}
	}
	vm, err := o.mounted(view)
	if err != nil {
		return err
	}
	bm, err := o.mounted(backing)
	if err != nil {
		return err
	}
	if source == "" && !vm && !bm && !o.connected(nqnPrefix+r.Volume) {
		return nil
	}
	// Only local state belongs to NodeUnpublish. A reinstall can erase the
	// remote attachment while the Incus device and mounts still exist.
	if source != "" {
		if source != view {
			return fmt.Errorf("device has another source")
		}
		if err := s.changeDevice(ctx, o, r, "remove"); err != nil {
			return err
		}
	}
	if vm {
		if err := o.unmount(view); err != nil {
			return fmt.Errorf("unmount mapped view: %w", err)
		}
	}
	if bm {
		if err := o.unmount(backing); err != nil {
			return fmt.Errorf("unmount backing: %w", err)
		}
	}
	return o.disconnect(nqnPrefix + r.Volume)
}

// serveGuest prepares the disk source before the guest starts, then waits for
// its current idmap. Stale devices are removed before socket service starts.
func (s *incusService) serveGuest(guest, dir string) {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		err := s.reconcileGuest(ctx, guest)
		var uid, gid idMap
		if err == nil {
			uid, gid, err = s.guestMaps(ctx, guest)
		}
		cancel()
		if err != nil {
			log.Printf("waiting for guest %s: %v", guest, err)
			time.Sleep(2 * time.Second)
			continue
		}
		path := filepath.Join(dir, "attach.sock")
		if err = os.Remove(path); err != nil && !os.IsNotExist(err) {
			log.Printf("socket cleanup: %v", err)
			time.Sleep(2 * time.Second)
			continue
		}
		ln, err := net.Listen("unix", path)
		if err != nil {
			log.Printf("socket listen: %v", err)
			time.Sleep(2 * time.Second)
			continue
		}
		if err = os.Chown(path, int(uid.base), int(gid.base)); err == nil {
			err = os.Chmod(path, 0600)
		}
		if err != nil {
			ln.Close()
			log.Printf("socket ownership: %v", err)
			time.Sleep(2 * time.Second)
			continue
		}
		if err = http.Serve(ln, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { s.serve(guest, w, r) })); err != nil {
			log.Printf("socket service: %v", err)
		}
	}
}
func (s *incusService) reconcileGuest(ctx context.Context, guest string) error {
	var instance struct{ Devices map[string]map[string]string }
	if err := s.instance(ctx, guest, "", &instance); err != nil {
		return err
	}
	if instance.Devices == nil {
		return fmt.Errorf("missing Incus devices")
	}
	return s.reconcileDevices(ctx, guest, instance.Devices)
}

func (s *incusService) reconcileDevices(ctx context.Context, guest string, devices map[string]map[string]string) error {
	o := s.attachmentOps()
	for name := range devices {
		id := strings.TrimPrefix(name, "volctl-")
		if name == id || !incusVolumeID.MatchString(id) {
			continue
		}
		r := incusRequest{Guest: guest, Volume: id}
		unlock := s.mu.lock(id)
		active, err := s.reconcileDevice(ctx, r, o)
		unlock()
		if err != nil {
			return err
		}
		// Backend confirmation is diagnostic. Never spend the guest startup
		// deadline on it, or hold the local mount lock waiting for an agent.
		if active {
			go s.confirmMount(r)
		}
	}
	return nil
}
func (s *incusService) confirmMount(r incusRequest) {
	if err := s.checkConnection(context.Background(), r); err != nil {
		log.Printf("guest %s: could not confirm mounted %s: %v", r.Guest, r.Volume, err)
	}
}

func (s *incusService) serve(guest string, w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		http.Error(w, "POST required", 405)
		return
	}
	var r incusRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, 1<<20)).Decode(&r); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	r.Guest = guest
	var err error
	switch req.URL.Path {
	case "/attach":
		err = s.attach(req.Context(), r)
	case "/detach":
		err = s.detach(req.Context(), r)
	default:
		http.NotFound(w, req)
		return
	}
	if err != nil {
		log.Printf("Incus attachment %s: %v", req.URL.Path, err)
		http.Error(w, "host attachment failed; see host logs", 400)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
func incusCall(ctx context.Context, endpoint, action string, r incusRequest) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://incus/"+action, bytes.NewReader(b))
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 2 * time.Minute, Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", endpoint)
	}}}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("host %s: %s", resp.Status, strings.TrimSpace(string(b)))
	}
	return nil
}
func (n *node) incusAttachment(req interface {
	GetVolumeId() string
	GetVolumeCapability() *csi.VolumeCapability
	GetPublishContext() map[string]string
}) incusRequest {
	pub := req.GetPublishContext()
	return incusRequest{Volume: req.GetVolumeId(), Guest: n.incusGuest, FSType: req.GetVolumeCapability().GetMount().GetFsType(),
		AttachmentUID: pub[attachmentUID], Pool: pub["pool"], ServingHost: pub["serving-host"], Traddr: pub["traddr"]}
}

func (n *node) incusStage(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	r := n.incusAttachment(req)
	if err := incusCall(ctx, n.incusEndpoint, "attach", r); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	source := filepath.Join(n.incusRoot, r.Volume)
	staging := req.GetStagingTargetPath()
	if err := os.MkdirAll(staging, 0750); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	mounted, err := n.m.IsMountPoint(staging)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if !mounted {
		if err := n.m.Mount(source, staging, "", []string{"bind"}); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}
	return &csi.NodeStageVolumeResponse{}, nil
}
func (n *node) incusDetach(ctx context.Context, id string) error {
	return incusCall(ctx, n.incusEndpoint, "detach", incusRequest{Volume: id, Guest: n.incusGuest})
}
func parseIncusBackends(input string) ([]incusBackend, error) {
	out := []incusBackend{}
	for _, kv := range strings.Split(input, ",") {
		pool, rest, ok := strings.Cut(kv, "=")
		host, ip, ok2 := strings.Cut(rest, "@")
		if !ok || !ok2 || !argOK.MatchString(pool) || !argOK.MatchString(host) || net.ParseIP(ip) == nil {
			return nil, fmt.Errorf("invalid backend %q", kv)
		}
		for _, b := range out {
			if b.pool == pool && b.host == host {
				return nil, fmt.Errorf("duplicate backend %s@%s", pool, host)
			}
		}
		out = append(out, incusBackend{pool: pool, host: host, target: ip})
	}
	return out, nil
}
