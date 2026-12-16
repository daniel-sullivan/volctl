package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	mount "k8s.io/mount-utils"
)

type incusRequest struct{ Volume, Pool, Guest, FSType string }
type incusBackend struct{ host, target string }
type incusService struct {
	environment, project, root, guestRoot, expose string
	guests                                        map[string]bool
	backends                                      map[string]incusBackend
	ops                                           *opClient
	node                                          *node
	mu                                            sync.Mutex
}

var incusGuestName = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9-]*$")
var incusVolumeID = regexp.MustCompile("^vol-[0-9a-f]+$")

func (s *incusService) validate(r incusRequest) error {
	if !incusVolumeID.MatchString(r.Volume) || !incusGuestName.MatchString(r.Guest) || !s.guests[r.Guest] {
		return fmt.Errorf("invalid volume or guest")
	}
	if r.Pool != "" {
		if _, ok := s.backends[r.Pool]; !ok {
			return fmt.Errorf("unknown pool %q", r.Pool)
		}
	}
	if r.FSType != "" && r.FSType != "ext4" {
		return fmt.Errorf("unsupported filesystem %q", r.FSType)
	}
	return nil
}
func (s *incusService) volumePool(ctx context.Context, r incusRequest) (incusBackend, error) {
	for pool, b := range s.backends {
		if r.Pool != "" && pool != r.Pool {
			continue
		}
		out, err := s.ops.run(ctx, b.host, pool, "list", "--json")
		if err != nil {
			return incusBackend{}, fmt.Errorf("list pool: %w", err)
		}
		var volumes []vol
		if err := json.Unmarshal([]byte(out), &volumes); err != nil {
			return incusBackend{}, fmt.Errorf("parse pool volumes: %w", err)
		}
		for _, v := range volumes {
			if v.ID == r.Volume && v.Environment == s.environment && v.Host == s.node.hostnqn && v.State != "migrated" {
				return b, nil
			}
		}
	}
	return incusBackend{}, fmt.Errorf("volume not found in pool")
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
	cmd := exec.CommandContext(ctx, "incus", "query", "/1.0/instances/"+guest+suffix+"?project="+s.project)
	out, err := cmd.Output()
	if err != nil {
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
func (s *incusService) attach(ctx context.Context, r incusRequest) (retErr error) {
	if err := s.validate(r); err != nil {
		return err
	}
	if r.Pool == "" {
		return fmt.Errorf("pool required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.volumePool(ctx, r)
	if err != nil {
		return err
	}
	view, backing := s.view(r), filepath.Join(s.root, r.Volume)
	for guest := range s.guests {
		other := r
		other.Guest = guest
		source, err := s.deviceSource(ctx, other)
		if err != nil {
			return err
		}
		if source != "" {
			if guest == r.Guest && source == view {
				for _, p := range []string{backing, view} {
					mounted, err := s.node.m.IsMountPoint(p)
					if err != nil {
						return err
					}
					if !mounted {
						return fmt.Errorf("attached device has no mount at %s", p)
					}
				}
				return nil
			}
			return fmt.Errorf("volume already has a device on %s", guest)
		}
	}
	uid, gid, err := s.guestMaps(ctx, r.Guest)
	if err != nil {
		return err
	}
	for _, p := range []string{backing, view} {
		if err := os.MkdirAll(p, 0750); err != nil {
			return err
		}
		mounted, err := s.node.m.IsMountPoint(p)
		if err != nil {
			return err
		}
		if mounted {
			return fmt.Errorf("unexpected existing mount at %s", p)
		}
	}
	connected := subsystemDir(nqnPrefix+r.Volume) == ""
	backingMounted, viewMounted := false, false
	defer func() {
		if retErr == nil {
			return
		}
		cleanup := rollbackAttachment(viewMounted, backingMounted, connected,
			func() error { return mount.CleanupMountPoint(view, s.node.m, true) },
			func() error { return mount.CleanupMountPoint(backing, s.node.m, true) },
			func() error { return s.node.disconnect(nqnPrefix + r.Volume) })
		if cleanup != nil {
			retErr = errors.Join(retErr, fmt.Errorf("attachment rollback: %w", cleanup))
		}
	}()
	dev, err := s.node.connect(nqnPrefix+r.Volume, b.target)
	if err != nil {
		return err
	}
	if err := capIO(nqnPrefix+r.Volume, dev); err != nil {
		return err
	}
	fs := r.FSType
	if fs == "" {
		fs = "ext4"
	}
	if err := s.node.m.FormatAndMount(dev, backing, fs, nil); err != nil {
		mounted, checkErr := s.node.m.IsMountPoint(backing)
		if checkErr != nil {
			connected = false
			return errors.Join(fmt.Errorf("mount volume: %w", err), checkErr)
		}
		backingMounted = mounted
		return fmt.Errorf("mount volume: %w", err)
	}
	backingMounted = true
	cmd := exec.CommandContext(ctx, "mount", "--bind", "--map-users", fmt.Sprintf("0:%d:%d", uid.base, uid.count), "--map-groups", fmt.Sprintf("0:%d:%d", gid.base, gid.count), backing, view)
	if out, err := cmd.CombinedOutput(); err != nil {
		mounted, checkErr := s.node.m.IsMountPoint(view)
		if checkErr != nil {
			connected, backingMounted = false, false
			return errors.Join(fmt.Errorf("map volume: %s: %w", strings.TrimSpace(string(out)), err), checkErr)
		}
		viewMounted = mounted
		return fmt.Errorf("map volume: %s: %w", strings.TrimSpace(string(out)), err)
	}
	viewMounted = true
	if err := s.command(ctx, "config", "device", "add", r.Guest, "volctl-"+r.Volume, "disk", "source="+view, "path="+filepath.Join(s.guestRoot, r.Volume), "shift=false"); err != nil {
		// A failed command can have applied the device; preserve its backing until
		// the device can be inspected and explicitly detached.
		source, lookupErr := s.deviceSource(context.WithoutCancel(ctx), r)
		if lookupErr != nil || source != "" {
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
	s.mu.Lock()
	defer s.mu.Unlock()
	view, backing := s.view(r), filepath.Join(s.root, r.Volume)
	source, err := s.deviceSource(ctx, r)
	if err != nil {
		return err
	}
	for guest := range s.guests {
		if guest == r.Guest {
			continue
		}
		other := r
		other.Guest = guest
		otherSource, err := s.deviceSource(ctx, other)
		if err != nil {
			return err
		}
		if otherSource != "" {
			return fmt.Errorf("volume is attached to guest %s", guest)
		}
	}
	vm, err := s.node.m.IsMountPoint(view)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	bm, err := s.node.m.IsMountPoint(backing)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if source == "" && !vm && !bm && subsystemDir(nqnPrefix+r.Volume) == "" {
		return nil
	}
	if _, err := s.volumePool(ctx, r); err != nil {
		return err
	}
	if source != "" {
		if source != view {
			return fmt.Errorf("device has another source")
		}
		if err := s.command(ctx, "config", "device", "remove", r.Guest, "volctl-"+r.Volume); err != nil {
			return err
		}
	}
	if vm {
		if err := mount.CleanupMountPoint(view, s.node.m, true); err != nil {
			return fmt.Errorf("unmount mapped view: %w", err)
		}
	}
	if bm {
		if err := mount.CleanupMountPoint(backing, s.node.m, true); err != nil {
			return fmt.Errorf("unmount backing: %w", err)
		}
	}
	return s.node.disconnect(nqnPrefix + r.Volume)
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
		http.Error(w, err.Error(), 400)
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
func (n *node) incusStage(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	r := incusRequest{Volume: req.GetVolumeId(), Pool: req.GetPublishContext()["pool"], Guest: n.incusGuest, FSType: req.GetVolumeCapability().GetMount().GetFsType()}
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
func parseIncusBackends(input string) (map[string]incusBackend, error) {
	out := map[string]incusBackend{}
	for _, kv := range strings.Split(input, ",") {
		pool, rest, ok := strings.Cut(kv, "=")
		host, ip, ok2 := strings.Cut(rest, "@")
		if !ok || !ok2 || !argOK.MatchString(pool) || !argOK.MatchString(host) || net.ParseIP(ip) == nil {
			return nil, fmt.Errorf("invalid backend %q", kv)
		}
		if _, ok := out[pool]; ok {
			return nil, fmt.Errorf("duplicate pool %q", pool)
		}
		out[pool] = incusBackend{host, ip}
	}
	return out, nil
}
