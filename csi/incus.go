package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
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
	environment, project, root, guestRoot string
	guests                                map[string]bool
	backends                              map[string]incusBackend
	ops                                   *opClient
	node                                  *node
	mu                                    sync.Mutex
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
func (s *incusService) deviceSource(ctx context.Context, r incusRequest) (string, error) {
	list := exec.CommandContext(ctx, "incus", "--project", s.project, "config", "device", "list", r.Guest)
	devices, err := list.Output()
	if err != nil {
		return "", fmt.Errorf("list Incus devices: %w", err)
	}
	found := false
	for _, device := range strings.Fields(string(devices)) {
		if device == "volctl-"+r.Volume {
			found = true
			break
		}
	}
	if !found {
		return "", nil
	}
	cmd := exec.CommandContext(ctx, "incus", "--project", s.project, "config", "device", "get", r.Guest, "volctl-"+r.Volume, "source")
	out, err := cmd.Output()
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(out)), nil
}
func (s *incusService) attach(ctx context.Context, r incusRequest) error {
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
	for guest := range s.guests {
		other := r
		other.Guest = guest
		source, err := s.deviceSource(ctx, other)
		if err != nil {
			return err
		}
		if source != "" && guest != r.Guest {
			return fmt.Errorf("volume is attached to guest %s", guest)
		}
	}
	path := filepath.Join(s.root, r.Volume)
	dev, err := s.node.connect(nqnPrefix+r.Volume, b.target)
	if err != nil {
		return err
	}
	if err := capIO(nqnPrefix+r.Volume, dev); err != nil {
		return err
	}
	if err := os.MkdirAll(path, 0750); err != nil {
		return err
	}
	mounted, err := s.node.m.IsMountPoint(path)
	if err != nil {
		return err
	}
	if !mounted {
		fs := r.FSType
		if fs == "" {
			fs = "ext4"
		}
		if err := s.node.m.FormatAndMount(dev, path, fs, nil); err != nil {
			return fmt.Errorf("mount volume: %w", err)
		}
	}
	if source, err := s.deviceSource(ctx, r); err != nil {
		return err
	} else if source != "" {
		if source == path {
			return nil
		}
		return fmt.Errorf("device already has another source")
	}
	return s.command(ctx, "config", "device", "add", r.Guest, "volctl-"+r.Volume, "disk", "source="+path, "path="+filepath.Join(s.guestRoot, r.Volume), "shift=true")
}
func (s *incusService) detach(ctx context.Context, r incusRequest) error {
	if err := s.validate(r); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	path := filepath.Join(s.root, r.Volume)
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
	mounted, err := s.node.m.IsMountPoint(path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if source == "" && !mounted && subsystemDir(nqnPrefix+r.Volume) == "" {
		return nil
	}
	if _, err := s.volumePool(ctx, r); err != nil {
		return err
	}
	if source != "" {
		if source != path {
			return fmt.Errorf("device has another source")
		}
		if err := s.command(ctx, "config", "device", "remove", r.Guest, "volctl-"+r.Volume); err != nil {
			return err
		}
	}
	if err := mount.CleanupMountPoint(path, s.node.m, true); err != nil {
		return fmt.Errorf("unmount: %w", err)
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
