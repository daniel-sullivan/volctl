package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"time"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	mount "k8s.io/mount-utils"
	utilexec "k8s.io/utils/exec"
)

const nqnPrefix = "nqn.2026-12.network.yatabe:" // volctl's subsystem NQN prefix

var (
	ctrlName = regexp.MustCompile(`^nvme[0-9]+$`)
	nsName   = regexp.MustCompile(`^nvme[0-9]+n[0-9]+$`) // excludes hidden per-path nvmeXcYnZ
	uuidRe   = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
)

type node struct {
	csi.UnimplementedNodeServer
	hostnqn, hostid, traddr, trsvcid     string
	incusEndpoint, incusGuest, incusRoot string
	topology                             string // Kubernetes node name to announce; empty: no topology
	m                                    *mount.SafeFormatAndMount
	mu                                   keyedLocks
}

func newNode(hostnqnFile, traddr, trsvcid string) (*node, error) {
	b, err := os.ReadFile(hostnqnFile)
	if os.IsNotExist(err) { // first use on a fresh host: create a stable host NQN like `nvme gen-hostnqn`
		u := make([]byte, 16)
		_, _ = rand.Read(u)
		u[6], u[8] = u[6]&0x0f|0x40, u[8]&0x3f|0x80
		b = []byte(fmt.Sprintf("nqn.2014-08.org.nvmexpress:uuid:%x-%x-%x-%x-%x\n", u[0:4], u[4:6], u[6:8], u[8:10], u[10:]))
		if err := os.MkdirAll(filepath.Dir(hostnqnFile), 0o755); err != nil {
			return nil, err
		}
		if err := os.WriteFile(hostnqnFile, b, 0o644); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	h := strings.TrimSpace(string(b))
	if !strings.HasPrefix(h, "nqn.") || !argOK.MatchString(h) {
		return nil, fmt.Errorf("bad host NQN %q in %s", h, hostnqnFile)
	}
	// The kernel pairs a host NQN with a host ID; without an explicit hostid it uses its own
	// default one, already bound to its default NQN, and rejects the connect (EINVAL).
	// Like nvme-cli: hostid = /etc/nvme/hostid if present, else the UUID in the host NQN.
	hid := ""
	if b, err := os.ReadFile(filepath.Join(filepath.Dir(hostnqnFile), "hostid")); err == nil {
		hid = strings.TrimSpace(string(b))
	} else if i := strings.Index(h, ":uuid:"); i >= 0 {
		hid = h[i+len(":uuid:"):]
	}
	if !uuidRe.MatchString(hid) {
		return nil, fmt.Errorf("cannot determine host ID for %s (no hostid file, no uuid in NQN)", h)
	}
	return &node{hostnqn: h, hostid: hid, traddr: traddr, trsvcid: trsvcid,
		m: &mount.SafeFormatAndMount{Interface: mount.New(""), Exec: utilexec.New()}}, nil
}

func (n *node) NodeGetInfo(context.Context, *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	info := &csi.NodeGetInfoResponse{NodeId: n.hostnqn}
	if n.topology != "" {
		info.AccessibleTopology = &csi.Topology{Segments: map[string]string{topologyKey: n.topology}}
	}
	return info, nil
}

func (n *node) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	if n.incusEndpoint != "" {
		return &csi.NodeGetCapabilitiesResponse{}, nil
	}
	return &csi.NodeGetCapabilitiesResponse{Capabilities: []*csi.NodeServiceCapability{{
		Type: &csi.NodeServiceCapability_Rpc{Rpc: &csi.NodeServiceCapability_RPC{
			Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME}}}}}, nil
}

// subsystemDir finds /sys/class/nvme-subsystem/nvme-subsysN for a subsystem NQN.
func subsystemDir(nqn string) string {
	dirs, _ := filepath.Glob("/sys/class/nvme-subsystem/nvme-subsys*")
	for _, d := range dirs {
		if b, err := os.ReadFile(filepath.Join(d, "subsysnqn")); err == nil && strings.TrimSpace(string(b)) == nqn {
			return d
		}
	}
	return ""
}

func blockDevice(nqn string) string {
	d := subsystemDir(nqn)
	if d == "" {
		return ""
	}
	// multipath (Ubuntu default): namespace head sits in the subsystem dir; otherwise under the controller
	cands, _ := filepath.Glob(filepath.Join(d, "nvme*"))
	more, _ := filepath.Glob(filepath.Join(d, "nvme*", "nvme*"))
	for _, p := range append(cands, more...) {
		if b := filepath.Base(p); nsName.MatchString(b) {
			if _, err := os.Stat("/dev/" + b); err == nil {
				return "/dev/" + b
			}
		}
	}
	return ""
}

// connectedTo reports whether any controller of the subsystem talks to traddr.
func connectedTo(d, traddr string) bool {
	ents, _ := os.ReadDir(d)
	for _, e := range ents {
		if !ctrlName.MatchString(e.Name()) {
			continue
		}
		b, _ := os.ReadFile(filepath.Join("/sys/class/nvme", e.Name(), "address"))
		for _, f := range strings.Split(strings.TrimSpace(string(b)), ",") {
			if f == "traddr="+traddr {
				return true
			}
		}
	}
	return false
}

// maxIOKB caps each I/O to the volume. volctl targets report no transfer limit (MDTS 0), so the
// initiator sends up to 32 MiB per command, but Linux 7.0's nvmet-tcp rejects anything over 4 MiB
// ("failed to map data", status 0xf) and the write is lost (ext4: potential data loss). 1 MiB is
// well inside every target's limit and costs no throughput.
const maxIOKB = 1024

// capAllIO keeps the I/O cap on every connected volctl volume: volumes staged before the cap
// existed, and paths whose limits a reconnect (target host reboot) has reset.
func capAllIO() {
	for {
		dirs, _ := filepath.Glob("/sys/class/nvme-subsystem/nvme-subsys*")
		for _, d := range dirs {
			b, err := os.ReadFile(filepath.Join(d, "subsysnqn"))
			nqn := strings.TrimSpace(string(b))
			if err != nil || !strings.HasPrefix(nqn, nqnPrefix) {
				continue
			}
			if dev := blockDevice(nqn); dev != "" {
				if err := capIO(nqn, dev); err != nil {
					log.Printf("%s: %v", nqn, err)
				}
			}
		}
		time.Sleep(30 * time.Second)
	}
}

// capIO lowers max_sectors_kb on the namespace's block device and every path under it.
func capIO(nqn, dev string) error {
	devs := []string{filepath.Base(dev)}
	if d := subsystemDir(nqn); d != "" {
		paths, _ := filepath.Glob(filepath.Join(d, "nvme*", "nvme*c*n*"))
		for _, p := range paths {
			devs = append(devs, filepath.Base(p))
		}
	}
	for _, b := range devs {
		f := filepath.Join("/sys/block", b, "queue", "max_sectors_kb")
		cur, err := os.ReadFile(f)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return err
		}
		if v, err := strconv.Atoi(strings.TrimSpace(string(cur))); err == nil && v <= maxIOKB {
			continue
		}
		if err := os.WriteFile(f, []byte(strconv.Itoa(maxIOKB)), 0); err != nil {
			return fmt.Errorf("cap I/O size on %s: %w", b, err)
		}
		log.Printf("%s: max_sectors_kb %s -> %d", b, strings.TrimSpace(string(cur)), maxIOKB)
	}
	return nil
}

func (n *node) connect(nqn, traddr string) (string, error) {
	if traddr == "" {
		traddr = n.traddr
	}
	if net.ParseIP(traddr) == nil {
		return "", fmt.Errorf("bad target address %q", traddr)
	}
	// a volume keeps its NQN when it migrates between hosts: a leftover connection to its old
	// host must not be reused as the new one
	if d := subsystemDir(nqn); d != "" && !connectedTo(d, traddr) {
		log.Printf("%s: connected elsewhere, not to %s; reconnecting", nqn, traddr)
		if err := n.disconnect(nqn); err != nil {
			return "", err
		}
		for i := 0; i < 20 && subsystemDir(nqn) != ""; i++ {
			time.Sleep(250 * time.Millisecond)
		}
	}
	if dev := blockDevice(nqn); dev != "" {
		return dev, nil
	}
	if subsystemDir(nqn) == "" {
		f, err := os.OpenFile("/dev/nvme-fabrics", os.O_RDWR, 0)
		if err != nil {
			return "", fmt.Errorf("open /dev/nvme-fabrics (is nvme_tcp loaded?): %w", err)
		}
		// ctrl_loss_tmo=-1: keep reconnecting through target host reboots instead of failing the disk
		opts := fmt.Sprintf("transport=tcp,traddr=%s,trsvcid=%s,nqn=%s,hostnqn=%s,hostid=%s,ctrl_loss_tmo=-1",
			traddr, n.trsvcid, nqn, n.hostnqn, n.hostid)
		_, err = f.Write([]byte(opts))
		f.Close()
		if err != nil {
			return "", fmt.Errorf("nvme connect %s: %w", nqn, err)
		}
	}
	for i := 0; i < 60; i++ {
		if dev := blockDevice(nqn); dev != "" {
			return dev, nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return "", fmt.Errorf("no block device appeared for %s", nqn)
}

func (n *node) disconnect(nqn string) error {
	d := subsystemDir(nqn)
	if d == "" {
		return nil
	}
	ents, _ := os.ReadDir(d)
	for _, e := range ents {
		if ctrlName.MatchString(e.Name()) {
			p := filepath.Join("/sys/class/nvme", e.Name(), "delete_controller")
			if err := os.WriteFile(p, []byte("1"), 0); err != nil && !os.IsNotExist(err) {
				return fmt.Errorf("disconnect %s: %w", e.Name(), err)
			}
		}
	}
	return nil
}

func nqnFor(req interface{ GetPublishContext() map[string]string }, volID string) string {
	if q := req.GetPublishContext()["nqn"]; q != "" {
		return q
	}
	return nqnPrefix + volID
}

func (n *node) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	id, staging := req.GetVolumeId(), req.GetStagingTargetPath()
	if !validID(id) || staging == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id and staging path are required")
	}
	if msg := checkCaps([]*csi.VolumeCapability{req.GetVolumeCapability()}); msg != "" {
		return nil, status.Error(codes.InvalidArgument, msg)
	}
	defer n.mu.lock(req.GetVolumeId())()
	if n.incusEndpoint != "" {
		return n.incusStage(ctx, req)
	}
	nqn := nqnFor(req, id)
	dev, err := n.connect(nqn, req.GetPublishContext()["traddr"])
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := capIO(nqn, dev); err != nil { // before the first write, every stage (paths reset on reconnect)
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err := os.MkdirAll(staging, 0o750); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if mnt, _ := n.m.IsMountPoint(staging); mnt {
		return &csi.NodeStageVolumeResponse{}, nil
	}
	mc := req.GetVolumeCapability().GetMount()
	fs := mc.GetFsType()
	if fs == "" {
		fs = "ext4"
	}
	// formats only if the device has no filesystem yet
	if err := n.m.FormatAndMount(dev, staging, fs, mc.GetMountFlags()); err != nil {
		return nil, status.Errorf(codes.Internal, "format/mount %s on %s: %v", dev, staging, err)
	}
	log.Printf("staged %s (%s) at %s", id, dev, staging)
	return &csi.NodeStageVolumeResponse{}, nil
}

func (n *node) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	id, staging := req.GetVolumeId(), req.GetStagingTargetPath()
	if staging == "" {
		return nil, status.Error(codes.InvalidArgument, "staging path required")
	}
	defer n.mu.lock(req.GetVolumeId())()
	if err := mount.CleanupMountPoint(staging, n.m, false); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if n.incusEndpoint != "" {
		if err := n.incusDetach(ctx, id); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		return &csi.NodeUnstageVolumeResponse{}, nil
	}
	if validID(id) {
		if err := n.disconnect(nqnPrefix + id); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}
	return &csi.NodeUnstageVolumeResponse{}, nil
}

func (n *node) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	staging, target := req.GetStagingTargetPath(), req.GetTargetPath()
	if target == "" || (n.incusEndpoint == "" && staging == "") {
		return nil, status.Error(codes.InvalidArgument, "target path and, when staging is enabled, staging path are required")
	}
	if msg := checkCaps([]*csi.VolumeCapability{req.GetVolumeCapability()}); msg != "" {
		return nil, status.Error(codes.InvalidArgument, msg)
	}
	if n.incusEndpoint != "" {
		defer n.mu.lock(req.GetVolumeId())()
		id := req.GetVolumeId()
		if !validID(id) {
			return nil, status.Error(codes.InvalidArgument, "volume id required")
		}
		r := n.incusAttachment(req)
		if err := incusCall(ctx, n.incusEndpoint, "attach", r); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		staging = filepath.Join(n.incusRoot, id)
	}
	if err := os.MkdirAll(target, 0o750); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if mnt, _ := n.m.IsMountPoint(target); mnt {
		return &csi.NodePublishVolumeResponse{}, nil
	}
	opts := []string{"bind"}
	if req.GetReadonly() {
		opts = append(opts, "ro")
	}
	if err := n.m.Mount(staging, target, "", opts); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &csi.NodePublishVolumeResponse{}, nil
}

func (n *node) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	if req.GetTargetPath() == "" {
		return nil, status.Error(codes.InvalidArgument, "target path required")
	}
	if n.incusEndpoint != "" {
		if !validID(req.GetVolumeId()) {
			return nil, status.Error(codes.InvalidArgument, "volume id required")
		}
		defer n.mu.lock(req.GetVolumeId())()
	}
	if err := mount.CleanupMountPoint(req.GetTargetPath(), n.m, true); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if n.incusEndpoint != "" {
		refs, err := n.m.GetMountRefs(filepath.Join(n.incusRoot, req.GetVolumeId()))
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		if len(refs) == 0 {
			if err := n.incusDetach(ctx, req.GetVolumeId()); err != nil {
				return nil, status.Error(codes.Internal, err.Error())
			}
		}
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}
