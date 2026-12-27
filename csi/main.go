// volctl-csi: a thin Kubernetes CSI driver for NVMe/TCP block volumes served by `volctl` on
// ZFS pools of cluster nodes (one backend per pool). volctl (ZFS zvols + nvmet)
// stays the source of truth. The controller asks each pool's volctl-agent through
// VolctlOperation objects (Kubernetes authn/authz, no SSH) and tells the node which host serves
// a volume; the node plugin connects with the kernel NVMe/TCP initiator (/dev/nvme-fabrics).
// Modes: controller (CSI controller + PVC migrator), node (CSI node), agent (per pool node).
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
)

const driverName = "volctl.csi.yatabe.network"

var version = "dev"

func main() {
	endpoint := flag.String("endpoint", "unix:///csi/csi.sock", "CSI endpoint")
	mode := flag.String("mode", "", "controller or node")
	backends := flag.String("backends", "", "pool=node@ip,... pools (required), the node whose agent serves each, and its NVMe/TCP address (controller)")
	nodeHostLabel := flag.String("node-host-label", "apollo.regali.co.jp/physical-host", "Kubernetes node label naming its physical volctl agent (controller)")
	cephFailover := flag.Bool("ceph-failover", false, "allow shared Ceph takeover after auditing all mappings")
	nodeFailover := flag.Bool("node-failover", false, "mark silent nodes out of service after accounting for Ceph watchers")
	failoverPool := flag.String("node-failover-pool", "", "project's shared Ceph pool for node failover")
	failoverDelay := flag.Duration("node-failover-delay", time.Minute, "continuous observation required before marking a node out of service")
	defaultPool := flag.String("default-pool", "", "pool for StorageClasses without parameters.pool; default the first --backends pool (controller)")
	topology := flag.Bool("topology", false, "tell CreateVolume which node the pod runs on; enable on every node plugin before the controller (node, controller)")
	nodeName := flag.String("node-name", os.Getenv("NODE_NAME"), "this node (agent, and node with --topology)")
	owner := flag.String("owner", "", "stable creating-cluster identity (agent or incus-host)")
	ownerEnvironment := flag.String("environment", "", "encryption environment served by this agent; empty for plaintext")
	volctlCmd := flag.String("volctl", "nsenter -t 1 -m -- /usr/sbin/volctl", "how to run the host's volctl (agent)")
	attachmentDir := flag.String("attachment-dir", "/run/volctl/attachments", "host-visible Ceph attachment records (agent)")
	streamAddr := flag.String("stream-addr", "", "ip:port for migration streams; default <node InternalIP>:"+streamPort+" (agent)")
	traddr := flag.String("target-addr", "", "NVMe/TCP target address when the controller names none (node; only for volumes attached before multi-pool support)")
	trsvcid := flag.String("target-port", "4420", "NVMe/TCP target port (node)")
	hostnqnFile := flag.String("hostnqn-file", "/host/etc/nvme/hostnqn", "host NQN file (node)")
	incusEndpoint := flag.String("incus-endpoint", "", "guest attachment service Unix socket (guest node)")
	incusGuest := flag.String("incus-guest", "", "Incus instance name (guest node)")
	incusRoot := flag.String("incus-root", "/var/lib/volctl/volumes", "volume path inside guest")
	incusListen := flag.String("incus-listen", "", "root for per-guest sockets and mapped views (incus-host)")
	incusEnvironment := flag.String("incus-environment", "", "environment served (incus-host)")
	incusProject := flag.String("incus-project", "", "Incus project for this environment (incus-host)")
	incusGuests := flag.String("incus-guests", "", "comma-separated allowed guest names (incus-host)")
	incusMountRoot := flag.String("incus-mount-root", "/var/lib/volctl/mounts", "host mount directory (incus-host)")
	auditPool := flag.String("audit-pool", "", "Ceph pool to inspect with this owner’s Kubernetes client")
	flag.Parse()
	if *mode == "audit-mappings" {
		if !environmentOK.MatchString(*owner) || *auditPool == "" {
			log.Fatal("--owner and --audit-pool are required")
		}
		a := agent{dc: kubeClients().dyn, owner: *owner, attachmentDir: *attachmentDir}
		rows, err := a.auditMappings(*auditPool)
		if err != nil {
			log.Fatal(err)
		}
		for _, row := range rows {
			fmt.Println(row)
		}
		if len(rows) > 0 {
			os.Exit(1)
		}
		return
	}

	if *mode == "agent" || *mode == "incus-host" {
		if !environmentOK.MatchString(*owner) || (*ownerEnvironment != "" && !environmentOK.MatchString(*ownerEnvironment)) {
			log.Fatal("agent requires a valid --owner and optional --environment")
		}
		kc := kubeClients()
		if *nodeName == "" {
			log.Fatal("--node-name (or NODE_NAME) is required")
		}
		addr := *streamAddr
		if addr == "" {
			if *mode == "incus-host" {
				log.Fatal("incus-host requires --stream-addr")
			}
			addr = net.JoinHostPort(nodeIP(kc, *nodeName), streamPort)
		}
		a := &agent{host: *nodeName, owner: *owner, environment: *ownerEnvironment, volctl: strings.Fields(*volctlCmd), listen: addr, dc: kc.dyn, attachmentDir: *attachmentDir}
		if len(a.volctl) == 0 {
			log.Fatal("--volctl is required")
		}
		if *mode == "incus-host" {
			if (*incusEnvironment != "" && !environmentOK.MatchString(*incusEnvironment)) || *incusProject == "" || !incusGuestName.MatchString(*incusProject) || !filepath.IsAbs(*incusListen) || !filepath.IsAbs(*incusRoot) || !filepath.IsAbs(*incusMountRoot) {
				log.Fatal("incus-host requires environment, project, listen address and absolute paths")
			}
			back, err := parseIncusBackends(*backends)
			if err != nil {
				log.Fatal(err)
			}
			guests := map[string]bool{}
			for _, guest := range strings.Split(*incusGuests, ",") {
				if !incusGuestName.MatchString(guest) {
					log.Fatal("invalid --incus-guests")
				}
				guests[guest] = true
			}
			if len(strings.Split(*incusGuests, ",")) != 1 {
				log.Fatal("incus-host supports one guest per environment per physical host")
			}
			n, err := newNode(*hostnqnFile, *traddr, *trsvcid)
			if err != nil {
				log.Fatal(err)
			}
			if *ownerEnvironment != *incusEnvironment {
				log.Fatal("--environment must match --incus-environment")
			}
			s := &incusService{environment: *incusEnvironment, project: *incusProject, root: *incusMountRoot, guestRoot: *incusRoot, expose: *incusListen, guests: guests, backends: back, ops: &opClient{dc: kc.dyn}, node: n}
			a.incus = s
			s.agent = a
			if err := os.MkdirAll(*incusListen, 0700); err != nil {
				log.Fatal(err)
			}
			for guest := range guests {
				dir := filepath.Join(*incusListen, guest, "socket")
				if err := os.MkdirAll(dir, 0711); err != nil {
					log.Fatal(err)
				}
				for _, p := range []string{filepath.Dir(dir), dir} {
					if err := os.Chown(p, 0, 0); err != nil {
						log.Fatal(err)
					}
					if err := os.Chmod(p, 0711); err != nil {
						log.Fatal(err)
					}
				}
				go s.serveGuest(guest, dir)
			}

			go capAllIO()
		}
		log.Printf("volctl-agent %s on %s, streams on %s", version, *nodeName, addr)
		log.Fatal(runAgent(context.Background(), a))
	}

	path := strings.TrimPrefix(*endpoint, "unix://")
	_ = os.Remove(path)
	lis, err := net.Listen("unix", path)
	if err != nil {
		log.Fatalf("listen %s: %v", path, err)
	}
	srv := grpc.NewServer(grpc.UnaryInterceptor(logCalls))
	csi.RegisterIdentityServer(srv, &identity{controller: *mode == "controller", topology: *topology})
	switch *mode {
	case "controller":
		kc := kubeClients()
		ops := &opClient{dc: kc.dyn}
		c := &controller{cephFailover: *cephFailover, backends: map[string]*volctl{}, servers: map[string]map[string]*volctl{}, defaultPool: *defaultPool, nodeServer: nodeServerResolver(kc.cs, *nodeHostLabel), nodeHost: nodeHostResolver(kc.cs, *nodeHostLabel), kube: kc.cs}
		for _, kv := range strings.Split(*backends, ",") {
			pool, rest, ok := strings.Cut(strings.TrimSpace(kv), "=")
			node, ip, ok2 := strings.Cut(rest, "@")
			if !ok || !ok2 || !argOK.MatchString(pool) || !argOK.MatchString(node) || net.ParseIP(ip) == nil {
				log.Fatalf("bad --backends entry %q (want pool=node@ip)", kv)
			}
			if c.servers[pool] == nil {
				c.servers[pool] = map[string]*volctl{}
			}
			if c.servers[pool][node] != nil {
				log.Fatalf("duplicate agent %s for pool %s", node, pool)
			}
			b := &volctl{name: pool, node: node, target: ip, ops: ops}
			c.servers[pool][node] = b
			if c.backends[pool] == nil {
				c.backends[pool] = b
				c.order = append(c.order, pool)
			}
		}
		if len(c.order) == 0 {
			log.Fatal("--backends is required (pool=node@ip,...)")
		}
		if *defaultPool == "" {
			c.defaultPool = c.order[0]
			*defaultPool = c.order[0]
		}
		if c.backends[*defaultPool] == nil {
			log.Fatalf("--default-pool %q is not in --backends", *defaultPool)
		}
		log.Printf("backends: %s (default %s)", *backends, *defaultPool)
		csi.RegisterControllerServer(srv, c)
		m := newMigrator(c, kc)
		c.fenced = m.fenced
		go m.run(context.Background())
		if *nodeFailover {
			if !*cephFailover || len(c.servers[*failoverPool]) < 2 || *failoverDelay <= 0 || *nodeHostLabel == "" {
				log.Fatal("node failover requires --ceph-failover, a shared --node-failover-pool, a physical host label and a positive delay")
			}
			go c.electFailoverLeader(context.Background(), *nodeHostLabel, *failoverPool, *failoverDelay)
		}
	case "node":
		n, err := newNode(*hostnqnFile, *traddr, *trsvcid)
		if err != nil {
			log.Fatalf("node: %v", err)
		}
		if *topology {
			if *nodeName == "" {
				log.Fatal("--topology requires --node-name (or NODE_NAME)")
			}
			n.topology = *nodeName
		}
		if *incusEndpoint != "" {
			if !incusGuestName.MatchString(*incusGuest) || !filepath.IsAbs(*incusRoot) || !filepath.IsAbs(*incusEndpoint) {
				log.Fatal("guest node requires --incus-guest and absolute --incus-root")
			}
			n.incusEndpoint, n.incusGuest, n.incusRoot = *incusEndpoint, *incusGuest, *incusRoot
		}
		csi.RegisterNodeServer(srv, n)
		if *incusEndpoint == "" {
			go capAllIO()
		}
	default:
		log.Fatalf("--mode must be controller or node")
	}
	log.Printf("%s %s (%s) serving on %s", driverName, version, *mode, path)
	log.Fatal(srv.Serve(lis))
}

func logCalls(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	quiet := strings.HasSuffix(info.FullMethod, "/Probe") || strings.HasSuffix(info.FullMethod, "GetCapabilities") ||
		strings.HasSuffix(info.FullMethod, "/GetPluginInfo") || strings.HasSuffix(info.FullMethod, "/NodeGetInfo")
	resp, err := h(ctx, req)
	if err != nil {
		log.Printf("%s FAILED: %v (req %v)", info.FullMethod, err, req)
	} else if !quiet {
		log.Printf("%s ok (req %v)", info.FullMethod, req)
	}
	return resp, err
}

type identity struct {
	csi.UnimplementedIdentityServer
	controller, topology bool
}

func (i *identity) GetPluginInfo(context.Context, *csi.GetPluginInfoRequest) (*csi.GetPluginInfoResponse, error) {
	return &csi.GetPluginInfoResponse{Name: driverName, VendorVersion: version}, nil
}

func (i *identity) GetPluginCapabilities(context.Context, *csi.GetPluginCapabilitiesRequest) (*csi.GetPluginCapabilitiesResponse, error) {
	caps := []*csi.PluginCapability{}
	if i.controller {
		caps = append(caps, &csi.PluginCapability{Type: &csi.PluginCapability_Service_{
			Service: &csi.PluginCapability_Service{Type: csi.PluginCapability_Service_CONTROLLER_SERVICE}}})
	}
	if i.controller && i.topology {
		caps = append(caps, &csi.PluginCapability{Type: &csi.PluginCapability_Service_{
			Service: &csi.PluginCapability_Service{Type: csi.PluginCapability_Service_VOLUME_ACCESSIBILITY_CONSTRAINTS}}})
	}
	return &csi.GetPluginCapabilitiesResponse{Capabilities: caps}, nil
}

func (i *identity) Probe(context.Context, *csi.ProbeRequest) (*csi.ProbeResponse, error) {
	return &csi.ProbeResponse{}, nil
}

// supported: one node at a time (ReadWriteOnce / ReadWriteOncePod / read-only on one node), filesystem mode.
func checkCaps(caps []*csi.VolumeCapability) string {
	if len(caps) == 0 {
		return "no volume capabilities"
	}
	for _, c := range caps {
		if c.GetMount() == nil {
			return "only filesystem volumes are supported (no raw block)"
		}
		switch c.GetAccessMode().GetMode() {
		case csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER,
			csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY,
			csi.VolumeCapability_AccessMode_SINGLE_NODE_SINGLE_WRITER,
			csi.VolumeCapability_AccessMode_SINGLE_NODE_MULTI_WRITER:
		default:
			return "only single-node access modes are supported"
		}
	}
	return ""
}
