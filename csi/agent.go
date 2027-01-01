package main

// volctl-agent: runs on every node that hosts a volctl pool (DaemonSet, hostNetwork, hostPID).
// It answers VolctlOperations addressed to its node by running the host's /usr/sbin/volctl
// (through nsenter into the host's mount namespace) and streams zfs send/recv data directly to
// the peer agent for migrations. Its service-account token is bound to its pod and node; an
// admission policy only lets it write status on operations whose spec.host is that node.

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
)

// subcommands an operation may run (mirrors what the controller and migrator need)
var agentAllowed = map[string]bool{
	"failover-status": true, "audit-mappings": true,
	"locate-zfs-attachment": true,
	"list":                  true, "show": true, "create": true, "attach": true, "detach": true, "delete": true,
	"snapshot": true, "snaps": true, "unsnap": true, "retire": true, "adopt": true,
	"send": true, "recv": true,
	"check-environment": true, "check-received": true,
}

type agent struct {
	host          string
	incus         *incusService
	lockPath      string
	sysRBD        string
	owner         string
	environment   string   // nonempty for an environment-scoped physical host agent
	volctl        []string // command prefix, e.g. nsenter -t 1 -m -- /usr/sbin/volctl
	attachmentDir string   // host-visible attachment records
	listen        string   // stream listener ip:port
	dc            dynamic.Interface
	mu            sync.Mutex
	pending       map[string]chan net.Conn // recv token -> connection hand-off
	inflight      map[string]bool
}

func runAgent(ctx context.Context, a *agent) error {
	a.pending, a.inflight = map[string]chan net.Conn{}, map[string]bool{}
	ln, err := net.Listen("tcp", a.listen)
	if err != nil {
		return fmt.Errorf("stream listener: %w", err)
	}
	go a.accept(ln)
	// A watch can stay open across a partition, and a busy export may need
	// more than one pass. Don't block acknowledgments on host cleanup.
	go wait.UntilWithContext(ctx, func(ctx context.Context) {
		if err := a.reconcileCephAttachments(ctx); err != nil {
			log.Printf("reconcile Ceph attachments: %v", err)
		}
	}, 15*time.Second)
	sel := hostLabel + "=" + a.host
	res := a.dc.Resource(opGVR)
	for {
		list, err := res.List(ctx, metav1.ListOptions{LabelSelector: sel})
		if err != nil {
			log.Printf("list operations: %v", err)
			time.Sleep(5 * time.Second)
			continue
		}
		for i := range list.Items {
			a.consider(ctx, &list.Items[i], true)
		}
		w, err := res.Watch(ctx, metav1.ListOptions{LabelSelector: sel, ResourceVersion: list.GetResourceVersion()})
		if err != nil {
			log.Printf("watch operations: %v", err)
			time.Sleep(5 * time.Second)
			continue
		}
		for ev := range w.ResultChan() {
			if o, ok := ev.Object.(*unstructured.Unstructured); ok && (ev.Type == watch.Added || ev.Type == watch.Modified) {
				a.consider(ctx, o, false)
			}
		}
		w.Stop()
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// reconcileCephAttachments removes exports whose generation is gone.
// Each host command takes its flock and verifies the attachment once more.
func (a *agent) reconcileCephAttachments(ctx context.Context) error {
	var legacyErr error
	if a.incus != nil {
		legacyErr = a.reconcileLegacy(ctx)
	}
	return errors.Join(legacyErr, a.reconcileRecords(ctx), a.recoverCephExports(ctx))
}
func (a *agent) reconcileRecords(ctx context.Context) error {
	dir := a.attachmentDir
	if dir == "" {
		dir = "/run/volctl/attachments"
	}
	base := filepath.Join(dir, a.owner)
	pools, err := os.ReadDir(base)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	active, err := a.listAttachments(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for _, pool := range pools {
		if !pool.IsDir() || !argOK.MatchString(pool.Name()) {
			continue
		}
		files, err := os.ReadDir(filepath.Join(base, pool.Name()))
		if err != nil {
			failures = append(failures, err)
			continue
		}
		for _, file := range files {
			id := file.Name()
			if !validID(id) {
				continue
			}
			data, err := os.ReadFile(filepath.Join(base, pool.Name(), id))
			if os.IsNotExist(err) {
				continue
			} // concurrent detach
			if err != nil {
				failures = append(failures, err)
				continue
			}
			f := strings.Fields(string(data))
			if len(f) != 3 || !argOK.MatchString(f[2]) || !argOK.MatchString(f[0]) || !argOK.MatchString(f[1]) {
				failures = append(failures, fmt.Errorf("invalid attachment record %s", id))
				continue
			}
			if active[f[0]] {
				continue
			}
			cmd := a.hostCommand(ctx, pool.Name(), "csi-reconcile-attachment", id, f[0], f[1], f[2])
			if err := a.runReconcileAttachment(ctx, cmd, f[0], id, f[2]); err != nil {
				failures = append(failures, fmt.Errorf("%s: %w", id, err))
			}
		}
	}
	return errors.Join(failures...)
}

func (a *agent) listAttachments(ctx context.Context) (map[string]bool, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	list, err := a.dc.Resource(storagev1.SchemeGroupVersion.WithResource("volumeattachments")).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	if list.GetContinue() != "" {
		return nil, fmt.Errorf("incomplete attachment inventory")
	}
	// UIDs are unique. Single-server pools don't set a serving host.
	active := make(map[string]bool, len(list.Items))
	for _, va := range list.Items {
		active[string(va.GetUID())] = true
	}
	return active, nil
}

func (a *agent) hostCommand(ctx context.Context, pool string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, a.volctl[0], append(append([]string{}, a.volctl[1:]...), args...)...)
	cmd.Env = append(os.Environ(), "VOLCTL_SELECT="+pool, "VOLCTL_OWNER="+a.owner, "VOLCTL_ENVIRONMENT="+a.environment)
	return cmd
}

// consider starts a new operation; at startup it also fails ones a previous agent left running.
func (a *agent) consider(ctx context.Context, o *unstructured.Unstructured, startup bool) {
	if h, _, _ := unstructured.NestedString(o.Object, "spec", "host"); h != a.host {
		return
	}
	phase, _, _ := unstructured.NestedString(o.Object, "status", "phase")
	a.mu.Lock()
	busy := a.inflight[o.GetName()]
	a.mu.Unlock()
	switch {
	case busy || phase == phaseDone || phase == phaseFailed:
		return
	case phase == phaseRunning:
		if startup {
			a.finish(ctx, o, "", fmt.Errorf("agent restarted while this operation ran"), 0)
		}
		return
	}
	a.mu.Lock()
	a.inflight[o.GetName()] = true
	a.mu.Unlock()
	go func() {
		defer func() { a.mu.Lock(); delete(a.inflight, o.GetName()); a.mu.Unlock() }()
		a.execute(ctx, o)
	}()
}

func (a *agent) setStatus(ctx context.Context, o *unstructured.Unstructured, st map[string]any) error {
	for i := 0; i < 5; i++ {
		cur, err := a.dc.Resource(opGVR).Get(ctx, o.GetName(), metav1.GetOptions{})
		if err != nil {
			return err
		}
		old, _, _ := unstructured.NestedMap(cur.Object, "status")
		if old == nil {
			old = map[string]any{}
		}
		for k, v := range st {
			old[k] = v
		}
		_ = unstructured.SetNestedMap(cur.Object, old, "status")
		if _, err = a.dc.Resource(opGVR).UpdateStatus(ctx, cur, metav1.UpdateOptions{}); err == nil {
			return nil
		}
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("update status of %s failed", o.GetName())
}

func (a *agent) finish(ctx context.Context, o *unstructured.Unstructured, out string, err error, n int64) {
	st := map[string]any{"phase": phaseDone, "output": truncate(out, 256<<10), "error": "",
		"finishedAt": time.Now().UTC().Format(time.RFC3339)}
	if n > 0 {
		st["bytes"] = n
	}
	if err != nil {
		st["phase"], st["error"] = phaseFailed, truncate(err.Error(), 16<<10)
	}
	if e := a.setStatus(ctx, o, st); e != nil {
		log.Printf("%s: %v", o.GetName(), e)
	}
	log.Printf("%s: %s %v", o.GetName(), st["phase"], err)
}

func (a *agent) execute(ctx context.Context, o *unstructured.Unstructured) {
	args, _, _ := unstructured.NestedStringSlice(o.Object, "spec", "args")
	mode, _, _ := unstructured.NestedString(o.Object, "spec", "stream", "mode")
	peer, _, _ := unstructured.NestedString(o.Object, "spec", "stream", "peer")
	token, _, _ := unstructured.NestedString(o.Object, "spec", "stream", "token")
	pool, _, _ := unstructured.NestedString(o.Object, "spec", "pool")
	if pool != "" && !argOK.MatchString(pool) {
		a.finish(ctx, o, "", fmt.Errorf("refused pool %q", pool), 0)
		return
	}
	if len(args) == 0 || !agentAllowed[args[0]] {
		a.finish(ctx, o, "", fmt.Errorf("volctl subcommand not allowed: %v", args), 0)
		return
	}
	for _, x := range args {
		if !argOK.MatchString(x) {
			a.finish(ctx, o, "", fmt.Errorf("refused argument %q", x), 0)
			return
		}
	}
	if (args[0] == "send") != (mode == "send") || (args[0] == "recv") != (mode == "recv") {
		a.finish(ctx, o, "", fmt.Errorf("send/recv must come with a matching stream"), 0)
		return
	}
	log.Printf("%s: volctl %s", o.GetName(), strings.Join(args, " "))
	var ch chan net.Conn
	if mode == "recv" { // registered before Running: the requester starts the sender on Running
		if len(token) < 32 {
			a.finish(ctx, o, "", fmt.Errorf("stream token too short"), 0)
			return
		}
		ch = make(chan net.Conn, 1)
		a.mu.Lock()
		a.pending[token] = ch
		a.mu.Unlock()
		defer func() { a.mu.Lock(); delete(a.pending, token); a.mu.Unlock() }()
	}
	if err := a.setStatus(ctx, o, map[string]any{"phase": phaseRunning, "startedAt": time.Now().UTC().Format(time.RFC3339)}); err != nil {
		log.Printf("%s: %v", o.GetName(), err)
		return
	}
	if a.environment != "" {
		if pool == "" {
			a.finish(ctx, o, "", fmt.Errorf("environment host agent requires a pool"), 0)
			return
		}
		// This exact metadata operation checks scope in the helper without
		// initializing Ceph. check-environment would open the other pool.
		if args[0] != "locate-zfs-attachment" {
			check := a.hostCommand(ctx, pool, "check-environment", a.environment)
			if out, err := check.CombinedOutput(); err != nil {
				a.finish(ctx, o, "", fmt.Errorf("environment check: %s: %w", strings.TrimSpace(string(out)), err), 0)
				return
			}
		}
	}
	if args[0] == "failover-status" || args[0] == "audit-mappings" {
		out, err := a.failoverStatus(ctx, pool, args[0] == "audit-mappings")
		a.finish(ctx, o, out, err, 0)
		return
	}
	guarded := args[0] == "attach" || args[0] == "detach"
	if guarded {
		args[0] = "csi-" + args[0]
	}
	cmd := a.hostCommand(ctx, pool, args...)
	if guarded {
		out, err := a.runAttachment(ctx, cmd, o, args)
		a.finish(ctx, o, out, err, 0)
		return
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	switch mode {
	case "":
		err := cmd.Run()
		a.finish(ctx, o, stdout.String(), cmdErr(err, &stderr), 0)
	case "recv":
		n, err := a.recv(ctx, o, cmd, &stderr, ch)
		a.finish(ctx, o, stdout.String(), err, n)
	case "send":
		n, err := a.send(ctx, o, cmd, &stderr, peer, token)
		a.finish(ctx, o, "", err, n)
	}
}

func cmdErr(err error, stderr *bytes.Buffer) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%v: %s", err, strings.TrimSpace(stderr.String()))
}

// --- streams --------------------------------------------------------------------------------

func (a *agent) accept(ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			log.Printf("accept: %v", err)
			time.Sleep(time.Second)
			continue
		}
		go func() {
			_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
			br := bufio.NewReader(io.LimitReader(c, 256))
			line, err := br.ReadString('\n')
			tok := strings.TrimSpace(line)
			a.mu.Lock()
			ch := a.pending[tok]
			delete(a.pending, tok)
			a.mu.Unlock()
			if err != nil || tok == "" || ch == nil || br.Buffered() > 0 {
				log.Printf("stream from %s refused (no matching transfer)", c.RemoteAddr())
				c.Close()
				return
			}
			_ = c.SetReadDeadline(time.Time{})
			ch <- c
		}()
	}
}

type counter struct{ n atomic.Int64 }

func (c *counter) Write(p []byte) (int, error) { c.n.Add(int64(len(p))); return len(p), nil }

// progress publishes the byte count every few seconds while a transfer runs.
func (a *agent) progress(ctx context.Context, o *unstructured.Unstructured, c *counter) func() {
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				_ = a.setStatus(ctx, o, map[string]any{"bytes": c.n.Load()})
			}
		}
	}()
	return func() { close(done) }
}

func (a *agent) recv(ctx context.Context, o *unstructured.Unstructured, cmd *exec.Cmd, stderr *bytes.Buffer, ch chan net.Conn) (int64, error) {
	var c net.Conn
	select {
	case c = <-ch:
	case <-time.After(10 * time.Minute):
		return 0, fmt.Errorf("no sender connected within 10 minutes")
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	defer c.Close()
	cnt := &counter{}
	stop := a.progress(ctx, o, cnt)
	defer stop()
	cmd.Stdin = io.TeeReader(c, cnt)
	err := cmdErr(cmd.Run(), stderr)
	// tell the sender how it ended: its own success depends on ours
	if err != nil {
		fmt.Fprintf(c, "err %s\n", strings.ReplaceAll(err.Error(), "\n", " "))
	} else {
		fmt.Fprint(c, "ok\n")
	}
	return cnt.n.Load(), err
}

func (a *agent) send(ctx context.Context, o *unstructured.Unstructured, cmd *exec.Cmd, stderr *bytes.Buffer, peer, token string) (int64, error) {
	if _, _, err := net.SplitHostPort(peer); err != nil {
		return 0, fmt.Errorf("bad peer %q", peer)
	}
	c, err := net.DialTimeout("tcp", peer, 15*time.Second)
	if err != nil {
		return 0, err
	}
	defer c.Close()
	if _, err := fmt.Fprintf(c, "%s\n", token); err != nil {
		return 0, err
	}
	cnt := &counter{}
	stop := a.progress(ctx, o, cnt)
	defer stop()
	cmd.Stdout = io.MultiWriter(c, cnt)
	if err := cmdErr(cmd.Run(), stderr); err != nil {
		return cnt.n.Load(), err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.CloseWrite()
	}
	_ = c.SetReadDeadline(time.Now().Add(30 * time.Minute)) // receiver may still be flushing
	ack, _ := bufio.NewReader(c).ReadString('\n')
	if strings.TrimSpace(ack) != "ok" {
		return cnt.n.Load(), fmt.Errorf("receiver: %s", strings.TrimSpace(strings.TrimPrefix(ack, "err ")))
	}
	return cnt.n.Load(), nil
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…(truncated)"
	}
	return s
}
