package main

// VolctlOperation: one volctl command for one host, requested through the Kubernetes API.
// The requester (CSI controller, migrator) creates it; the host's agent runs it and writes
// status; the requester reads the result and deletes it. RBAC and a ValidatingAdmissionPolicy
// (an RBAC manifest, deployment-specific) let each agent answer only
// operations addressed to its own host.

import (
	"context"
	"fmt"
	"strings"
	"time"

	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
)

var opGVR = schema.GroupVersionResource{Group: "volctl.yatabe.network", Version: "v1alpha1", Resource: "volctloperations"}

const (
	hostLabel      = "volctl.yatabe.network/host"
	attachmentName = "volctl.io/attachment-name"
	attachmentUID  = "volctl.io/attachment-uid"
	phaseRunning   = "Running"
	phaseDone      = "Succeeded"
	phaseFailed    = "Failed"
	streamPort     = "4421"
	opDefaultWait  = 10 * time.Minute // volume operations queue behind disk writes
)

// stream describes the data half of a transfer: a recv op accepts one connection carrying
// token; a send op dials peer and presents it.
type stream struct {
	Mode  string // send | recv
	Peer  string // send: receiver's ip:port
	Token string
}

type opClient struct{ dc dynamic.Interface }

type opResult struct {
	Phase, Output, Error string
	Bytes                int64
}

// opFailed is a host's answer that a command failed, as opposed to no answer.
type opFailed string

func (e opFailed) Error() string { return string(e) }

func (c *opClient) create(ctx context.Context, host, pool string, args []string, st *stream) (string, error) {
	return c.submit(ctx, host, pool, args, st, nil)
}

func (c *opClient) submit(ctx context.Context, host, pool string, args []string, st *stream, va *storagev1.VolumeAttachment) (string, error) {
	got, err := c.submitObject(ctx, host, pool, args, st, va)
	if err != nil {
		return "", err
	}
	return got.GetName(), nil
}

func (c *opClient) submitObject(ctx context.Context, host, pool string, args []string, st *stream, va *storagev1.VolumeAttachment) (*unstructured.Unstructured, error) {
	for _, a := range args {
		if !argOK.MatchString(a) {
			return nil, fmt.Errorf("refusing volctl argument %q", a)
		}
	}
	spec := map[string]any{"host": host, "args": toAny(args)}
	if pool != "" {
		spec["pool"] = pool
	}
	if st != nil {
		spec["stream"] = map[string]any{"mode": st.Mode, "peer": st.Peer, "token": st.Token}
	}
	o := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "volctl.yatabe.network/v1alpha1",
		"kind":       "VolctlOperation",
		"metadata": map[string]any{
			"generateName": host + "-" + args[0] + "-",
			"labels":       map[string]any{hostLabel: host},
		},
		"spec": spec,
	}}
	if va != nil {
		if va.Name == "" || va.UID == "" {
			return nil, fmt.Errorf("missing VolumeAttachment generation")
		}
		o.SetAnnotations(map[string]string{attachmentName: va.Name, attachmentUID: string(va.UID)})
	}
	got, err := c.dc.Resource(opGVR).Create(ctx, o, metav1.CreateOptions{})
	if err != nil {
		return nil, fmt.Errorf("create operation for %s: %w", host, err)
	}
	return got, nil
}

func resultOf(o *unstructured.Unstructured) opResult {
	r := opResult{}
	r.Phase, _, _ = unstructured.NestedString(o.Object, "status", "phase")
	r.Output, _, _ = unstructured.NestedString(o.Object, "status", "output")
	r.Error, _, _ = unstructured.NestedString(o.Object, "status", "error")
	r.Bytes, _, _ = unstructured.NestedInt64(o.Object, "status", "bytes")
	return r
}

// wait blocks until the operation reaches one of phases (or finishes), or ctx ends.
func (c *opClient) wait(ctx context.Context, name string, phases ...string) (opResult, error) {
	return c.waitUntil(ctx, name, nil, phases...)
}

func (c *opClient) waitUntil(ctx context.Context, name string, unclaimed <-chan time.Time, phases ...string) (opResult, error) {
	want := func(p string) bool {
		if p == phaseDone || p == phaseFailed {
			return true
		}
		for _, w := range phases {
			if p == w {
				return true
			}
		}
		return false
	}
	for {
		cur, err := c.dc.Resource(opGVR).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return opResult{}, err
		}
		if r := resultOf(cur); want(r.Phase) {
			return r, nil
		}
		w, err := c.dc.Resource(opGVR).Watch(ctx, metav1.ListOptions{
			FieldSelector: "metadata.name=" + name, ResourceVersion: cur.GetResourceVersion()})
		if err != nil {
			return opResult{}, err
		}
	watching:
		for {
			var ev watch.Event
			var ok bool
			select {
			case <-unclaimed:
				w.Stop()
				return opResult{}, nil // no acknowledgment yet; caller rechecks
			case <-ctx.Done():
				w.Stop()
				return opResult{}, fmt.Errorf("operation %s: %w", name, ctx.Err())
			case ev, ok = <-w.ResultChan():
				if !ok {
					break watching
				}
			}
			if ev.Type == watch.Error {
				w.Stop()
				return opResult{}, fmt.Errorf("watch operation %s failed", name)
			}
			if ev.Type == watch.Deleted {
				w.Stop()
				return opResult{}, fmt.Errorf("operation %s was deleted", name)
			}
			if o, ok := ev.Object.(*unstructured.Unstructured); ok {
				if r := resultOf(o); want(r.Phase) {
					w.Stop()
					return r, nil
				}
			}
		}
		w.Stop()
		if ctx.Err() != nil {
			return opResult{}, fmt.Errorf("operation %s: %w", name, ctx.Err())
		}
		// watch closed by the server: re-read and watch again
	}
}

func (c *opClient) remove(name string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = c.dc.Resource(opGVR).Delete(ctx, name, metav1.DeleteOptions{})
}

// A detach is acknowledged before the agent waits on storage or host
// locks. Never infer host death from an API error or an RPC deadline.
func (c *opClient) detach(ctx context.Context, host, pool string, va *storagev1.VolumeAttachment, id, node string, shared bool) error {
	if !shared {
		_, err := c.runOperation(ctx, host, pool, va, "detach", id, node)
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, opDefaultWait)
	defer cancel()
	name, err := c.submit(ctx, host, pool, []string{"detach", id, node}, nil, va)
	if err != nil {
		return err
	}
	// Leave room in external-attacher's 15s RPC for inventory and API cleanup.
	// A claimed request may be stuck in Ceph even though Kubernetes works.
	r, err := c.waitUntil(ctx, name, time.After(6*time.Second))
	if err == nil && r.Phase == "" {
		res := c.dc.Resource(opGVR)
		op, getErr := res.Get(ctx, name, metav1.GetOptions{})
		if getErr != nil {
			c.remove(name)
			return getErr
		}
		r = resultOf(op)
		if r.Phase == "" || r.Phase == phaseRunning {
			// Race a late agent claim atomically. A conflict means retry;
			// only krbd can fence the old client on subsequent publish.
			uid, rv := op.GetUID(), op.GetResourceVersion()
			if uid == "" || rv == "" || op.GetAnnotations()[attachmentUID] != string(va.UID) {
				return fmt.Errorf("cannot identify pending detach %s", name)
			}
			return res.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}})
		}
	}
	defer c.remove(name)
	if err != nil {
		return fmt.Errorf("%s: detach %s: %w", host, id, err)
	}
	if r.Phase != phaseDone {
		return fmt.Errorf("%s: detach %s: %s", host, id, r.Error)
	}
	return nil
}

// run executes one volctl command for pool on host and returns its stdout.
func (c *opClient) run(ctx context.Context, host, pool string, args ...string) (string, error) {
	return c.runOperation(ctx, host, pool, nil, args...)
}

func (c *opClient) runOperation(ctx context.Context, host, pool string, va *storagev1.VolumeAttachment, args ...string) (string, error) {
	// Give lists the caller's entire budget. Background scans still need a bound.
	if _, bounded := ctx.Deadline(); !bounded || args[0] != "list" {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opDefaultWait)
		defer cancel()
	}
	name, err := c.submit(ctx, host, pool, args, nil, va)
	if err != nil {
		return "", err
	}
	defer func() {
		if args[0] == "list" || args[0] == "locate-zfs-attachment" {
			// Cleanup can outlive the probe deadline; do not hold the controller lock for it.
			go c.remove(name)
		} else {
			c.remove(name)
		}
	}()
	r, err := c.wait(ctx, name)
	if err != nil {
		return "", fmt.Errorf("%s: volctl %s: %w (is volctl-agent on %s running?)", host, strings.Join(args, " "), err, host)
	}
	if r.Phase != phaseDone {
		return "", opFailed(fmt.Sprintf("%s: volctl %s: %s", host, strings.Join(args, " "), r.Error))
	}
	return strings.TrimSpace(r.Output), nil
}

func toAny(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}
