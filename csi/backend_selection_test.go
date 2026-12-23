package main

import (
	"context"
	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestNodeServerResolver(t *testing.T) {
	t.Parallel()
	const label = "example.org/physical-host"
	node := func(name, id string) runtime.Object {
		return &storagev1.CSINode{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: storagev1.CSINodeSpec{Drivers: []storagev1.CSINodeDriver{{Name: driverName, NodeID: id}}}}
	}
	for _, tc := range []struct {
		name, id, label string
		objects         []runtime.Object
		want            string
		fail            bool
	}{
		{"mapped", "nqn.node", label, []runtime.Object{node("guest", "nqn.node"), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "guest", Labels: map[string]string{label: "host-9c"}}}}, "host-9c", false},
		{"missing registration", "nqn.missing", label, nil, "", true},
		{"ambiguous identity", "nqn.node", label, []runtime.Object{node("one", "nqn.node"), node("two", "nqn.node")}, "", true},
		{"missing label", "nqn.node", label, []runtime.Object{node("guest", "nqn.node"), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "guest"}}}, "", true},
		{"unconfigured label", "nqn.node", "", nil, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := nodeServerResolver(fake.NewSimpleClientset(tc.objects...), tc.label)(context.Background(), tc.id)
			if (err != nil) != tc.fail || got != tc.want {
				t.Fatalf("got %q, error %v; want %q, failure %v", got, err, tc.want, tc.fail)
			}
		})
	}
}

func TestEmptyZFSAllowsMultipleAgents(t *testing.T) {
	dc := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())

	dc.PrependReactor("create", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
		o := a.(ktesting.CreateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
		v, _, _ := unstructured.NestedStringSlice(o.Object, "spec", "args")
		args := strings.Join(v, " ")
		o.SetName(args)
		return true, o, nil
	})
	dc.PrependReactor("get", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
		args := a.(ktesting.GetAction).GetName()
		out := "[]"
		if strings.HasPrefix(args, "create ") {
			out = "vol-ab"
		}
		if strings.HasPrefix(args, "locate-zfs-attachment") {
			out = "missing"
		}
		if strings.HasPrefix(args, "list --claim ") && !strings.Contains(out, "\n") {
			if out == "[]" {
				out = "0\n" + out
			} else {
				out = "1\n" + out
			}
		}
		return true, &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "op"}, "status": map[string]any{"phase": phaseDone, "output": out}}}, nil
	})
	b := &volctl{name: "pool", node: "a", ops: &opClient{dc: dc}}
	c := &controller{defaultPool: "pool", backends: map[string]*volctl{"pool": b}, servers: map[string]map[string]*volctl{"pool": {"a": b, "b": b}}}
	_, err := c.CreateVolume(context.Background(), &csi.CreateVolumeRequest{Name: "test", VolumeCapabilities: []*csi.VolumeCapability{{AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}}, AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER}}}})
	if err != nil {
		t.Fatalf("create failed: %v", err)
	}
}

func TestQualifiedMigrationBackend(t *testing.T) {
	a := &volctl{name: "pool", node: "a"}
	b := &volctl{name: "pool", node: "b"}
	c := &controller{backends: map[string]*volctl{"pool": a}, servers: map[string]map[string]*volctl{"pool": {"a": a, "b": b}}}
	if c.migrationBackend("pool@b") != b || c.migrationBackend("pool@a") != a || c.migrationBackend("pool@missing") != nil {
		t.Fatal("qualified migration target does not select the requested host")
	}
}

func TestSharedZFSPoolPlacementAndDiscovery(t *testing.T) {
	dc := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	var createdOn string
	dc.PrependReactor("create", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
		o := a.(ktesting.CreateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
		v, _, _ := unstructured.NestedStringSlice(o.Object, "spec", "args")
		args := strings.Join(v, " ")
		host, _, _ := unstructured.NestedString(o.Object, "spec", "host")
		if strings.HasPrefix(args, "create ") {
			createdOn = host
		}
		o.SetName(host + ":" + args)
		return true, o, nil
	})
	dc.PrependReactor("get", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
		host, args, _ := strings.Cut(a.(ktesting.GetAction).GetName(), ":")
		out := "[]"
		if strings.HasPrefix(args, "locate-zfs-attachment") {
			out = "missing"
		}
		if strings.HasPrefix(args, "create ") {
			out = "vol-bb"
		}
		if strings.HasPrefix(args, "list --claim ") && host == "a" {
			out = "[{\"id\":\"vol-aa\",\"name\":\"existing\",\"size\":1073741824,\"state\":\"available\"}]"
		}
		if strings.HasPrefix(args, "list --") && host == "b" && createdOn != "" {
			out = "[{\"id\":\"vol-bb\",\"name\":\"new\",\"size\":1073741824,\"state\":\"available\"}]"
		}
		if strings.HasPrefix(args, "list --claim ") && !strings.Contains(out, "\n") {
			if out == "[]" {
				out = "0\n" + out
			} else {
				out = "1\n" + out
			}
		}
		return true, &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "op"}, "status": map[string]any{"phase": phaseDone, "output": out}}}, nil
	})
	a := &volctl{name: "pool", node: "a", ops: &opClient{dc: dc}}
	b := &volctl{name: "pool", node: "b", ops: a.ops}
	c := &controller{defaultPool: "pool", order: []string{"pool"}, backends: map[string]*volctl{"pool": a}, servers: map[string]map[string]*volctl{"pool": {"a": a, "b": b}}}
	req := &csi.CreateVolumeRequest{Name: "new", VolumeCapabilities: []*csi.VolumeCapability{{AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}}, AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER}}}}
	if _, err := c.CreateVolume(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if createdOn != "b" {
		t.Fatalf("volume created on %q, want b", createdOn)
	}
	got, _, err := c.locate(t.Context(), "vol-bb")
	if err != nil || got == nil || got.b.node != "b" {
		t.Fatalf("location = %+v, %v", got, err)
	}
	if _, err := c.CreateVolume(context.Background(), req); err != nil {
		t.Fatalf("retry: %v", err)
	}
}

func TestServingHostPersistsAcrossLabelChanges(t *testing.T) {
	pvName := "pv"
	client := fake.NewSimpleClientset(
		&corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: pvName}, Spec: corev1.PersistentVolumeSpec{PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: driverName, VolumeHandle: "vol-ab"}}}},
		drainAttachment("old"),
	)
	ctx := t.Context()
	for _, host := range []string{"host-a", "host-b"} {
		c := &controller{kube: client, nodeServer: func(context.Context, string) (string, error) { return host, nil }}
		va, err := c.attachment(ctx, "vol-ab", "nqn.old", true)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := c.saveServingHost(ctx, va, "nqn.old"); err != nil || got != "host-a" {
			t.Fatalf("save: %s %v", got, err)
		}
	}
	c := &controller{kube: client}
	va, err := c.attachment(ctx, "vol-ab", "nqn.old", false)
	if err != nil || va == nil || va.Annotations[servingHostAnnotation] != "host-a" {
		t.Fatalf("detach lookup: %v %v", va, err)
	}
}
