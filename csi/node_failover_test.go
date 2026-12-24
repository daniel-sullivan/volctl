package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

type failoverCluster struct {
	*nodeFailover
	t            *testing.T
	phase, audit string
	reports      map[string]failoverReport
	slow, late   bool
}

func newFailoverCluster(t *testing.T) *failoverCluster {
	dc := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	ops := &opClient{dc: dc}
	k := fake.NewSimpleClientset()
	hosts := map[string]*volctl{}
	c := &controller{kube: k, backends: map[string]*volctl{}, servers: map[string]map[string]*volctl{"pool": hosts}}
	f := &failoverCluster{t: t, nodeFailover: &nodeFailover{controller: c, pool: "pool", label: "host", delay: time.Minute}, reports: map[string]failoverReport{}, audit: "clean"}
	for _, h := range []string{"a", "b", "c"} {
		hosts[h] = &volctl{node: h, name: "pool", ops: ops}
		f.reports[h] = failoverReport{Images: map[string][]uint64{"vol-ab": {7}}, Local: map[string]uint64{}}
		n := &v1.Node{ObjectMeta: metav1.ObjectMeta{Name: h, UID: types.UID(h), ResourceVersion: "1", Labels: map[string]string{"host": h}}}
		n.Status.Conditions = []v1.NodeCondition{{Type: v1.NodeReady, Status: v1.ConditionTrue}}
		if h == "c" {
			n.Status.Conditions[0].Status = v1.ConditionUnknown
		}
		if _, err := k.CoreV1().Nodes().Create(t.Context(), n, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	f.reports["a"].Local["vol-ab"] = 7
	c.backends["pool"] = hosts["a"]
	seq := 0
	dc.PrependReactor("create", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
		obj := a.(ktesting.CreateAction).GetObject().(*unstructured.Unstructured)
		seq++
		obj.SetName(fmt.Sprintf("op-%d", seq))
		obj.SetUID(types.UID(obj.GetName()))
		obj.SetResourceVersion("1")
		h := obj.GetLabels()[hostLabel]
		args, _, _ := unstructured.NestedStringSlice(obj.Object, "spec", "args")
		switch args[0] {
		case "locate-zfs-attachment":
			if h != "c" {
				t.Fatal("wrong candidate")
			}
		case "failover-status":
			b, err := json.Marshal(f.reports[h])
			if err != nil {
				t.Fatal(err)
			}
			obj.Object["status"] = map[string]any{"phase": phaseDone, "output": string(b)}
		case "audit-mappings":
			if h != "c" {
				t.Fatal("audited wrong host")
			}
			obj.Object["status"] = map[string]any{"phase": phaseDone, "output": f.audit}
		default:
			t.Fatalf("unexpected op %v", args)
		}
		return false, nil, nil
	})
	dc.PrependReactor("get", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.(ktesting.GetAction).GetName() != f.pending {
			return false, nil, nil
		}
		if f.slow {
			return true, nil, context.DeadlineExceeded
		}
		if f.phase != "" {
			return true, &unstructured.Unstructured{Object: map[string]any{"status": map[string]any{"phase": f.phase}}}, nil
		}
		return false, nil, nil
	})
	dc.PrependReactor("delete", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
		del := a.(ktesting.DeleteAction)
		p := del.GetDeleteOptions().Preconditions
		if p != nil && p.ResourceVersion != nil {
			if p.UID == nil || string(*p.UID) != f.pending || p.ResourceVersion == nil || *p.ResourceVersion != "1" {
				t.Fatal("unguarded claim race")
			}
			if f.late {
				return true, nil, errors.New("claim conflict")
			}
		}
		return false, nil, nil
	})
	return f
}
func (f *failoverCluster) node(name string) *v1.Node {
	n, err := f.kube.CoreV1().Nodes().Get(f.t.Context(), name, metav1.GetOptions{})
	if err != nil {
		f.t.Fatal(err)
	}
	return n
}
func (f *failoverCluster) set(name string, status v1.ConditionStatus, taints ...v1.Taint) {
	n := f.node(name)
	n.Status.Conditions[0].Status = status
	n.Spec.Taints = append(n.Spec.Taints, taints...)
	if _, err := f.kube.CoreV1().Nodes().Update(f.t.Context(), n, metav1.UpdateOptions{}); err != nil {
		f.t.Fatal(err)
	}
}
func (f *failoverCluster) check(marked, failed bool) {
	f.t.Helper()
	err := f.reconcile(f.t.Context())
	if (err != nil) != failed {
		f.t.Fatalf("reconcile error=%v, want failure=%t", err, failed)
	}
	if got := slices.ContainsFunc(f.node("c").Spec.Taints, ourMarker); got != marked {
		f.t.Fatalf("marker=%t want %t", got, marked)
	}
}

func TestNodeFailover(t *testing.T) {
	for _, tc := range []string{"dead", "empty pool", "watch survives partition", "live agent", "restart while ready", "living kubelet", "slow API", "Ceph unavailable", "two silent", "leader changes", "late claim", "retired", "foreign taint", "survivor silent", "inconsistent reports", "leadership lost", "node recreated"} {
		t.Run(tc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFailoverCluster(t)
				f.check(false, false)
				time.Sleep(59 * time.Second)
				f.check(false, false)
				time.Sleep(time.Second)
				switch tc {
				case "dead":
					f.check(true, false)
					time.Sleep(10 * time.Minute)
					f.check(true, false)
					other := v1.Taint{Key: "maintenance", Effect: v1.TaintEffectNoSchedule}
					f.set("c", v1.ConditionTrue, other)
					f.audit = "obsolete UID"
					f.check(true, true)
					f.audit = ""
					f.check(true, true)
					f.audit = "clean"
					f.check(false, false)
					if ts := f.node("c").Spec.Taints; len(ts) != 1 || ts[0] != other {
						t.Fatalf("lost unrelated taint: %v", ts)
					}
				case "empty pool":
					f.reset()
					for h := range f.reports {
						f.reports[h] = failoverReport{Images: map[string][]uint64{}, Local: map[string]uint64{}}
					}
					f.check(false, false)
					time.Sleep(time.Minute)
					f.check(true, false)
				case "watch survives partition":
					for _, r := range f.reports {
						r.Images["vol-bb"] = []uint64{8}
					}
					f.check(false, true)
					time.Sleep(10 * time.Minute)
					f.check(false, true)
					for _, r := range f.reports {
						r.Images["vol-bb"] = []uint64{}
					}
					f.check(false, false)
					time.Sleep(time.Minute)
					f.check(true, false)
				case "live agent":
					f.phase = phaseRunning
					f.check(false, false)
					time.Sleep(10 * time.Minute)
					f.check(false, false)
				case "restart while ready":
					f.set("c", v1.ConditionTrue)
					f.check(false, false)
					time.Sleep(10 * time.Minute)
					f.check(false, false)
				case "living kubelet":
					f.set("c", v1.ConditionFalse)
					f.check(false, false)
				case "slow API":
					f.slow = true
					f.check(false, true)
					f.slow = false
					f.check(false, false)
				case "Ceph unavailable":
					delete(f.reports, "a")
					f.check(false, true)
				case "two silent":
					f.set("b", v1.ConditionUnknown)
					f.check(false, false)
				case "leader changes":
					f.nodeFailover = &nodeFailover{controller: f.controller, label: f.label, pool: f.pool, delay: f.delay}
					f.check(false, false)
					time.Sleep(time.Minute)
					f.check(true, false)
				case "late claim":
					f.late = true
					f.check(false, true)
				case "retired":
					if err := f.kube.CoreV1().Nodes().Delete(t.Context(), "c", metav1.DeleteOptions{}); err != nil {
						t.Fatal(err)
					}
					if err := f.reconcile(t.Context()); err != nil || f.pending != "" {
						t.Fatalf("retirement: %v", err)
					}
				case "foreign taint":
					foreign := v1.Taint{Key: v1.TaintNodeOutOfService, Value: "nodeshutdown", Effect: v1.TaintEffectNoExecute}
					f.set("c", v1.ConditionUnknown, foreign)
					f.check(false, false)
					f.set("c", v1.ConditionTrue)
					f.check(false, false)
					if ts := f.node("c").Spec.Taints; len(ts) != 1 || ts[0] != foreign {
						t.Fatal("changed operator taint")
					}
				case "survivor silent":
					dc := f.backends[f.pool].ops.dc.(*dynamicfake.FakeDynamicClient)
					dc.PrependReactor("get", "volctloperations", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, context.DeadlineExceeded })
					f.check(false, true)
				case "inconsistent reports":
					f.reports["a"].Images["vol-aa"] = []uint64{}
					f.check(false, true)
				case "leadership lost":
					ctx, cancel := context.WithCancel(t.Context())
					cancel()
					if f.reconcile(ctx) == nil || slices.ContainsFunc(f.node("c").Spec.Taints, ourMarker) {
						t.Fatal("former leader marked node")
					}
				case "node recreated":
					n := f.node("c")
					n.UID = "replacement"
					if _, err := f.kube.CoreV1().Nodes().Update(t.Context(), n, metav1.UpdateOptions{}); err != nil {
						t.Fatal(err)
					}
					f.check(false, false)
				}
			})
		})
	}
}

func TestFailoverIdentity(t *testing.T) {
	for _, tc := range []string{"duplicate host", "swapped hosts", "replaced probe", "changed arguments", "missing local watch"} {
		t.Run(tc, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFailoverCluster(t)
				f.check(false, false)
				time.Sleep(time.Minute)
				switch tc {
				case "duplicate host", "swapped hosts":
					f.check(true, false)
					f.set("c", v1.ConditionTrue)
					relabel := func(name, host string) {
						n := f.node(name)
						n.Labels[f.label] = host
						if _, err := f.kube.CoreV1().Nodes().Update(t.Context(), n, metav1.UpdateOptions{}); err != nil {
							t.Fatal(err)
						}
					}
					relabel("c", "a")
					if tc == "swapped hosts" {
						relabel("a", "c")
					}
					f.check(true, false)
				case "replaced probe", "changed arguments":
					dc := f.backends[f.pool].ops.dc.(*dynamicfake.FakeDynamicClient)
					pending := f.pending
					dc.PrependReactor("get", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
						if a.(ktesting.GetAction).GetName() != pending {
							return false, nil, nil
						}
						o, err := dc.Tracker().Get(opGVR, "", pending)
						if err != nil {
							t.Fatal(err)
						}
						op := o.(*unstructured.Unstructured)
						if tc == "replaced probe" {
							op.SetUID("new")
						} else {
							_ = unstructured.SetNestedStringSlice(op.Object, []string{"list"}, "spec", "args")
						}
						return true, op, nil
					})
					dc.PrependReactor("delete", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
						del := a.(ktesting.DeleteAction)
						if del.GetName() != pending {
							return false, nil, nil
						}
						p := del.GetDeleteOptions().Preconditions
						if p == nil || p.UID == nil || string(*p.UID) != pending {
							t.Fatal("unprotected deletion of replacement")
						}
						return true, nil, errors.New("UID conflict")
					})
					f.check(false, true)
					if f.pending != "" {
						t.Fatal("observation survived identity change")
					}
				case "missing local watch":
					for _, r := range f.reports {
						clear(r.Images)
					}
					f.check(false, true)
				}
			})
		})
	}
}

func TestAgentFailoverReport(t *testing.T) {
	d := t.TempDir()
	a := &agent{owner: "owner", sysRBD: d + "/devices", attachmentDir: d + "/state", volctl: []string{"sh", "-c", "cat " + d + "/result"}}
	put := func(path, data string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	for k, v := range map[string]string{"pool": "pool", "pool_ns": "", "name": "vol-ab", "client_id": "client1544544", "current_snap": "-"} {
		put(filepath.Join(a.sysRBD, "1", k), v)
	}
	put(d+"/result", "{\"image\":\"vol-ab\",\"clients\":[1544544]}\ncomplete\n")
	out, err := a.failoverStatus(t.Context(), "pool", false)
	var report failoverReport
	if err != nil || json.Unmarshal([]byte(out), &report) != nil || report.Local["vol-ab"] != 1544544 || !slices.Equal(report.Images["vol-ab"], []uint64{1544544}) {
		t.Fatalf("%s %v", out, err)
	}
	put(d+"/result", "")
	if _, err := a.failoverStatus(t.Context(), "pool", false); err == nil {
		t.Fatal("missing inventory accepted")
	}
	if _, err := a.failoverStatus(t.Context(), "pool", true); err == nil {
		t.Fatal("unrecorded client accepted")
	}
	if err := os.RemoveAll(a.sysRBD); err != nil {
		t.Fatal(err)
	}
	if result, err := a.failoverStatus(t.Context(), "pool", true); result != "clean" || err != nil {
		t.Fatalf("%q %v", result, err)
	}
}
