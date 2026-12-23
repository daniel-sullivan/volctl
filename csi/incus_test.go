package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestIncusValidation(t *testing.T) {
	t.Parallel()
	s := &incusService{guests: map[string]bool{"guest-a": true}, backends: []incusBackend{{pool: "dev"}}}
	for _, tc := range []struct {
		name  string
		req   incusRequest
		valid bool
	}{
		{"valid", incusRequest{Volume: "vol-ab12", Guest: "guest-a", Pool: "dev"}, true},
		{"path traversal", incusRequest{Volume: "vol-ab/../../x", Guest: "guest-a", Pool: "dev"}, false},
		{"other guest", incusRequest{Volume: "vol-ab12", Guest: "guest-b", Pool: "dev"}, false},
		{"other pool", incusRequest{Volume: "vol-ab12", Guest: "guest-a", Pool: "labs"}, false},
		{"filesystem", incusRequest{Volume: "vol-ab12", Guest: "guest-a", Pool: "dev", FSType: "xfs"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := s.validate(tc.req) == nil; got != tc.valid {
				t.Fatalf("valid = %t", got)
			}
		})
	}
}

func TestIncusVolumeEnvironmentAndMigration(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, output string
		want         bool
	}{
		{"matching", `[{"id":"vol-ab","environment":"dev","host":"nqn.host","state":"in-use"}]`, true},
		{"wrong environment", `[{"id":"vol-ab","environment":"labs","host":"nqn.host","state":"in-use"}]`, false},
		{"Ceph attachment", `[{"id":"vol-ab","environment":"dev","host":"nqn.host","state":"in-use","backend":"ceph"}]`, true},
		{"Ceph detach fenced", `[{"id":"vol-ab","environment":"dev","host":"nqn.host","state":"detaching","backend":"ceph"}]`, false},
		{"stale source before live", `[{"id":"vol-ab","environment":"dev","state":"migrated"},{"id":"vol-ab","environment":"dev","host":"nqn.host","state":"in-use"}]`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dc := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
			dc.PrependReactor("create", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
				obj := a.(ktesting.CreateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
				obj.SetName("operation")
				return true, obj, nil
			})
			dc.PrependReactor("get", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
				return true, &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "operation"}, "status": map[string]any{"phase": phaseDone, "output": tc.output}}}, nil
			})
			s := &incusService{environment: "dev", node: &node{hostnqn: "nqn.host"}, backends: []incusBackend{{pool: "src", host: "h"}}, ops: &opClient{dc: dc}}
			_, err := s.volumePool(context.Background(), incusRequest{Volume: "vol-ab"})
			if (err == nil) != tc.want {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestIncusSocketBindsGuest(t *testing.T) {
	t.Parallel()
	s := &incusService{guests: map[string]bool{"guest-a": true}, backends: nil}
	r := httptest.NewRequest(http.MethodPost, "/attach", strings.NewReader(`{"Volume":"vol-ab","Guest":"guest-b","Pool":"missing"}`))
	w := httptest.NewRecorder()
	s.serve("guest-a", w, r)
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "host attachment failed") {
		t.Fatalf("response %d %s", w.Code, w.Body.String())
	}
}

func TestLegacyDetachProbesMetadataBeforeSelectingPool(t *testing.T) {
	for _, tc := range []struct {
		name      string
		responses map[string]string
		want      string
	}{
		{"Ceph and ZFS", map[string]string{"ceph": "ceph", "zfs": "attached"}, "zfs"},
		{"duplicate ZFS refuses", map[string]string{"first": "attached", "second": "attached"}, ""},
		{"no match refuses", map[string]string{"first": "missing", "second": "missing"}, ""},
		{"no attached Ceph", map[string]string{"ceph": "ceph", "zfs": "missing"}, ""},
		{"two Ceph pools one attached", map[string]string{"a": "ceph", "b": "ceph-attached"}, "b"},
		{"ambiguous Ceph refuses", map[string]string{"a": "ceph", "b": "ceph"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dc := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
			var pool, operation string
			dc.PrependReactor("create", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
				o := a.(ktesting.CreateAction).GetObject().(*unstructured.Unstructured).DeepCopy()
				pool, _, _ = unstructured.NestedString(o.Object, "spec", "pool")
				args, _, _ := unstructured.NestedStringSlice(o.Object, "spec", "args")
				operation = strings.Join(args, " ")
				if operation != "locate-zfs-attachment vol-ab nqn.host" && operation != "list --id vol-ab --json" {
					t.Fatalf("unexpected route probe %v", args)
				}
				o.SetName("operation")
				return true, o, nil
			})
			dc.PrependReactor("get", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
				output := tc.responses[pool]
				if output == "ceph-attached" {
					output = "ceph"
				}
				if operation == "list --id vol-ab --json" {
					output = "[]"
					if tc.responses[pool] == "ceph-attached" {
						output = `[{"id":"vol-ab","host":"nqn.host","state":"in-use"}]`
					}
				}
				return true, &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": "operation"}, "status": map[string]any{"phase": phaseDone, "output": output}}}, nil
			})
			var backends []incusBackend
			for key := range tc.responses {
				backends = append(backends, incusBackend{pool: key, host: "h"})
			}
			s := &incusService{node: &node{hostnqn: "nqn.host"}, backends: backends, ops: &opClient{dc: dc}}
			got, err := s.detachPool(context.Background(), incusRequest{Volume: "vol-ab"})
			if got.Pool != tc.want || (err != nil) != (tc.want == "") {
				t.Fatalf("route=%q err=%v, want route %q", got.Pool, err, tc.want)
			}
		})
	}
}

func TestParseIDMap(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, input string
		want        idMap
		valid       bool
	}{
		{"guest map", "0 1196608 65536\n", idMap{1196608, 65536}, true},
		{"privileged", "0 0 4294967295", idMap{}, false},
		{"multiple ranges", "0 100000 65536\n65536 200000 65536", idMap{}, false},
		{"short range", "0 100000 100", idMap{}, false},
		{"overflow", "0 4294960000 65536", idMap{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := parseIDMap([]byte(tc.input))
			if (err == nil) != tc.valid || (err == nil && got != tc.want) {
				t.Fatalf("got %+v, %v", got, err)
			}
		})
	}
}

func TestLookupVolumeDevice(t *testing.T) {
	t.Parallel()
	r := incusRequest{Volume: "vol-ab"}
	for _, tc := range []struct {
		name    string
		devices map[string]map[string]string
		source  string
		valid   bool
	}{
		{"absent", map[string]map[string]string{}, "", true},
		{"present", map[string]map[string]string{"volctl-vol-ab": {"type": "disk", "source": "/run/view", "path": "/guest/vol-ab", "shift": "false"}}, "/run/view", true},
		{"nil response", nil, "", false},
		{"wrong path", map[string]map[string]string{"volctl-vol-ab": {"type": "disk", "source": "/run/view", "path": "/elsewhere", "shift": "false"}}, "", false},
		{"wrong shift", map[string]map[string]string{"volctl-vol-ab": {"type": "disk", "source": "/run/view", "path": "/guest/vol-ab", "shift": "true"}}, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := lookupVolumeDevice(tc.devices, r, "/guest")
			if (err == nil) != tc.valid || got != tc.source {
				t.Fatalf("got %q, %v", got, err)
			}
		})
	}
}

func TestRollbackAttachment(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, fail, want         string
		view, backing, connected bool
	}{
		{"full rollback", "", "view backing disconnect", true, true, true},
		{"before mapped view", "", "backing disconnect", false, true, true},
		{"view unmount fails", "view", "view", true, true, true},
		{"backing unmount fails", "backing", "view backing", true, true, true},
		{"disconnect fails", "disconnect", "view backing disconnect", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var calls []string
			step := func(name string) func() error {
				return func() error {
					calls = append(calls, name)
					if name == tc.fail {
						return fmt.Errorf("failed")
					}
					return nil
				}
			}
			err := rollbackAttachment(tc.view, tc.backing, tc.connected, step("view"), step("backing"), step("disconnect"))
			if got := strings.Join(calls, " "); got != tc.want || (err != nil) != (tc.fail != "") {
				t.Fatalf("calls %q error %v", got, err)
			}
		})
	}
}

func TestAttachRecoveryStateMachine(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                             string
		stale, orphanView, orphanBacking bool
		fail                             string
		wantErr                          bool
		want                             []string
	}{
		{name: "new attachment", want: []string{"connect", "cap", "mount", "map", "add"}},
		{name: "stale device", stale: true, want: []string{"remove", "connect", "cap", "mount", "map", "add"}},
		{name: "orphan mounts", orphanView: true, orphanBacking: true, want: []string{"unmount-view", "unmount-backing", "connect", "cap", "mount", "map", "add"}},
		{name: "add fails", fail: "add", wantErr: true, want: []string{"connect", "cap", "mount", "map", "add", "unmount-view", "unmount-backing", "disconnect"}},
		{name: "mapping fails", fail: "map", wantErr: true, want: []string{"connect", "cap", "mount", "map", "unmount-backing", "disconnect"}},
		{name: "rollback fails", fail: "unmount-view", wantErr: true, want: []string{"unmount-view"}, orphanView: true},
		{name: "uncertain add", fail: "uncertain", wantErr: true, want: []string{"connect", "cap", "mount", "map", "add"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			backends, err := parseIncusBackends("dev=a@192.0.2.1,dev=b@192.0.2.2")
			if err != nil {
				t.Fatal(err)
			}
			r := incusRequest{Guest: "guest", Volume: "vol-ab", Pool: "dev", ServingHost: "b", Traddr: "192.0.2.2"}
			s := &incusService{root: "/back", expose: "/expose", guestRoot: "/guest", guests: map[string]bool{"guest": true}, backends: backends}
			view, back := s.view(r), "/back/vol-ab"
			devices := tc.stale
			mounts := map[string]bool{view: tc.orphanView, back: tc.orphanBacking}
			var calls []string
			step := func(name string) error {
				calls = append(calls, name)
				if tc.fail == name {
					return fmt.Errorf("failed %s", name)
				}
				return nil
			}
			ops := attachmentOps{
				pool: func(context.Context, incusRequest) (incusBackend, error) {
					for _, b := range backends {
						if b.matches(r) {
							return b, nil
						}
					}
					return incusBackend{}, fmt.Errorf("unknown backend")
				},
				source: func(context.Context, incusRequest) (string, error) {
					if devices {
						return view, nil
					}
					return "", nil
				},
				maps: func(context.Context, string) (idMap, idMap, error) {
					return idMap{100000, 65536}, idMap{100000, 65536}, nil
				},
				mounted: func(p string) (bool, error) { return mounts[p], nil }, prepare: func(string) error { return nil },
				unmount: func(p string) error {
					name := "unmount-backing"
					if p == view {
						name = "unmount-view"
					}
					if err := step(name); err != nil {
						return err
					}
					mounts[p] = false
					return nil
				},
				connected: func(string) bool { return false }, connect: func(_ string, addr string) (string, error) {
					if addr != "192.0.2.2" {
						t.Fatalf("wrong backend %s", addr)
					}
					return "/dev/test", step("connect")
				}, disconnect: func(string) error { return step("disconnect") }, cap: func(string, string) error { return step("cap") },
				mountBacking: func(_, p, _ string) error {
					if err := step("mount"); err != nil {
						return err
					}
					mounts[p] = true
					return nil
				},
				mapView: func(_ context.Context, _, p string, _, _ idMap) error {
					if err := step("map"); err != nil {
						return err
					}
					mounts[p] = true
					return nil
				},
				device: func(_ context.Context, args ...string) error {
					action := args[2]
					err := step(action)
					if action == "remove" {
						devices = false
					}
					if action == "add" && tc.fail == "uncertain" {
						devices = true
						return fmt.Errorf("failed after add")
					}
					return err
				},
			}
			s.testOps = &ops
			err = s.attach(context.Background(), r)
			if (err != nil) != tc.wantErr {
				t.Fatalf("error %v", err)
			}
			if got := strings.Join(calls, ","); got != strings.Join(tc.want, ",") {
				t.Fatalf("calls %s want %s", got, strings.Join(tc.want, ","))
			}
		})
	}
}

func TestIncusRepeatedPoolRouting(t *testing.T) {
	if _, err := parseIncusBackends("dev=a@192.0.2.1,dev=a@192.0.2.2"); err == nil {
		t.Fatal("accepted duplicate pool and host")
	}
	backends, err := parseIncusBackends("dev=a@192.0.2.1,dev=b@192.0.2.2")
	if err != nil {
		t.Fatal(err)
	}
	s := &incusService{backends: backends, guests: map[string]bool{"guest": true}}
	req := incusRequest{Guest: "guest", Volume: "vol-ab", Pool: "dev"}
	if s.validate(req) == nil {
		t.Fatal("ambiguous pool accepted")
	}
	req.ServingHost = "a"
	req.Traddr = "192.0.2.2"
	if s.validate(req) == nil {
		t.Fatal("wrong address accepted")
	}
	req.ServingHost = "b"
	if err := s.validate(req); err != nil {
		t.Fatal(err)
	}
}
