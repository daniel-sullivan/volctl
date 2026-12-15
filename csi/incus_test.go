package main

import (
	"context"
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
	s := &incusService{guests: map[string]bool{"guest-a": true}, backends: map[string]incusBackend{"dev": {}}}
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
			s := &incusService{environment: "dev", node: &node{hostnqn: "nqn.host"}, backends: map[string]incusBackend{"src": {host: "h"}}, ops: &opClient{dc: dc}}
			_, err := s.volumePool(context.Background(), incusRequest{Volume: "vol-ab"})
			if (err == nil) != tc.want {
				t.Fatalf("got %v", err)
			}
		})
	}
}

func TestIncusSocketBindsGuest(t *testing.T) {
	t.Parallel()
	s := &incusService{guests: map[string]bool{"guest-a": true}, backends: map[string]incusBackend{}}
	r := httptest.NewRequest(http.MethodPost, "/attach", strings.NewReader(`{"Volume":"vol-ab","Guest":"guest-b","Pool":"missing"}`))
	w := httptest.NewRecorder()
	s.serve("guest-a", w, r)
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "unknown pool") {
		t.Fatalf("response %d %s", w.Code, w.Body.String())
	}
}
