package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	mount "k8s.io/mount-utils"
)

func TestIncusPublishAndUnpublish(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		consumers int
	}{
		{"single consumer", 1},
		{"two consumers", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			source := filepath.Join(root, "vol-ab")
			fake := mount.NewFakeMounter([]mount.MountPoint{{Device: "/dev/test", Path: source}})
			var mu sync.Mutex
			var calls []string
			var requests []incusRequest
			listener, err := net.Listen("unix", filepath.Join(root, "host.sock"))
			if err != nil {
				t.Fatal(err)
			}
			server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request incusRequest
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				mu.Lock()
				calls = append(calls, r.URL.Path)
				requests = append(requests, request)
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			})}
			go server.Serve(listener)
			t.Cleanup(func() { server.Close() })
			n := &node{incusEndpoint: listener.Addr().String(), incusGuest: "guest", incusRoot: root, m: &mount.SafeFormatAndMount{Interface: fake}}
			caps, err := n.NodeGetCapabilities(context.Background(), &csi.NodeGetCapabilitiesRequest{})
			if err != nil || len(caps.GetCapabilities()) != 0 {
				t.Fatalf("Incus capabilities: %v, %v", caps, err)
			}
			capability := &csi.VolumeCapability{AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{MountFlags: []string{"dev"}}}, AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER}}
			for i := range tc.consumers {
				target := filepath.Join(root, string(rune('a'+i)))
				_, err = n.NodePublishVolume(context.Background(), &csi.NodePublishVolumeRequest{VolumeId: "vol-ab", TargetPath: target, VolumeCapability: capability, PublishContext: map[string]string{"pool": "dev"}})
				if err != nil {
					t.Fatal(err)
				}
			}
			mu.Lock()
			if len(requests) != tc.consumers || len(requests[0].MountFlags) != 1 || requests[0].MountFlags[0] != "dev" {
				t.Errorf("attach requests did not preserve mount flags: %+v", requests)
			}
			mu.Unlock()
			for i := range tc.consumers {
				target := filepath.Join(root, string(rune('a'+i)))
				_, err = n.NodeUnpublishVolume(context.Background(), &csi.NodeUnpublishVolumeRequest{VolumeId: "vol-ab", TargetPath: target})
				if err != nil {
					t.Fatal(err)
				}
				mu.Lock()
				detaches := 0
				for _, call := range calls {
					if call == "/detach" {
						detaches++
					}
				}
				mu.Unlock()
				want := 0
				if i == tc.consumers-1 {
					want = 1
				}
				if detaches != want {
					t.Fatalf("after unpublish %d: got %d detaches, want %d", i, detaches, want)
				}
			}
		})
	}
}
