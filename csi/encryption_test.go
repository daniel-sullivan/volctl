package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestEnvironmentArgs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, environment string
		want              []string
	}{
		{"plaintext", "", []string{"recv", "vol-abc"}},
		{"encrypted", "dev", []string{"recv", "vol-abc", "--environment", "dev"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := environmentArgs([]string{"recv", "vol-abc"}, tc.environment); !slices.Equal(got, tc.want) {
				t.Fatalf("environmentArgs() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestInvalidCreateEnvironment(t *testing.T) {
	t.Parallel()
	for _, env := range []string{"../dev", "Dev", "dev--labs", "-dev"} {
		t.Run(env, func(t *testing.T) {
			t.Parallel()
			c := &controller{defaultPool: "pool", backends: map[string]*volctl{"pool": {}}}
			_, err := c.CreateVolume(context.Background(), &csi.CreateVolumeRequest{
				Name: "test", Parameters: map[string]string{"environment": env},
				VolumeCapabilities: []*csi.VolumeCapability{{
					AccessType: &csi.VolumeCapability_Mount{Mount: &csi.VolumeCapability_MountVolume{}},
					AccessMode: &csi.VolumeCapability_AccessMode{Mode: csi.VolumeCapability_AccessMode_SINGLE_NODE_WRITER},
				}},
			})
			if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "encryption environment") {
				t.Fatalf("CreateVolume(%q) = %v", env, err)
			}
		})
	}
}

// Exercise the actual host command's ZFS argv without a kernel ZFS module or real datasets.
func TestHostEncryption(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, mapping, encryption, mark, want, wantErr string
		args                                           []string
	}{
		{"legacy send", "", "off", "-", "send -Lc -p pool/vols/vol-abc@base", "", []string{"send", "vol-abc", "base"}},
		{"raw full", "pool=dev", "aes-256-gcm", "dev", "send -Lc -w -p pool/vols/vol-abc@base", "", []string{"send", "vol-abc", "base", "--environment", "dev"}},
		{"raw incremental", "pool=dev", "aes-256-gcm", "dev", "send -Lc -w -p -i @base pool/vols/vol-abc@final", "", []string{"send", "vol-abc", "final", "--from", "base", "--props", "--environment", "dev"}},
		{"wrong destination", "pool=labs", "aes-256-gcm", "dev", "", "does not serve requested", []string{"check-environment", "dev"}},
		{"no downgrade", "pool=dev", "off", "dev", "", "plaintext dataset", []string{"send", "vol-abc", "base", "--environment", "dev"}},
		{"unstamped encryption", "", "aes-256-gcm", "-", "", "no volctl environment", []string{"send", "vol-abc", "base"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			stub := `#!/bin/sh
case "$1:$5" in
list:*) exit 0;;
get:encryption) printf '%s\n' "$TEST_ENCRYPTION";;
get:volctl:environment) printf '%s\n' "$TEST_ENVIRONMENT";;
get:volctl:owner) printf '%s\n' "cluster-a";;
send:*) printf '%s\n' "$*";;
*) exit 1;;
esac
`
			if err := os.WriteFile(filepath.Join(dir, "zfs"), []byte(stub), 0700); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), "../host/volctl", tc.args...)
			cmd.Env = append(os.Environ(), "PATH="+dir+":"+os.Getenv("PATH"), "VOLCTL_POOL=pool", "VOLCTL_POOLS=pool", "VOLCTL_SELECT=pool", "VOLCTL_ADDR=127.0.0.1",
				"VOLCTL_OWNER=cluster-a", "VOLCTL_ENCRYPTED_POOLS="+tc.mapping, "TEST_ENCRYPTION="+tc.encryption, "TEST_ENVIRONMENT="+tc.mark)
			out, err := cmd.CombinedOutput()
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(string(out), tc.wantErr) || strings.Contains(string(out), "send -Lc") {
					t.Fatalf("command = %q, %v, want error %q with no send", out, err, tc.wantErr)
				}
			} else if err != nil || strings.TrimSpace(string(out)) != tc.want {
				t.Fatalf("command = %q, %v, want %q", out, err, tc.want)
			}
		})
	}
}
