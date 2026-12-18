package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestHostOwnerIsolation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, owner, want string
		args              []string
		fail              bool
	}{
		{"own snapshot", "cluster-a", "snapshot pool/vols/vol-abc@point", []string{"snapshot", "vol-abc", "point"}, false},
		{"foreign snapshot", "cluster-b", "not owned", []string{"snapshot", "vol-abc", "point"}, true},
		{"foreign detach", "cluster-b", "not owned", []string{"detach", "vol-abc"}, true},
		{"foreign delete", "cluster-b", "not owned", []string{"delete", "vol-abc", "--force"}, true},
		{"foreign send", "cluster-b", "not owned", []string{"send", "vol-abc", "point"}, true},
		{"foreign receive existing", "cluster-b", "not owned", []string{"recv", "vol-abc"}, true},
		{"unstamped", "-", "not owned", []string{"show", "vol-abc"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			stub := `#!/bin/sh
case "$1:$5" in
list:*) exit 0;;
get:volctl:owner) echo "$TEST_OWNER";;
snapshot:*) echo "$*";;
*) echo unexpected-operation >&2; exit 1;;
esac
`
			if err := os.WriteFile(filepath.Join(dir, "zfs"), []byte(stub), 0700); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), "../host/volctl", tc.args...)
			cmd.Env = append(os.Environ(), "PATH="+dir+":"+os.Getenv("PATH"), "VOLCTL_POOL=pool", "VOLCTL_POOLS=pool", "VOLCTL_SELECT=pool", "VOLCTL_ADDR=127.0.0.1", "VOLCTL_OWNER=cluster-a", "TEST_OWNER="+tc.owner)
			out, err := cmd.CombinedOutput()
			if (err != nil) != tc.fail || !strings.Contains(string(out), tc.want) || strings.Contains(string(out), "unexpected-operation") {
				t.Fatalf("output %q error %v", out, err)
			}
		})
	}
}

func TestHostListScopesNamesByOwner(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	stub := `#!/bin/sh
case "$1" in
list) printf "pool/vols/vol-aaa\t1024\t1\tpersistent\tavailable\t-\tpersistent\t1\t-\tsame-name\tnew\t-\tcluster-a\n"
      printf "pool/vols/vol-bbb\t1024\t1\tpersistent\tavailable\t-\tpersistent\t1\t-\tsame-name\tnew\t-\tcluster-b\n";;
*) exit 1;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "zfs"), []byte(stub), 0700); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ owner, want, forbidden string }{{"cluster-a", "vol-aaa", "vol-bbb"}, {"cluster-b", "vol-bbb", "vol-aaa"}} {
		t.Run(tc.owner, func(t *testing.T) {
			t.Parallel()
			cmd := exec.CommandContext(t.Context(), "../host/volctl", "list", "--json")
			cmd.Env = append(os.Environ(), "PATH="+dir+":"+os.Getenv("PATH"), "VOLCTL_POOL=pool", "VOLCTL_POOLS=pool", "VOLCTL_SELECT=pool", "VOLCTL_ADDR=127.0.0.1", "VOLCTL_OWNER="+tc.owner)
			out, err := cmd.CombinedOutput()
			if err != nil || !strings.Contains(string(out), tc.want) || strings.Contains(string(out), tc.forbidden) {
				t.Fatalf("output %q error %v", out, err)
			}
		})
	}
}
