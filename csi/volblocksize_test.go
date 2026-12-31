package main

import (
	"context"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestVolblocksizeReachesTheHost(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, pool, class, size string
	}{
		{"default", "pool", "persistent", ""},
		{"large", "pool", "persistent", "128k"},
		{"scratch list", "pool@a", "scratch", "64k"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			storage, ops := newFakeStorage("a")
			c := zfsController(ops, []string{"a"}, claim("data", "1"))
			req := createRequest("pvc-uid-1")
			req.Parameters = map[string]string{"pool": tc.pool, "class": tc.class, "volblocksize": tc.size}
			if _, err := c.CreateVolume(context.Background(), req); err != nil {
				t.Fatal(err)
			}
			i := slices.Index(storage.args, "--volblocksize")
			if tc.size == "" && i >= 0 || tc.size != "" && (i < 0 || storage.args[i+1] != tc.size) {
				t.Fatalf("create %v, want volblocksize %q", storage.args, tc.size)
			}
		})
	}
}

func TestVolblocksizeRefusesOtherValues(t *testing.T) {
	t.Parallel()
	for _, size := range []string{"256k", "12k", "131072", "128K"} {
		storage, ops := newFakeStorage("a")
		c := zfsController(ops, []string{"a"}, claim("data", "1"))
		req := createRequest("pvc-uid-1")
		req.Parameters = map[string]string{"volblocksize": size}
		if _, err := c.CreateVolume(context.Background(), req); status.Code(err) != codes.InvalidArgument || len(storage.creates) != 0 {
			t.Fatalf("volblocksize %q: %v after %v", size, err, storage.creates)
		}
	}
}
