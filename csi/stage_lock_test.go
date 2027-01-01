package main

import (
	"context"
	"errors"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func TestStageLock(t *testing.T) {
	for _, tc := range []struct {
		name string
		want error
	}{
		{"released", nil}, {"cancelled", context.Canceled}, {"persistent", syscall.EWOULDBLOCK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := agent{lockPath: t.TempDir() + "/lock"}
			synctest.Test(t, func(t *testing.T) {
				held, err := tryLock(a.lockPath+".vol-ab", syscall.LOCK_EX)
				if err != nil {
					t.Fatal(err)
				}
				defer held.Close()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				result := make(chan error, 1)
				go func() {
					release, err := a.lockForStage(ctx, "vol-ab")
					if err == nil {
						release()
					}
					result <- err
				}()
				synctest.Wait()
				select {
				case <-result:
					t.Fatal("did not wait")
				default:
				}
				gate, err := tryLock(a.lockPath, syscall.LOCK_EX)
				if err != nil {
					t.Fatal(err)
				}
				gate.Close()
				start := time.Now()
				switch tc.name {
				case "released":
					held.Close()
				case "cancelled":
					cancel()
				}
				if err := <-result; !errors.Is(err, tc.want) {
					t.Fatalf("got %v, want %v", err, tc.want)
				}
				d := time.Since(start)
				if d > 2*time.Second || (tc.name == "cancelled" && d != 0) || (tc.name == "persistent" && d < time.Second) {
					t.Fatalf("waited %s", d)
				}
			})
		})
	}
}
