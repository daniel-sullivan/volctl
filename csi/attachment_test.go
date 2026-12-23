package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	csi "github.com/container-storage-interface/spec/lib/go/csi"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	ktesting "k8s.io/client-go/testing"
)

// The parent kills this controller in the fake API create handler after the
// operation has crossed the process boundary, before the controller gets a reply.
func TestControllerChild(t *testing.T) {
	backend, action := os.Getenv("VOLCTL_TEST_BACKEND"), os.Getenv("VOLCTL_TEST_ACTION")
	if backend == "" {
		t.Skip("subprocess only")
	}
	storage, ops := newFakeStorage("a", "b")
	va := drainAttachment("old")
	if action == "detach" {
		now := metav1.Now()
		va.DeletionTimestamp = &now
		va.Status.Attached = true
		va.Finalizers = []string{"external-attacher/test"}
	}
	if backend == "ceph" {
		va.Annotations[servingHostAnnotation] = "b"
		storage.hosts["a"].ceph, storage.hosts["b"].ceph = true, true
		storage.hosts["a"].vols["vol-ab"] = &fakeVol{state: "available"}
	}
	storage.hosts["b"].vols["vol-ab"] = &fakeVol{state: "in-use", host: "nqn.old"}
	pv := &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: "pv"}}
	pv.Spec.CSI = &corev1.CSIPersistentVolumeSource{Driver: driverName, VolumeHandle: "vol-ab"}
	n := &storagev1.CSINode{ObjectMeta: metav1.ObjectMeta{Name: va.Spec.NodeName}, Spec: storagev1.CSINodeSpec{Drivers: []storagev1.CSINodeDriver{{Name: driverName, NodeID: "nqn.reinstalled"}}}}
	c := zfsController(ops, []string{"a", "b"}, pv, va, n)
	ops.dc.(*dynamicfake.FakeDynamicClient).PrependReactor("create", "volctloperations", func(a ktesting.Action) (bool, runtime.Object, error) {
		o := a.(ktesting.CreateAction).GetObject().(*unstructured.Unstructured)
		args, _, _ := unstructured.NestedStringSlice(o.Object, "spec", "args")
		if args[0] != action {
			return false, nil, nil
		}
		o.SetName(action)
		if err := json.NewEncoder(os.Stdout).Encode(o); err != nil {
			panic(err)
		}
		io.Copy(io.Discard, os.Stdin)
		panic("parent exited before killing controller")
	})
	if action == "detach" {
		_, err := c.ControllerUnpublishVolume(t.Context(), &csi.ControllerUnpublishVolumeRequest{VolumeId: "vol-ab", NodeId: "nqn.reinstalled"})
		t.Fatalf("unexpected detach return: %v", err)
	}
	_, err := c.ControllerPublishVolume(t.Context(), &csi.ControllerPublishVolumeRequest{VolumeId: "vol-ab", NodeId: "nqn.old", VolumeCapability: createRequest("x").VolumeCapabilities[0]})
	t.Fatalf("unexpected publish return: %v", err)
}

func interruptedOperation(t *testing.T, backend, action string) *unstructured.Unstructured {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestControllerChild$")
	cmd.Env = append(os.Environ(), "VOLCTL_TEST_BACKEND="+backend, "VOLCTL_TEST_ACTION="+action)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	op := &unstructured.Unstructured{}
	decodeErr := json.NewDecoder(out).Decode(op)
	killErr := cmd.Process.Kill()
	waitErr := cmd.Wait()
	if decodeErr != nil || killErr != nil || waitErr == nil {
		t.Fatalf("receive: %v; kill: %v; wait: %v", decodeErr, killErr, waitErr)
	}
	args, _, _ := unstructured.NestedStringSlice(op.Object, "spec", "args")
	host, _, _ := unstructured.NestedString(op.Object, "spec", "host")
	if host != "b" || strings.Join(args, " ") != action+" vol-ab nqn.old" || op.GetAnnotations()[attachmentUID] != "old-uid" {
		t.Fatalf("wrong queued operation: %v", op)
	}
	return op
}

// Run the agent with the production host dispatch and flock. Replace only
// the device commands; neither real storage nor administrator access is needed.
func TestControllerCrash(t *testing.T) {
	for _, backend := range []string{"ceph", "zfs"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			attach := interruptedOperation(t, backend, "attach")
			detach := interruptedOperation(t, backend, "detach")
			dir := t.TempDir()
			trace := filepath.Join(dir, "trace")
			t.Setenv("TRACE", trace)
			t.Setenv("VOLCTL_ADDR", "127.0.0.1")
			t.Setenv("VOLCTL_POOLS", "pool")
			t.Setenv("VOLCTL_CONFIG_FILE", filepath.Join(dir, "missing"))
			t.Setenv("VOLCTL_CONFIG_DIR", dir)
			write := func(name, body string) {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0700); err != nil {
					t.Fatal(err)
				}
			}
			for _, name := range []string{"volctl", "volctl-ceph"} {
				body, err := os.ReadFile("../host/" + name)
				if err != nil {
					t.Fatal(err)
				}
				src := strings.Replace(string(body), "LOCK=/var/lock/volctl.lock", "LOCK="+dir+"/lock", 1)
				if name == "volctl-ceph" {
					src += "\nceph_attach() { echo attach >> \"$TRACE\"; }\nceph_detach() { echo detach >> \"$TRACE\"; }\n"
				}
				write(name, src)
			}
			write("volctl-crypto", "cmd_attach() { echo attach >> \"$TRACE\"; }\ncmd_detach() { echo detach >> \"$TRACE\"; }\nvolume_crypto_check() { :; }")
			if backend == "ceph" {
				t.Setenv("VOLCTL_CEPH_POOLS", "pool=owner:env")
				if err := os.MkdirAll(filepath.Join(dir, "ceph/pool"), 0700); err != nil {
					t.Fatal(err)
				}
				write("ceph/pool/ceph.conf", "")
				write("ceph/pool/keyring", "")
				write("stat", "#!/bin/sh\necho 0:600\n")
				t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
			}
			scheme := runtime.NewScheme()
			if err := storagev1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			dc := dynamicfake.NewSimpleDynamicClient(scheme)
			a := agent{dc: dc, host: "b", owner: "owner", volctl: []string{filepath.Join(dir, "volctl")}}
			if backend == "ceph" {
				a.environment = "env"
			}
			var current *storagev1.VolumeAttachment
			dc.PrependReactor("get", "volumeattachments", func(action ktesting.Action) (bool, runtime.Object, error) {
				if err := exec.CommandContext(ctx, "flock", "-sn", filepath.Join(dir, "lock.vol-ab"), "true").Run(); err == nil {
					t.Fatal("attachment read outside lock")
				}
				// A concurrent stage/recovery uses the same lock across pools
				// and owners. It can proceed on any other subsystem.
				other := agent{lockPath: filepath.Join(dir, "lock")}
				if release, err := other.lockVolume("vol-ab"); err == nil {
					release()
					t.Fatal("same-volume stage interleaved with attachment check")
				}
				release, err := other.lockVolume("vol-cd")
				if err != nil {
					t.Fatalf("unrelated volume blocked: %v", err)
				}
				release()
				if exec.CommandContext(ctx, "flock", "-n", other.lockPath, "true").Run() == nil {
					t.Fatal("pool sweep raced attachment")
				}
				if current == nil {
					return false, nil, nil
				}
				data, err := runtime.DefaultUnstructuredConverter.ToUnstructured(current)
				return true, &unstructured.Unstructured{Object: data}, err
			})
			run := func(op *unstructured.Unstructured, name, phase string) {
				t.Helper()
				o := op.DeepCopy()
				o.SetName(name)
				if _, err := dc.Resource(opGVR).Create(ctx, o, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
				a.execute(ctx, o)
				got, err := dc.Resource(opGVR).Get(ctx, name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if r := resultOf(got); r.Phase != phase {
					t.Fatalf("%s: %+v", name, r)
				}
			}
			current = drainAttachment("old")
			now := metav1.Now()
			current.DeletionTimestamp = &now
			run(detach, "retry-detach", phaseDone)
			run(attach, "late-during-deletion", phaseFailed)
			current = nil
			run(attach, "late-after-delete", phaseFailed)
			run(detach, "already-detached", phaseDone)
			current = drainAttachment("old") // same name and NQN; new UID
			current.UID = "replacement"
			fresh := attach.DeepCopy()
			ann := fresh.GetAnnotations()
			ann[attachmentUID] = "replacement"
			fresh.SetAnnotations(ann)
			run(fresh, "new-attach", phaseDone)
			run(detach, "late-detach", phaseDone)
			run(attach, "late-attach", phaseFailed)
			b, err := os.ReadFile(trace)
			if err != nil || string(b) != "detach\nattach\n" {
				t.Fatalf("device commands %q, %v", b, err)
			}
		})
	}
}

func TestReconcileAttachmentRechecksUnderHostLock(t *testing.T) {
	for _, tc := range []struct {
		name    string
		present bool
		want    string
	}{
		{"removed", false, "run uid-1"},
		{"still-present", true, "skip uid-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			trace := filepath.Join(dir, "trace")
			script := filepath.Join(dir, "host")
			body := "#!/bin/sh\nexec 9>\"$1\"\nflock 9\necho locked\nIFS= read -r decision\nprintf '%s' \"$decision\" >\"$2\"\n"
			if err := os.WriteFile(script, []byte(body), 0700); err != nil {
				t.Fatal(err)
			}
			scheme := runtime.NewScheme()
			if err := storagev1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			dc := dynamicfake.NewSimpleDynamicClient(scheme)
			dc.PrependReactor("get", "volumeattachments", func(action ktesting.Action) (bool, runtime.Object, error) {
				if err := exec.Command("flock", "-n", filepath.Join(dir, "lock"), "true").Run(); err == nil {
					t.Fatal("API check happened without the host lock")
				}

				if tc.present {
					va := drainAttachment("old")
					va.UID = "uid-1"
					va.Annotations[servingHostAnnotation] = "host-a"
					obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(va)
					if err != nil {
						t.Fatal(err)
					}
					return true, &unstructured.Unstructured{Object: obj}, nil
				}
				return false, nil, nil
			})
			a := &agent{host: "host-a", dc: dc}
			cmd := exec.CommandContext(t.Context(), script, filepath.Join(dir, "lock"), trace)
			if err := a.runReconcileAttachment(t.Context(), cmd, "uid-1", "vol-ab", "old"); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(trace)
			if err != nil || string(got) != tc.want {
				t.Fatalf("decision %q, error %v", got, err)
			}
		})
	}
}
