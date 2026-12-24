package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// The host holds its normal flock between writing "locked" and completing
// the command. An agent exit or failed check closes stdin without permission.
func (a *agent) runAttachment(ctx context.Context, cmd *exec.Cmd, o *unstructured.Unstructured, args []string) (string, error) {
	ann := o.GetAnnotations()
	name, uid := ann[attachmentName], ann[attachmentUID]
	if name == "" || uid == "" || len(args) != 3 {
		return "", fmt.Errorf("missing attachment generation or node identity")
	}
	localDetach := a.incus != nil && args[0] == "csi-detach" && args[2] == a.incus.node.hostnqn
	if localDetach {
		defer a.incus.mu.lock(args[1])()
	}
	return runLocked(cmd, uid+" "+name, func() (string, error) {
		decision, err := a.attachmentDecision(ctx, name, uid, args[0], args[2])
		if err != nil || decision != "run" || !localDetach {
			return decision, err
		}
		pool, _, _ := unstructured.NestedString(o.Object, "spec", "pool")
		if filepath.Base(pool) != pool || !incusVolumeID.MatchString(args[1]) {
			return decision, nil
		}
		data, err := os.ReadFile(filepath.Join(a.attachmentDir, a.owner, pool, args[1]))
		if os.IsNotExist(err) {
			return decision, nil
		}
		if err != nil {
			return "", err
		}
		if strings.TrimSpace(string(data)) != uid+" "+args[2]+" "+name {
			return "", fmt.Errorf("attachment generation changed for %s", args[1])
		}
		return decision, a.incus.retireLocal(ctx, args[1], func() error {
			d, err := a.attachmentDecision(ctx, name, uid, args[0], args[2])
			if err != nil {
				return err
			}
			if d != "run" {
				return fmt.Errorf("attachment changed")
			}
			return nil
		})
	})
}

func (a *agent) present(ctx context.Context, name, uid string) (bool, error) {
	return a.attachmentPresent(ctx, name, uid, false)
}

func (a *agent) attachmentPresent(ctx context.Context, name, uid string, audit bool) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	va, err := a.dc.Resource(storagev1.SchemeGroupVersion.WithResource("volumeattachments")).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if va.GetName() != name || va.GetUID() == "" {
		return false, fmt.Errorf("incomplete attachment %s", name)
	}
	// A deleting attachment still protects a busy export from cleanup, but
	// cannot count as a clean mapping when returning a host to service.
	return string(va.GetUID()) == uid && (!audit || va.GetDeletionTimestamp() == nil), nil
}

func (a *agent) runReconcileAttachment(ctx context.Context, cmd *exec.Cmd, uid, id, name string) error {
	if a.incus != nil {
		defer a.incus.mu.lock(id)()
	}
	_, err := runLocked(cmd, uid, func() (string, error) {
		active, err := a.present(ctx, name, uid)
		if err != nil || active {
			return "skip", err
		}
		if a.incus != nil {
			err = a.incus.retireLocal(ctx, id, func() error {
				active, err := a.present(ctx, name, uid)
				if err != nil {
					return err
				}
				if active {
					return fmt.Errorf("attachment %s still present", name)
				}
				return nil
			})
		}
		return "run", err
	})
	return err
}

func runLocked(cmd *exec.Cmd, uid string, check func() (string, error)) (string, error) {
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		return "", err
	}
	defer in.Close()
	out, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	if err = cmd.Start(); err != nil {
		return "", err
	}
	reader := bufio.NewReader(out)
	line, err := reader.ReadString('\n')
	if err != nil || line != "locked\n" {
		in.Close()
		out.Close()
		cmd.Wait()
		return "", fmt.Errorf("host did not confirm attachment lock: %s", stderr.String())
	}
	decision, checkErr := check()
	if checkErr == nil {
		_, checkErr = fmt.Fprintln(in, decision, uid)
	}
	in.Close()
	result, readErr := io.ReadAll(reader)
	err = cmd.Wait()
	if checkErr != nil {
		return "", checkErr
	}
	if readErr != nil {
		return "", readErr
	}
	return string(result), cmdErr(err, &stderr)
}

func (a *agent) attachmentDecision(ctx context.Context, name, uid, command, node string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	va, err := a.dc.Resource(storagev1.SchemeGroupVersion.WithResource("volumeattachments")).Get(ctx, name, metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("check attachment %s: %w", name, err)
	}
	detach := command == "csi-detach"
	if err != nil || string(va.GetUID()) != uid {
		if detach {
			return "skip", nil
		}
		return "", fmt.Errorf("obsolete attachment %s", name)
	}
	if (va.GetDeletionTimestamp() != nil) != detach || va.GetAnnotations()[attachmentNodeID] != node {
		return "", fmt.Errorf("attachment %s no longer matches %s for %s", name, command, node)
	}
	return "run", nil
}
