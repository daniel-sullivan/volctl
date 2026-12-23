package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os/exec"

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
	decision, checkErr := a.attachmentDecision(ctx, name, uid, args[0], args[2])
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

func (a *agent) runReconcileAttachment(ctx context.Context, cmd *exec.Cmd, uid string) error {
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err = cmd.Start(); err != nil {
		return err
	}
	reader := bufio.NewReader(out)
	line, err := reader.ReadString('\n')
	if err == nil && line == "locked\n" {
		list, e := a.dc.Resource(storagev1.SchemeGroupVersion.WithResource("volumeattachments")).List(ctx, metav1.ListOptions{})
		if e != nil {
			err = e
		} else {
			decision := "run"
			for _, va := range list.Items {
				if string(va.GetUID()) == uid && va.GetAnnotations()[servingHostAnnotation] == a.host {
					decision = "skip"
					break
				}
			}
			_, err = fmt.Fprintln(in, decision, uid)
		}
	} else if err == nil {
		err = fmt.Errorf("host did not confirm lock")
	}
	in.Close()
	_, _ = io.Copy(io.Discard, reader)
	waitErr := cmd.Wait()
	if err != nil {
		return err
	}
	return cmdErr(waitErr, &stderr)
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
