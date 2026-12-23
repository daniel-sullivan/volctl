package main

import (
	"context"
	"fmt"
	"log"
	"os"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type kube struct {
	cs  kubernetes.Interface
	dyn dynamic.Interface
}

// kubeClients uses the pod's service account, or $KUBECONFIG when run by hand.
func kubeClients() *kube {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		cfg, err = clientcmd.BuildConfigFromFlags("", os.Getenv("KUBECONFIG"))
	}
	if err != nil {
		log.Fatalf("kubernetes config: %v", err)
	}
	// A single host operation needs create/get/watch/delete on the caller
	// and two get/status pairs on the agent. Allow a burst of independent
	// probes and their replies to fit inside the four-second probe budget.
	cfg.QPS, cfg.Burst = 400, 800
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		log.Fatal(err)
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		log.Fatal(err)
	}
	return &kube{cs: cs, dyn: dyn}
}

func nodeIP(kc *kube, name string) string {
	n, err := kc.cs.CoreV1().Nodes().Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		log.Fatalf("node %s: %v", name, err)
	}
	for _, a := range n.Status.Addresses {
		if a.Type == corev1.NodeInternalIP {
			return a.Address
		}
	}
	log.Fatalf("node %s has no InternalIP", name)
	return ""
}

func everything() labels.Selector { return labels.Everything() }

// nodeServerResolver maps the CSI node identity to the physical agent recorded
// on its Kubernetes Node. Ambiguous or missing identities fail closed.
func nodeServerResolver(cs kubernetes.Interface, label string) func(context.Context, string) (string, error) {
	return func(ctx context.Context, id string) (string, error) {
		if label == "" {
			return "", fmt.Errorf("node host label is not configured")
		}
		list, err := cs.StorageV1().CSINodes().List(ctx, metav1.ListOptions{})
		if err != nil {
			return "", fmt.Errorf("list CSI nodes: %w", err)
		}
		name := ""
		for _, n := range list.Items {
			for _, d := range n.Spec.Drivers {
				if d.Name == driverName && d.NodeID == id {
					if name != "" {
						return "", fmt.Errorf("node identity %s is ambiguous", id)
					}
					name = n.Name
				}
			}
		}
		if name == "" {
			return "", fmt.Errorf("node identity %s is not registered", id)
		}
		n, err := cs.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return "", fmt.Errorf("get node %s: %w", name, err)
		}
		host := n.Labels[label]
		if host == "" || !argOK.MatchString(host) {
			return "", fmt.Errorf("node %s has no valid %s label", name, label)
		}
		return host, nil
	}
}
