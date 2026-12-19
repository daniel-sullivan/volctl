package main

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
)

func TestNodeServerResolver(t *testing.T) {
	t.Parallel()
	const label = "example.org/physical-host"
	node := func(name, id string) runtime.Object {
		return &storagev1.CSINode{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: storagev1.CSINodeSpec{Drivers: []storagev1.CSINodeDriver{{Name: driverName, NodeID: id}}}}
	}
	for _, tc := range []struct {
		name, id, label string
		objects         []runtime.Object
		want            string
		fail            bool
	}{
		{"mapped", "nqn.node", label, []runtime.Object{node("guest", "nqn.node"), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "guest", Labels: map[string]string{label: "host-9c"}}}}, "host-9c", false},
		{"missing registration", "nqn.missing", label, nil, "", true},
		{"ambiguous identity", "nqn.node", label, []runtime.Object{node("one", "nqn.node"), node("two", "nqn.node")}, "", true},
		{"missing label", "nqn.node", label, []runtime.Object{node("guest", "nqn.node"), &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "guest"}}}, "", true},
		{"unconfigured label", "nqn.node", "", nil, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := nodeServerResolver(fake.NewSimpleClientset(tc.objects...), tc.label)(context.Background(), tc.id)
			if (err != nil) != tc.fail || got != tc.want {
				t.Fatalf("got %q, error %v; want %q, failure %v", got, err, tc.want, tc.fail)
			}
		})
	}
}
