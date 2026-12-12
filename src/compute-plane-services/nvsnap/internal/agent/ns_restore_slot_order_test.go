package agent

import (
	"context"
	corev1 "k8s.io/api/core/v1"
	"testing"
	"time"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/nscapture"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Complete given the placeholders out of slot order writes each
// registration for its own slot's pod (inSlotOrder). Review R4-1: exit 1
// on 05150c1c5.
func TestNSRestoreCompleteRegistersEachSlotsOwnPod(t *testing.T) {
	b := newCrossBed(t)
	view, ph, _ := b.collisionBed(t, "10.1.0.6")
	n := &nsCapture{a: b.a, c: b.c, cfg: nscapture.DefaultConfig()}
	listOrder := []*corev1.Pod{ph[2], ph[0], ph[1]}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	err := (&nsRestoreEngine{n: n, log: quietEntry()}).Complete(ctx, view, listOrder, time.Time{}, func(context.Context) (bool, error) { return true, nil })
	l, lerr := b.a.dynClient.Resource(dynamoWorkerMetadata).Namespace("a").List(ctx, metav1.ListOptions{})
	if lerr != nil {
		t.Fatal(lerr)
	}
	for _, o := range l.Items {
		for _, r := range o.GetOwnerReferences() {
			if r.Name != ph[2].Name {
				t.Errorf("registration %s is owned by %s, not the GPU worker %s (Complete err %v)", o.GetName(), r.Name, ph[2].Name, err)
			}
		}
	}
	t.Logf("Complete: %v; %d registrations", err, len(l.Items))
}
