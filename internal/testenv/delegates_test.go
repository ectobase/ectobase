// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// TestHoldCountsOnceItReturns: a pass that began before Hold does not release a grant that
// is deleted after Hold returned.
func TestHoldCountsOnceItReturns(t *testing.T) {
	ctx := context.Background()
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e1.eth0", Finalizers: []string{runtimev1alpha1.FinalizerNetworkProvider, runtimev1alpha1.FinalizerDelegation}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{Interface: "eth0", PluginRef: &runtimev1alpha1.NetworkPluginReference{Name: "net"},
			Delegation: &runtimev1alpha1.EpochDelegation{UpToEpoch: 2}},
	}
	began, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	c := fake.NewClientBuilder().WithScheme(CellScheme()).WithObjects(na).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
			once.Do(func() { close(began); <-resume }) // the pass has read what is held
			return c.List(ctx, l, opts...)
		},
	}).Build()
	d := &Delegates{c: c, provider: c, plugins: []string{"net"}, stopped: map[string]bool{"net": true}}

	passed, held := make(chan error, 1), make(chan struct{})
	go func() { passed <- d.pass(ctx) }()
	<-began
	go func() {
		defer close(held)
		d.Hold(func(s DelegateStep, _ client.Object) bool { return s == StepRelease })
		if err := c.Delete(ctx, na.DeepCopy()); err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-held: // Hold did not wait for the pass
	case <-time.After(100 * time.Millisecond):
	}
	close(resume)
	if err := <-passed; err != nil {
		t.Fatal(err)
	}
	<-held
	if err := d.pass(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(na), na); err != nil {
		t.Fatal(err)
	}
	if na.DeletionTimestamp.IsZero() || !controllerutil.ContainsFinalizer(na, runtimev1alpha1.FinalizerNetworkProvider) {
		t.Errorf("finalizers %v: the grant was released although that is held", na.Finalizers)
	}
}
