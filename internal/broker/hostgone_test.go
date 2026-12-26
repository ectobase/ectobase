// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"context"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
)

// The broker drops a computelet's hold on a network grant copy only if its host is gone
// and central answers that the grant is gone.
func TestTheHoldOfAGoneHost(t *testing.T) {
	ctx := context.Background()
	ref := &runtimev1alpha1.CellObjectReference{Name: "cell-a", UID: "u-cell"}
	grant := func(uid types.UID, finalizers ...string) *runtimev1alpha1.NetworkAttachment {
		return &runtimev1alpha1.NetworkAttachment{
			ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e5.eth0", UID: uid, Finalizers: finalizers, DeletionTimestamp: &metav1.Time{Time: time.Now()},
				Labels: map[string]string{runtimev1alpha1.LabelCell: "cell-a"}},
			Spec: runtimev1alpha1.NetworkAttachmentSpec{InstanceName: "web.e5", InstanceUID: "c-inst", Interface: "eth0", Epoch: 5, CellRef: ref},
		}
	}
	original := func(uid types.UID) *runtimev1alpha1.NetworkAttachment {
		return grant(uid, runtimev1alpha1.FinalizerNetworkProvider)
	}
	host := func(uid types.UID) *runtimev1alpha1.Host {
		return &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: uid}}
	}
	for _, tt := range []struct {
		name string
		// central is the grant that central has, cached the one that the broker's
		// cache of it shows, if they differ.
		central, cached *runtimev1alpha1.NetworkAttachment
		unreachable     bool
		host            *runtimev1alpha1.Host
		own             bool
		held            bool
	}{
		{name: "central's grant is gone"},
		{name: "central has another grant of that name", central: original("c-later")},
		{name: "the Host was made anew", host: host("a-uid-2")},
		{name: "central has the grant", central: original("c-eth0"), held: true},
		{name: "central has the grant, which the cache does not show yet", central: original("c-eth0"), cached: original("c-later"), held: true},
		{name: "central does not answer", unreachable: true, held: true},
		{name: "the Host is there: it lets go itself", host: host("a-uid"), held: true},
		{name: "a grant of the cell's own", own: true, held: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// Held, so that it stays for the broker to see.
			inst := &runtimev1alpha1.MachineInstance{
				ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.e5", UID: "c-inst", Labels: map[string]string{runtimev1alpha1.LabelCell: "cell-a"},
					Finalizers: []string{"test.ectobase.dev/held"}, DeletionTimestamp: &metav1.Time{Time: time.Now()}},
				Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: "m"}, Epoch: 5, CellRef: ref}}
			copied := grant("cell-eth0", runtimev1alpha1.FinalizerComputelet)
			copied.Labels[runtimev1alpha1.LabelCentralUID], copied.Labels[runtimev1alpha1.LabelHost] = "c-eth0", "a"
			copied.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: "a-uid"}
			if tt.own {
				copied.Spec.AssignmentRef = &runtimev1alpha1.GrantAssignmentReference{Name: "web.e5", UID: "c-inst", GrantUID: "c-base"}
			}
			has := func(na *runtimev1alpha1.NetworkAttachment) client.WithWatch {
				if na == nil {
					return fakeCell(inst.DeepCopy())
				}
				return fakeCell(inst.DeepCopy(), na.DeepCopy())
			}
			if tt.cached == nil {
				tt.cached = tt.central
			}
			central := has(tt.cached)
			live := interceptor.NewClient(has(tt.central), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, o ...client.GetOption) error {
				if _, ok := obj.(*runtimev1alpha1.NetworkAttachment); ok && tt.unreachable {
					return apierrors.NewServerTimeout(runtimev1alpha1.Resource("networkattachments"), "get", 1)
				}
				return c.Get(ctx, key, obj, o...)
			}})
			objs := []client.Object{copied}
			if tt.host != nil {
				objs = append(objs, tt.host)
			}
			cell := fakeCell(objs...)
			r := &broker.Reconciler{Central: central, CentralReader: live, Pool: cell, PoolReader: cell, CellName: "cell-a"}
			_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(inst)})
			if (err != nil) != tt.unreachable {
				t.Errorf("the pass ended with %v", err)
			}
			err = cell.Get(ctx, client.ObjectKeyFromObject(copied), &runtimev1alpha1.NetworkAttachment{})
			if client.IgnoreNotFound(err) != nil {
				t.Fatal(err)
			}
			if held := err == nil; held != tt.held {
				t.Errorf("held: %t, want %t", held, tt.held)
			}
		})
	}
}
