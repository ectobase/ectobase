// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/fake"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// A host that can migrate live says that it is not Ready, and that it does not migrate
// live, while it does not have the CAs that its cell counts on. It goes on renewing its
// Lease: its VMs run. The number of a cell that cannot be read stays the last one read.
func TestAHostWithoutTheCellsCAsIsNotReady(t *testing.T) {
	const generation = "g1"
	scheme := runtime.NewScheme()
	if err := errors.Join(runtimev1alpha1.AddToScheme(scheme), coordinationv1.AddToScheme(scheme)); err != nil {
		t.Fatal(err)
	}
	machines := fake.NewMachineRuntime()
	conn := fake.Serve(t, machines.Register)
	cell := &runtimev1alpha1.CellIdentity{ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName}}
	var unreadable bool
	var labels map[string]string
	var status *runtimeac.HostStatusApplyConfiguration
	leases := 0
	c := crfake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(cell).WithObjects(cell).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, o ...client.GetOption) error {
			if _, ok := obj.(*runtimev1alpha1.CellIdentity); ok && unreadable {
				return errors.New("the cell does not answer")
			}
			return c.Get(ctx, key, obj, o...)
		},
		Apply: func(_ context.Context, _ client.WithWatch, obj runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
			switch o := obj.(type) {
			case *runtimeac.HostApplyConfiguration:
				labels = o.Labels
				o.WithUID("uid-h").WithResourceVersion("1").WithStatus(runtimeac.HostStatus().WithHostGeneration(runtimeac.HostGeneration().WithName(generation).WithBootID("boot-1")))
			default:
				leases++
			}
			return nil
		},
		SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
			if h, ok := obj.(*runtimeac.HostApplyConfiguration); ok && slices.ContainsFunc(h.Status.Conditions, func(c metav1ac.ConditionApplyConfiguration) bool { return *c.Type == runtimev1alpha1.ConditionReady }) {
				status = h.Status
			}
			return nil
		},
	}).Build()
	journal := OpenJournal("")
	eps := &endpoints{}
	h := &heartbeat{client: c, reader: c, eps: eps, runtime: runtimeSocket(conn), sockets: newPluginSockets("", nil),
		opts: Options{HostName: testHost, BootID: "boot-1", LeaseDuration: time.Minute, CallTimeout: time.Minute, MachineRuntime: conn, StorageAddresses: []string{"10.0.0.1"}},
		eri:  NewSession(journal), journal: journal, machines: machinev1alpha1.NewMachineRuntimeClient(conn), hostUID: types.UID("uid-h")}
	for _, step := range []struct {
		name        string
		cell, host  int64
		live, away  bool
		ready, says bool // says: that it migrates live
	}{
		{name: "nobody has a bundle", live: true, ready: true, says: true},
		{name: "the host has it first", live: true, host: 7, ready: true, says: true},
		{name: "the cell counts on it", live: true, host: 7, cell: 7, ready: true, says: true},
		{name: "the cell is ahead", live: true, host: 7, cell: 8},
		{name: "the cell is ahead, and does not answer", live: true, host: 7, cell: 8, away: true},
		{name: "the host has it too", live: true, host: 8, cell: 8, ready: true, says: true},
		{name: "a runtime that needs none", cell: 8, ready: true},
	} {
		for _, c := range []string{capability.LiveMigration, capability.MigrationDurableCancellation, capability.MigrationPausedReceive} {
			machines.SetCapability(c, map[bool]string{true: "true"}[step.live])
		}
		machines.SetTrustNumber(step.host)
		if err := c.Get(t.Context(), client.ObjectKeyFromObject(cell), cell); err == nil {
			cell.Status.TrustConfirmed = step.cell
			if err := c.Status().Update(t.Context(), cell); err != nil {
				t.Fatal(err)
			}
		}
		unreadable = step.away
		status, leases = nil, 0
		if err := h.beat(t.Context()); err != nil {
			t.Fatal(err)
		}
		unreadable = false
		if status == nil {
			t.Fatalf("%s: the host wrote no status", step.name)
		}
		var ready *metav1.Condition
		for _, c := range status.Conditions {
			if *c.Type == runtimev1alpha1.ConditionReady {
				ready = &metav1.Condition{Status: *c.Status, Reason: *c.Reason, Message: *c.Message}
			}
		}
		want := map[bool]string{true: runtimev1alpha1.ReasonReady, false: runtimev1alpha1.ReasonTrustBehind}[step.ready]
		if ready == nil || (ready.Status == metav1.ConditionTrue) != step.ready || ready.Reason != want {
			t.Errorf("%s: Ready %+v, want %s", step.name, ready, want)
		}
		if got := labels[runtimev1alpha1.LabelLiveMigration] == "true"; got != step.says {
			t.Errorf("%s: it says that it migrates live: %t, want %t", step.name, got, step.says)
		}
		if n := status.TrustNumber; step.host > 0 && (n == nil || *n != step.host) || step.host == 0 && n != nil {
			t.Errorf("%s: it says number %v, want %d", step.name, n, step.host)
		}
		if leases == 0 {
			t.Errorf("%s: it did not renew its Lease", step.name)
		}
	}
}
