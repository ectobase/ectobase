// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package poollet

import (
	"context"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networknodev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networknode/v1alpha1"
)

// These tests drive the reconciler directly, against a fake client whose
// applies an interceptor answers, and against eri/fake hosts. They cover the
// races the pool envtest cannot make happen on demand.

const testHost = "host-a"

// boundInstance is an Active instance bound to testHost, with one interface
// whose grant copy is web.eth0 and no volumes.
func boundInstance(mutate ...func(*runtimev1alpha1.MachineInstance)) *runtimev1alpha1.MachineInstance {
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", UID: "pool-web", Labels: map[string]string{
			runtimev1alpha1.LabelCentralUID: "ci-web",
			runtimev1alpha1.LabelHost:       testHost,
		}},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: "web", UID: types.UID("m-web")},
			Epoch:      1,
			Role:       runtimev1alpha1.RoleActive,
			Power:      runtimev1alpha1.PowerOn,
			Class: runtimev1alpha1.InstanceClass{Name: "small", Resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("1Gi"),
			}},
			HostRef:    &runtimev1alpha1.LocalObjectReference{Name: testHost},
			Interfaces: []runtimev1alpha1.InstanceInterface{{Name: "eth0", AttachmentName: "web.eth0"}},
		},
	}
	for _, m := range mutate {
		m(inst)
	}
	return inst
}

// boundGrant is web.eth0, Ready at epoch 1.
func boundGrant(mutate ...func(*runtimev1alpha1.NetworkAttachment)) *runtimev1alpha1.NetworkAttachment {
	na := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.eth0", UID: "pool-web-eth0", Labels: map[string]string{
			runtimev1alpha1.LabelCentralUID: "cn-web-eth0",
		}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{
			ClassName: "evpn", InstanceName: "web", Interface: "eth0", Epoch: 1, Mode: runtimev1alpha1.GrantModeActive,
		},
		Status: runtimev1alpha1.NetworkAttachmentStatus{Phase: runtimev1alpha1.GrantPhaseReady, Context: []byte("ctx")},
	}
	for _, m := range mutate {
		m(na)
	}
	return na
}

// harness is a reconciler on a fake client and a fake host. Applies never
// reach the fake client: applyErr decides each apply's answer, and every
// apply that succeeds is recorded.
type harness struct {
	r        *instanceReconciler
	machines *fake.MachineRuntime
	network  *fake.NetworkNode
	machineC machinev1alpha1.MachineRuntimeClient

	mu       sync.Mutex
	applyErr func(obj runtime.ApplyConfiguration) error
	applied  []runtime.ApplyConfiguration
}

func newHarness(t *testing.T, objs ...client.Object) *harness {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	h := &harness{machines: fake.NewMachineRuntime(), network: fake.NewNetworkNode()}
	apply := func(obj runtime.ApplyConfiguration) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.applyErr != nil {
			if err := h.applyErr(obj); err != nil {
				return err
			}
		}
		h.applied = append(h.applied, obj)
		return nil
	}
	c := crfake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.NetworkAttachment{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Apply: func(_ context.Context, _ client.WithWatch, obj runtime.ApplyConfiguration, _ ...client.ApplyOption) error {
				return apply(obj)
			},
			SubResourceApply: func(_ context.Context, _ client.Client, _ string, obj runtime.ApplyConfiguration, _ ...client.SubResourceApplyOption) error {
				return apply(obj)
			},
		}).Build()
	eps := &endpoints{}
	eps.set(true, []corev1alpha1.DeviceKind{corev1alpha1.DeviceKind_DEVICE_KIND_TAP})
	h.machineC = machinev1alpha1.NewMachineRuntimeClient(fake.Serve(t, h.machines.Register))
	h.r = &instanceReconciler{
		Client:   c,
		host:     testHost,
		resync:   DefaultResyncInterval,
		eps:      eps,
		machines: h.machineC,
		network:  networknodev1alpha1.NewNetworkNodeClient(fake.Serve(t, h.network.Register)),
	}
	return h
}

func (h *harness) reconcile(t *testing.T) (ctrl.Result, error) {
	t.Helper()
	return h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "web"}})
}

// expectEmpty fails t unless the fake host holds nothing.
func (h *harness) expectEmpty(t *testing.T) {
	t.Helper()
	list, err := h.machineC.ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if n := len(list.GetMachines()); n != 0 {
		t.Errorf("the host holds %d machines, want none", n)
	}
	if ids := h.network.AttachmentIDs(); len(ids) != 0 {
		t.Errorf("the host holds attachments %v, want none", ids)
	}
}

// goneOn answers every finalizer apply to an object of kind with err.
func goneOn(kind string, err error) func(runtime.ApplyConfiguration) error {
	return func(obj runtime.ApplyConfiguration) error {
		switch obj.(type) {
		case *runtimeac.MachineInstanceApplyConfiguration:
			if kind == "MachineInstance" {
				return err
			}
		case *runtimeac.NetworkAttachmentApplyConfiguration:
			if kind == "NetworkAttachment" {
				return err
			}
		}
		return nil
	}
}

func TestReconcileStopsWhenAFinalizerTargetIsGone(t *testing.T) {
	gone := map[string]error{
		"409": apierrors.NewConflict(schema.GroupResource{Group: runtimev1alpha1.GroupName, Resource: "x"}, "web", nil),
		"404": apierrors.NewNotFound(schema.GroupResource{Group: runtimev1alpha1.GroupName, Resource: "x"}, "web"),
	}
	for _, kind := range []string{"MachineInstance", "NetworkAttachment"} {
		for code, err := range gone {
			t.Run(kind+"/"+code, func(t *testing.T) {
				h := newHarness(t, boundInstance(), boundGrant())
				h.applyErr = goneOn(kind, err)

				res, rerr := h.reconcile(t)
				if rerr != nil {
					t.Fatalf("reconcile: %v, want no error", rerr)
				}
				if res != (ctrl.Result{}) {
					t.Errorf("reconcile requeued %+v, want nothing", res)
				}
				h.expectEmpty(t)
			})
		}
	}
}
