// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

// guestReports changes only the observations of the machine runtime. All
// operations still go to the simulated host.
type guestReports struct {
	grpc.ClientConnInterface
	report func(*machinev1alpha1.Machine)
}

func (g guestReports) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if err := g.ClientConnInterface.Invoke(ctx, method, args, reply, opts...); err != nil {
		return err
	}
	if r, ok := reply.(interface {
		GetMachine() *machinev1alpha1.Machine
	}); ok && r.GetMachine() != nil {
		g.report(r.GetMachine())
	}
	return nil
}

const noActivation = machinev1alpha1.GuestActivation_GUEST_ACTIVATION_NOT_OBSERVED

// guestWithDevices starts with only root and eth0. Its next pass adds
// data and eth1. report supplies what the runtime sees of the guest.
func guestWithDevices(t *testing.T, report func(*machinev1alpha1.Machine), mutate ...func(*runtimev1alpha1.MachineInstance)) *harness {
	t.Helper()
	inst := boundInstance(withVolumes("root", "data"), withEth1)
	inst.Generation = 4
	for _, change := range mutate {
		change(inst)
	}
	h := newHarness(t, inst, boundGrant(withFinalizer), eth1On(boundGrant().Spec.PluginRef.Name), volumeGrant("root", connected), volumeGrant("data", connected))
	// The harness records writes without sending them. Return the new
	// version as the API server does on a successful primary status apply.
	h.applyErr = func(obj runtime.ApplyConfiguration) error {
		if a, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration); ok && a.Status != nil && a.Status.State != nil {
			a.WithResourceVersion("reported-version")
		}
		return nil
	}
	h.running(t, "root")
	h.machineConn = guestReports{h.machineConn, report}
	h.withSession(t)
	return h
}

func missingDrivers(m *machinev1alpha1.Machine) {
	for _, v := range m.GetVolumes() {
		if v.GetName() == "data" && v.GetAttachmentId() != "" {
			m.VolumeActivation = map[string]machinev1alpha1.GuestActivation{v.GetAttachmentId(): noActivation}
		}
	}
	for _, i := range m.GetInterfaces() {
		if i.GetName() == "eth1" && i.GetAttachmentId() != "" {
			m.InterfaceActivation = map[string]machinev1alpha1.GuestActivation{i.GetAttachmentId(): noActivation}
		}
	}
}

func TestGuestActivationOnlyOnThisGuest(t *testing.T) {
	type vm = machinev1alpha1.Machine
	for name, change := range map[string]func(*vm){
		"another local execution": func(m *vm) { m.Ref.Id = "earlier" },
		"unknown values": func(m *vm) {
			for k := range m.VolumeActivation {
				m.VolumeActivation[k] = 42
			}
			for k := range m.InterfaceActivation {
				m.InterfaceActivation[k] = 42
			}
		},
		"prior attachments": func(m *vm) {
			m.VolumeActivation = map[string]machinev1alpha1.GuestActivation{"cv-web-data.9": noActivation}
			m.InterfaceActivation = map[string]machinev1alpha1.GuestActivation{"cn-web-eth1.9": noActivation}
		},
		"ambiguous disk ID": func(m *vm) {
			m.InterfaceActivation = nil
			for id := range m.VolumeActivation {
				m.Volumes = append(m.Volumes, &machinev1alpha1.Volume{Name: "other", AttachmentId: id})
			}
		},
		"other card in the same slot": func(m *vm) {
			m.VolumeActivation = nil
			for id := range m.InterfaceActivation {
				m.Interfaces = append(m.Interfaces, &machinev1alpha1.Interface{Name: "eth1", AttachmentId: id + "-other"})
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := guestWithDevices(t, func(m *vm) {
				missingDrivers(m)
				if len(m.VolumeActivation)+len(m.InterfaceActivation) > 0 {
					change(m)
				}
			})
			h.reconcileOK(t)
			h.reconcileOK(t)
			if h.pendingGuestDevices() != nil {
				t.Error("showed a guest observation without a unique current attachment")
			}
		})
	}
}

func (h *harness) pendingGuestDevices() *runtimeac.InstanceGuestActivationApplyConfiguration {
	h.mu.Lock()
	defer h.mu.Unlock()
	var last *runtimeac.InstanceGuestActivationApplyConfiguration
	for _, obj := range h.applied {
		if a, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration); ok && a.Status != nil && a.Status.GuestActivationPending != nil {
			last = a.Status.GuestActivationPending
		}
	}
	return last
}

func TestGuestActivation(t *testing.T) {
	h := guestWithDevices(t, missingDrivers)
	h.reconcileOK(t)
	h.reconcileOK(t)
	h.expectReady(t)
	h.expectVolumes(t, [2]string{"root true"}, [2]string{"data true"})
	p := h.pendingGuestDevices()
	if p == nil || *p.ObservedGeneration != 4 || *p.ExecutionEpoch != 1 || p.ObservedAt.IsZero() {
		t.Fatalf("missing current report: %+v", p)
	}
	if len(p.Volumes) != 1 || *p.Volumes[0].Name != "data" || *p.Volumes[0].GrantUID != "cv-web-data" || *p.Volumes[0].Epoch != 1 {
		t.Errorf("want the current data disk, got %+v", p.Volumes)
	}
	if len(p.Interfaces) != 1 || *p.Interfaces[0].Name != "eth1" || *p.Interfaces[0].GrantUID != "cn-web-eth1" || *p.Interfaces[0].Epoch != 1 {
		t.Errorf("want the current eth1, got %+v", p.Interfaces)
	}
}

func TestGuestActivationOnlyRenewsOnceAMinute(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	h := guestWithDevices(t, missingDrivers, func(m *runtimev1alpha1.MachineInstance) {
		m.Status.State = runtimev1alpha1.InstanceStateRunning
		m.Status.GuestActivationPending = &runtimev1alpha1.InstanceGuestActivation{
			ObservedGeneration: 4, ExecutionEpoch: 1, ObservedAt: metav1.NewTime(now),
			Volumes:    []runtimev1alpha1.GuestDevice{{Name: "data", GrantUID: "cv-web-data", Epoch: 1}},
			Interfaces: []runtimev1alpha1.GuestDevice{{Name: "eth1", GrantUID: "cn-web-eth1", Epoch: 1}},
		}
	})
	h.r.now = func() time.Time { return now.Add(59 * time.Second) }
	h.reconcileOK(t)
	h.reconcileOK(t)
	if h.pendingGuestDevices() != nil {
		t.Error("wrote an unchanged observation after 59 seconds")
	}
	h.r.now = func() time.Time { return now.Add(time.Minute) }
	h.reconcileOK(t)
	p := h.pendingGuestDevices()
	if p == nil || !p.ObservedAt.Time.Equal(now.Add(time.Minute)) {
		t.Errorf("want the updated observation, got %+v", p)
	}
}

func TestGuestActivationCanBeRefused(t *testing.T) {
	h := guestWithDevices(t, missingDrivers)
	refused := false
	apply := h.applyErr
	h.applyErr = func(obj runtime.ApplyConfiguration) error {
		a, ok := obj.(*runtimeac.MachineInstanceApplyConfiguration)
		if !ok || a.Status == nil || a.Status.GuestActivationPending == nil {
			return apply(obj)
		}
		refused = true
		if len(a.Status.Conditions) != 0 || len(a.Status.Volumes) != 0 || a.Status.State != nil || a.UID == nil || *a.UID != "ci-web" || a.ResourceVersion == nil || *a.ResourceVersion != "reported-version" {
			t.Error("missing the independent, guarded status write")
		}
		return errors.New("unknown status field")
	}
	h.reconcileOK(t)
	h.reconcileOK(t)
	if !refused {
		t.Error("the server was never asked")
	}
	h.expectReady(t)
	h.expectVolumes(t, [2]string{"root true"}, [2]string{"data true"})
	refused = false
	h.setInstance(t, boundInstance(withVolumes("root", "data"), withEth1, migratingTo(testEndpoint)))
	h.reconcileOK(t)
	h.expectCalls(t, map[string]int{migrateMethod: 1})
	if refused {
		t.Error("an activation from before Migrate was still reported")
	}
}

func TestGuestActivationNeedsTheWrittenVersion(t *testing.T) {
	h := guestWithDevices(t, missingDrivers)
	h.applyErr = nil
	h.reconcileOK(t)
	h.reconcileOK(t)
	h.expectReady(t)
	if h.pendingGuestDevices() != nil {
		t.Error("reported without the new status version")
	}
}
