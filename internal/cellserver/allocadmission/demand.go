// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package allocadmission

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// demand is what an instance copy holds on its host: its class's cpu and
// memory, its Machine's UID (sibling exclusion), and one NIC slot per
// interface on its grant copy's plugin.
type demand struct {
	resources  map[string]string
	machineUID string
	interfaces []runtimeapi.AllocationInterface
}

// demandOf reads inst's demand: its interfaces resolved through the
// network grant copies it owns (quorum reads). Its Machine's UID is the
// machine-uid label, which must equal spec.machineRef.uid (design §10 A6);
// a grant that is missing or not inst's is refused. An instance that only holds a
// place yet has the plugins of its reservation.
func (p *Plugin) demandOf(ctx context.Context, inst *runtimeapi.MachineInstance) (demand, error) {
	d := demand{resources: quantities(inst.Spec.Class.Resources), machineUID: inst.Labels[runtimeapi.LabelMachineUID]}
	if d.machineUID == "" || d.machineUID != string(inst.Spec.MachineRef.UID) {
		return demand{}, fmt.Errorf("instance %s/%s carries no %s label equal to its spec.machineRef.uid", inst.Namespace, inst.Name, runtimeapi.LabelMachineUID)
	}
	reserved := map[string]string{} // by interface, while the instance has no grants yet
	if r := inst.Spec.Reservation; r != nil {
		for _, f := range r.Interfaces {
			if f.PluginRef != nil {
				reserved[f.Name] = f.PluginRef.Name
			}
		}
	}
	for _, f := range inst.Spec.Interfaces {
		if inst.Spec.Reservation != nil {
			d.interfaces = append(d.interfaces, runtimeapi.AllocationInterface{Name: f.Name, Attachment: f.AttachmentName, Plugin: reserved[f.Name]})
			continue
		}
		g, err := p.networkAttachment(ctx, inst.Namespace, f.AttachmentName)
		if err != nil {
			return demand{}, err
		}
		if g == nil || !controlledBy(g, inst) {
			return demand{}, fmt.Errorf("interface %s of instance %s/%s has no grant copy %s it owns", f.Name, inst.Namespace, inst.Name, f.AttachmentName)
		}
		d.interfaces = append(d.interfaces, runtimeapi.AllocationInterface{Name: f.Name, Attachment: f.AttachmentName, Plugin: g.Spec.PluginName()})
	}
	sortInterfaces(d.interfaces)
	return d, nil
}

// matches reports why entry e does not hold demand d: "" if it does.
func (d demand) matches(e *runtimeapi.AllocationEntry) string {
	ifaces := slices.Clone(e.Interfaces)
	sortInterfaces(ifaces)
	switch {
	case !apiequality.Semantic.DeepEqual(quantities(e.Resources), d.resources):
		return "its resources are not the instance's class"
	case string(e.MachineUID) != d.machineUID:
		return "its machineUID is not the instance's Machine"
	case !slices.Equal(ifaces, d.interfaces):
		return "its interfaces are not the instance's, on their grant copies' plugins"
	}
	return ""
}

// quantities are a resource list's quantities in canonical form, so that
// "1" and "1000m" compare equal.
func quantities[K ~string](rl map[K]resource.Quantity) map[string]string {
	out := map[string]string{}
	for k, q := range rl {
		out[string(k)] = q.String()
	}
	return out
}

func sortInterfaces(f []runtimeapi.AllocationInterface) {
	slices.SortFunc(f, func(a, b runtimeapi.AllocationInterface) int { return cmp.Compare(a.Name, b.Name) })
}

// controlledBy: obj's controller is the instance inst, by UID.
func controlledBy(obj metav1.Object, inst *runtimeapi.MachineInstance) bool {
	c := metav1.GetControllerOfNoCopy(obj)
	return c != nil && c.Kind == "MachineInstance" && c.UID == inst.UID
}

// adoptable: an adopted entry (an admin's repair, design §4.17) records an
// instance bound to rec's incarnation with exactly its demand. Capacity,
// siblings and the cap are not checked: it records what exists.
func (p *Plugin) adoptable(ctx context.Context, rec *runtimeapi.HostAllocation, e *runtimeapi.AllocationEntry) error {
	if !e.Adopted || e.State != runtimeapi.AllocationBound {
		return errors.New("an entry an admin adds in a repair is adopted and Bound")
	}
	inst, err := p.instance(ctx, e.Instance.Namespace, e.Instance.Name)
	if err != nil {
		return err
	}
	if inst == nil || inst.UID != e.InstanceUID || inst.Spec.Epoch != e.Epoch {
		return fmt.Errorf("the adopted entry's instance %s/%s (%s, epoch %d) does not exist", e.Instance.Namespace, e.Instance.Name, e.InstanceUID, e.Epoch)
	}
	if ref := inst.Spec.HostRef; ref == nil || ref.Name != rec.Name || ref.UID != rec.Spec.HostUID {
		return fmt.Errorf("the adopted entry's instance %s/%s is not bound to host %s (%s)", inst.Namespace, inst.Name, rec.Name, rec.Spec.HostUID)
	}
	d, err := p.demandOf(ctx, inst)
	if err != nil {
		return err
	}
	if why := d.matches(e); why != "" {
		return fmt.Errorf("the adopted entry of instance %s/%s does not record its demand: %s", inst.Namespace, inst.Name, why)
	}
	return nil
}

// instance reads an instance copy (Options.Instance): nil if it is gone.
func (p *Plugin) instance(ctx context.Context, namespace, name string) (*runtimeapi.MachineInstance, error) {
	if p.o.Instance == nil {
		return nil, errReaders
	}
	i, err := p.o.Instance(ctx, namespace, name)
	if err != nil {
		return nil, readFailed("instance "+namespace+"/"+name, err)
	}
	return i, nil
}

// networkAttachment reads a network grant copy: nil if it is gone.
func (p *Plugin) networkAttachment(ctx context.Context, namespace, name string) (*runtimeapi.NetworkAttachment, error) {
	if p.o.NetworkAttachment == nil {
		return nil, errReaders
	}
	g, err := p.o.NetworkAttachment(ctx, namespace, name)
	if err != nil {
		return nil, readFailed("network attachment "+namespace+"/"+name, err)
	}
	return g, nil
}
