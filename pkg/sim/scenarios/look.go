//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

const mergePatch = types.MergePatchType

func kindOf(o any) string { return reflect.TypeOf(o).Elem().Name() }

// conditions is "Type=Status/Reason (message)" of each that is not simply
// fine. Lost and RecoveryRequested are news if they are True, the others if
// they are not.
func conditions(all []metav1.Condition) string {
	if len(all) == 0 {
		return "no conditions"
	}
	var out []string
	for _, c := range all {
		if c.Status == metav1.ConditionTrue && c.Type != runtimev1alpha1.ConditionLost && c.Type != runtimev1alpha1.ConditionRecoveryRequested {
			continue
		}
		out = append(out, one(c))
	}
	if len(out) == 0 {
		return "all conditions True"
	}
	return strings.Join(out, "; ")
}

func one(c metav1.Condition) string {
	s := fmt.Sprintf("%s=%s/%s", c.Type, c.Status, c.Reason)
	if c.Message != "" {
		s += " (" + c.Message + ")"
	}
	return s
}

func condition(all []metav1.Condition, t string) string {
	if c := meta.FindStatusCondition(all, t); c != nil {
		return one(*c)
	}
	return "no condition " + t
}

func machineLine(m *computev1alpha1.Machine) string {
	return fmt.Sprintf("Machine %s: state %q, epoch %d, host %q; %s", m.Name, m.Status.State, m.Status.Epoch, m.Status.Host, conditions(m.Status.Conditions))
}

// leftovers are the kinds that Machines and Volumes leave behind while they
// are deleted. A cell has copies of some of them.
func leftovers(central bool) []client.ObjectList {
	lists := []client.ObjectList{&runtimev1alpha1.MachineInstanceList{}, &runtimev1alpha1.NetworkAttachmentList{}, &runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.FenceList{}}
	if central {
		lists = append(lists, &computev1alpha1.MachineList{}, &storagev1alpha1.VolumeList{})
	}
	return lists
}

// objects are those of the scenario of l's kind in api.
func (w *world) objects(ctx context.Context, api client.Client, l client.ObjectList) ([]client.Object, error) {
	if err := api.List(ctx, l, client.InNamespace(w.ns)); err != nil {
		return nil, err
	}
	items, err := meta.ExtractList(l)
	if err != nil {
		return nil, err
	}
	var out []client.Object
	for _, i := range items {
		out = append(out, i.(client.Object))
	}
	return out, nil
}

// describe says in a line per object what the scenario's objects look like:
// they are gone when a failure is read.
func (w *world) describe() string {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	b := &strings.Builder{}
	_, _ = fmt.Fprint(b, "at that moment:")
	look := func(where string, api client.Client, lists []client.ObjectList) {
		for _, l := range lists {
			objects, err := w.objects(ctx, api, l)
			if err != nil {
				_, _ = fmt.Fprintf(b, "\n  %s: %v", where, err)
				return
			}
			for _, o := range objects {
				_, _ = fmt.Fprintf(b, "\n  %s: %s", where, line(o))
			}
		}
	}
	if w.ns != "" {
		look("central", w.central, leftovers(true))
		events := &corev1.EventList{}
		if err := w.central.List(ctx, events, client.InNamespace(w.ns)); err == nil {
			for _, e := range events.Items {
				if e.Type == corev1.EventTypeWarning {
					_, _ = fmt.Fprintf(b, "\n  central: warning about %s %s: %s: %s", e.InvolvedObject.Kind, e.InvolvedObject.Name, e.Reason, e.Message)
				}
			}
		}
	}
	cells := &computev1alpha1.ComputeCellList{}
	if err := w.central.List(ctx, cells); err == nil {
		for _, c := range cells.Items {
			_, _ = fmt.Fprintf(b, "\n  central: ComputeCell %s: %s", c.Name, conditions(c.Status.Conditions))
		}
	}
	for _, c := range w.cells {
		if w.ns != "" {
			look(c.Name(), c.api, leftovers(false))
		}
		hosts := &runtimev1alpha1.HostList{}
		if err := c.api.List(ctx, hosts); err == nil {
			for _, h := range hosts.Items {
				_, _ = fmt.Fprintf(b, "\n  %s: Host %s: %s", c.Name(), h.Name, conditions(h.Status.Conditions))
			}
		}
	}
	return b.String()
}

func line(o client.Object) string {
	deleted := ""
	if o.GetDeletionTimestamp() != nil {
		deleted = fmt.Sprintf(", being deleted, waits for %v", o.GetFinalizers())
	}
	switch o := o.(type) {
	case *computev1alpha1.Machine:
		return machineLine(o) + deleted
	case *runtimev1alpha1.MachineInstance:
		return fmt.Sprintf("MachineInstance %s: state %q, host %q%s; %s", o.Name, o.Status.State, o.Status.Host, deleted, conditions(o.Status.Conditions))
	case *runtimev1alpha1.NetworkAttachment:
		return fmt.Sprintf("NetworkAttachment %s: phase %q%s; %s", o.Name, o.Status.Phase, deleted, conditions(o.Status.Conditions))
	case *runtimev1alpha1.VolumeAttachment:
		return fmt.Sprintf("VolumeAttachment %s: phase %q, epoch %d%s; %s", o.Name, o.Status.Phase, o.Spec.Epoch, deleted, conditions(o.Status.Conditions))
	case *runtimev1alpha1.Fence:
		return fmt.Sprintf("Fence %s: %s, enforced by %+v of %v%s", o.Name, o.Spec.Reason, o.Status.Enforcers, o.Spec.Enforcers, deleted)
	case *storagev1alpha1.Volume:
		holder := "nobody"
		if o.Status.Holder != nil {
			holder = o.Status.Holder.Name
		}
		return fmt.Sprintf("Volume %s: phase %q, held by %s, attachment epoch %d%s; %s", o.Name, o.Status.Phase, holder, o.Status.AttachmentEpoch, deleted, conditions(o.Status.Conditions))
	}
	return kindOf(o) + " " + o.GetName() + deleted
}

// deleteAll deletes the scenario's Machines, then its Volumes, and waits
// until nothing of them is left anywhere.
func (w *world) deleteAll(ctx context.Context) error {
	if w.ns == "" {
		return nil
	}
	for _, l := range []client.ObjectList{&computev1alpha1.MachineList{}, &storagev1alpha1.VolumeList{}} {
		objects, err := w.objects(ctx, w.central, l)
		if err != nil {
			return err
		}
		for _, o := range objects {
			if err := client.IgnoreNotFound(w.central.Delete(ctx, o)); err != nil {
				return err
			}
		}
	}
	return w.nothingLeft(ctx)
}

// nothingLeft waits until neither central nor a cell has an object of the
// scenario, and until no host has a machine or a reservation any more.
func (w *world) nothingLeft(ctx context.Context) error {
	if err := w.await(ctx, "nothing is left in central of the deleted Machines and Volumes", func() error {
		return w.empty(ctx, w.central, leftovers(true))
	}, w.inCentral("get machines,volumes,machineinstances,networkattachments,volumeattachments,fences -o yaml")); err != nil {
		return err
	}
	for _, c := range w.cells {
		if err := w.await(ctx, "nothing is left in "+c.Name()+" of the deleted Machines, and none on its hosts", func() error {
			if err := w.empty(ctx, c.api, leftovers(false)); err != nil {
				return err
			}
			return w.hostsEmpty(ctx, c)
		}, w.in(c, "get machineinstances,networkattachments,volumeattachments,fences -o yaml"), w.in(c, "get hosts,hostallocations -o yaml")); err != nil {
			return err
		}
	}
	return nil
}

func (w *world) empty(ctx context.Context, api client.Client, lists []client.ObjectList) error {
	var left []string
	for _, l := range lists {
		objects, err := w.objects(ctx, api, l)
		if err != nil {
			return err
		}
		for _, o := range objects {
			left = append(left, line(o))
		}
	}
	if len(left) > 0 {
		return errors.New(strings.Join(left, "; "))
	}
	return nil
}

// hostsEmpty checks what the hosts of c report of their runtimes, and what
// the cell has reserved on them.
func (w *world) hostsEmpty(ctx context.Context, c *cell) error {
	for _, h := range c.Hosts() {
		if err := w.hostEmpty(ctx, c, h.Name()); err != nil {
			return err
		}
	}
	return nil
}

func (w *world) hostEmpty(ctx context.Context, c *cell, name string) error {
	h, record := &runtimev1alpha1.Host{}, &runtimev1alpha1.HostAllocation{}
	if err := c.api.Get(ctx, client.ObjectKey{Name: name}, h); err != nil {
		return err
	}
	if err := c.api.Get(ctx, client.ObjectKey{Name: name}, record); err != nil {
		return err
	}
	inv := h.Status.Inventory
	switch {
	case inv == nil:
		return fmt.Errorf("the host %s reports no inventory", name)
	case inv.Machines > 0 || len(inv.ForeignAttachments) > 0:
		return fmt.Errorf("the host %s has %d machines, and %d attachments that belong to none", name, inv.Machines, len(inv.ForeignAttachments))
	case len(record.Spec.Entries) > 0:
		var held []string
		for _, e := range record.Spec.Entries {
			held = append(held, e.Instance.Name)
		}
		return fmt.Errorf("the HostAllocation %s still holds room for the MachineInstances %v", name, held)
	}
	return nil
}
