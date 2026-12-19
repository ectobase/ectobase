// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"fmt"
	"strings"

	"github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// EnsureInstance returns the UID of the instance namespace/name on central,
// creating it (class "small", Active, its Machine the name before ".e")
// if there is none, and committing it to pool unless pool is empty or it
// is committed already: a grant names its instance's UID, is created only
// for an existing instance, and is assigned only to the pool its instance
// is committed to (central's GrantAssignment admission).
func EnsureInstance(ctx context.Context, c client.Client, namespace, name, pool string) types.UID {
	inst := &runtimev1alpha1.MachineInstance{}
	err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, inst)
	if apierrors.IsNotFound(err) {
		machine, _, _ := strings.Cut(name, ".e")
		inst = &runtimev1alpha1.MachineInstance{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name},
			Spec: runtimev1alpha1.MachineInstanceSpec{
				MachineRef: runtimev1alpha1.MachineReference{Name: machine},
				Epoch:      1,
				Role:       runtimev1alpha1.RoleActive,
				Class:      runtimev1alpha1.InstanceClass{Name: "small"},
			},
		}
		if pool != "" {
			inst.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: pool}
		}
		gomega.Expect(c.Create(ctx, inst)).To(gomega.Succeed())
		return inst.UID
	}
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	if pool != "" && inst.Spec.PoolRef == nil {
		inst.Spec.PoolRef = &runtimev1alpha1.LocalObjectReference{Name: pool}
		gomega.Expect(c.Update(ctx, inst)).To(gomega.Succeed())
	}
	return inst.UID
}

// Bind binds the existing instance copy inst to the current incarnation of
// Host host, as the cell scheduler would: it applies spec.hostRef {host,
// HostUID(host)} and the host label, under the host scheduler's field
// manager, guarded by inst's UID, after reserving inst on the Host's record
// (BindReserved; a binding to a Host that does not exist is sent as it is,
// for the cell to refuse). c is the cell client the write goes
// through (a cell admin's, in most specs). inst is updated from the
// answer. Instances are never created bound (cell allocation and fencing
// design §4.12, B-create): a fixture creates the copy unbound, then binds
// it (CreateBound).
func Bind(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, host string) error {
	uid, err := HostUID(ctx, c, host)
	if err != nil {
		return err
	}
	if !strings.HasPrefix(string(uid), "absent-") {
		return BindReserved(ctx, c, inst, host)
	}
	apply := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithLabels(map[string]string{runtimev1alpha1.LabelHost: host}).
		WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(runtimeac.HostReference().WithName(host).WithUID(uid)))
	if err := c.Apply(ctx, apply, client.FieldOwner(runtimev1alpha1.FieldManagerHostScheduler), client.ForceOwnership); err != nil {
		return fmt.Errorf("binding instance %s/%s to host %s: %w", inst.Namespace, inst.Name, host, err)
	}
	return c.Get(ctx, client.ObjectKeyFromObject(inst), inst)
}

// CreateBound creates inst, which names the host it is to be bound to in
// spec.hostRef.name (or, without one, in its host label), unbound, then
// binds it there in one update, with HostUID(host). Any other field of inst
// is created as given. So that no scheduler binds the copy in between, it
// is created without its pool (spec.poolRef and the pool label), which the
// binding update sets (a pool is set once: from none to its own).
func CreateBound(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, opts ...client.CreateOption) error {
	host := inst.Labels[runtimev1alpha1.LabelHost]
	if inst.Spec.HostRef != nil {
		host = inst.Spec.HostRef.Name
	}
	if host == "" {
		return c.Create(ctx, inst, opts...)
	}
	pool := inst.Spec.PoolRef
	poolLabel, labelled := inst.Labels[runtimev1alpha1.LabelPool]
	inst.Spec.HostRef, inst.Spec.PoolRef = nil, nil
	delete(inst.Labels, runtimev1alpha1.LabelHost)
	delete(inst.Labels, runtimev1alpha1.LabelPool)
	if err := c.Create(ctx, inst, opts...); err != nil {
		return err
	}
	uid, err := HostUID(ctx, c, host)
	if err != nil {
		return err
	}
	labels, spec := inst.Labels, inst.Spec
	if !strings.HasPrefix(string(uid), "absent-") {
		if err := Reserve(ctx, c, inst, host); err != nil {
			return fmt.Errorf("reserving instance %s/%s on host %s: %w", inst.Namespace, inst.Name, host, err)
		}
		// What Reserve gave the instance to be reservable stays.
		labels = inst.Labels
		spec.MachineRef, spec.Class = inst.Spec.MachineRef, inst.Spec.Class
	}
	inst.Labels, inst.Spec = labels, spec
	if inst.Labels == nil {
		inst.Labels = map[string]string{}
	}
	inst.Labels[runtimev1alpha1.LabelHost] = host
	if labelled {
		inst.Labels[runtimev1alpha1.LabelPool] = poolLabel
	}
	inst.Spec.PoolRef = pool
	inst.Spec.HostRef = &runtimev1alpha1.HostReference{Name: host, UID: uid}
	if err := c.Update(ctx, inst); err != nil {
		return fmt.Errorf("binding instance %s/%s to host %s: %w", inst.Namespace, inst.Name, host, err)
	}
	if strings.HasPrefix(string(uid), "absent-") {
		return nil
	}
	return confirm(ctx, c, inst, host)
}

// HostUID is the UID of the current incarnation of Host host as c reads
// it, or, if there is no such Host, a UID no Host has ("absent-<host>").
func HostUID(ctx context.Context, c client.Reader, host string) (types.UID, error) {
	h := &runtimev1alpha1.Host{}
	err := c.Get(ctx, client.ObjectKey{Name: host}, h)
	switch {
	case apierrors.IsNotFound(err):
		return types.UID("absent-" + host), nil
	case err != nil:
		return "", fmt.Errorf("reading host %s: %w", host, err)
	}
	return h.UID, nil
}

// HostUIDAnnotation is the host-uid annotation of a grant copy labelled
// for inst's binding: the Host incarnation inst is bound to.
func HostUIDAnnotation(inst *runtimev1alpha1.MachineInstance) map[string]string {
	return map[string]string{runtimev1alpha1.AnnotationHostUID: string(inst.Spec.HostRef.UID)}
}

// Hold puts the computelet's finalizer on the instance or grant copy obj,
// as its host's computelet does: by apply under the computelet's field
// manager, as the hypervisor of the host the copy records (an instance's
// spec.hostRef, a grant's host label), read through reader. No other
// identity takes the hold (F-add, cell allocation and fencing design §4.5).
func (c *Cell) Hold(ctx context.Context, reader client.Reader, scheme *runtime.Scheme, obj client.Object) error {
	if err := reader.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
		return err
	}
	var host string
	var apply runtime.ApplyConfiguration
	switch o := obj.(type) {
	case *runtimev1alpha1.MachineInstance:
		if o.Spec.HostRef != nil {
			host = o.Spec.HostRef.Name
		}
		apply = runtimeac.MachineInstance(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(runtimev1alpha1.FinalizerComputelet)
	case *runtimev1alpha1.NetworkAttachment:
		host = o.Labels[runtimev1alpha1.LabelHost]
		apply = runtimeac.NetworkAttachment(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(runtimev1alpha1.FinalizerComputelet)
	case *runtimev1alpha1.VolumeAttachment:
		host = o.Labels[runtimev1alpha1.LabelHost]
		apply = runtimeac.VolumeAttachment(o.Name, o.Namespace).WithUID(o.UID).WithFinalizers(runtimev1alpha1.FinalizerComputelet)
	default:
		return fmt.Errorf("no computelet holds a %T", obj)
	}
	if host == "" {
		return fmt.Errorf("%s/%s records no host to hold it", obj.GetNamespace(), obj.GetName())
	}
	hc, err := client.New(c.HostConfig(host), client.Options{Scheme: scheme})
	if err != nil {
		return err
	}
	return hc.Apply(ctx, apply, client.FieldOwner(FieldManagerComputelet), client.ForceOwnership)
}

// FieldManagerComputelet is the computelet's field manager
// (pkg/computelet.FieldManager).
const FieldManagerComputelet = "ectobase-computelet"

// testSession is the computelet session of the host Leases fixtures write.
const testSession = "0f6c1e2a-8a3b-4c5d-9e7f-102030405060"

// HostLeaseHolder is the holder a computelet of the current incarnation of
// Host host gives its Lease, as c reads the Host (cell allocation and
// fencing design §4.21): <hostUID>/<session>. A host without a Host gets
// an incarnation no Host has.
func HostLeaseHolder(ctx context.Context, c client.Reader, host string) string {
	uid, err := HostUID(ctx, c, host)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return hostlease.Holder(uid, testSession)
}
