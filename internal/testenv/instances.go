// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"cmp"
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientretry "k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostlease"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// NewAssignment creates the assignment namespace/name (<machine>.e<epoch>, class "small")
// on central, committed to cell unless that is nil, with subjects on its record, and
// returns its UID. An interface without an epoch ends with the assignment's range. A base
// grant is created only for a subject on record (central's GrantAssignment admission).
func NewAssignment(ctx context.Context, c client.Client, namespace, name string, cell *runtimev1alpha1.CellObjectReference, subjects runtimev1alpha1.DelegatedSubjects) types.UID {
	machine, number, _ := strings.Cut(name, ".e")
	epoch, err := strconv.ParseInt(number, 10, 64)
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "the name of assignment %s", name)
	asg := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, Finalizers: []string{runtimev1alpha1.FinalizerDelegation}},
		Spec: runtimev1alpha1.MachineInstanceSpec{
			MachineRef: runtimev1alpha1.MachineReference{Name: machine, UID: types.UID("m-" + machine)},
			Epoch:      epoch,
			Role:       runtimev1alpha1.RoleAssignment,
			CellRef:    cell,
			Delegation: DelegatedRange(epoch),
			Class:      runtimev1alpha1.InstanceClass{Name: "small"},
		},
	}
	gomega.Expect(c.Create(ctx, asg)).To(gomega.Succeed())
	subjects = *subjects.DeepCopy()
	for _, n := range subjects.Plugins {
		for i := range n.Interfaces {
			n.Interfaces[i].UpToEpoch = cmp.Or(n.Interfaces[i].UpToEpoch, asg.Spec.Delegation.UpToEpoch)
		}
	}
	asg.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhasePreparing, Subjects: &subjects}
	gomega.Expect(c.Status().Update(ctx, asg)).To(gomega.Succeed())
	return asg.UID
}

// EndAssignment deletes the assignment asg and releases what it has on record, as central does
// at the end of a delegation, so asg is gone then.
func EndAssignment(ctx context.Context, c client.Client, asg *runtimev1alpha1.MachineInstance) error {
	if err := c.Delete(ctx, asg); err != nil {
		return err
	}
	cur := &runtimev1alpha1.MachineInstance{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(asg), cur); err != nil {
		return client.IgnoreNotFound(err)
	}
	if d := cur.Status.Delegation; d != nil {
		d.Phase, d.Subjects = runtimev1alpha1.DelegationPhaseRevoking, nil
		if err := c.Status().Update(ctx, cur); err != nil {
			return err
		}
	}
	cur.Finalizers = nil
	return c.Update(ctx, cur)
}

// DelegatedRange is the range of a base grant at epoch.
func DelegatedRange(epoch int64) *runtimev1alpha1.EpochDelegation {
	return &runtimev1alpha1.EpochDelegation{UpToEpoch: epoch + runtimev1alpha1.DelegatedEpochs}
}

// Bind binds the existing instance copy inst to the current incarnation of
// Host host, as the cell scheduler does (cell allocation and fencing design
// §4.4): through a Reserved entry at inst's revision in the host's record
// (Reserve, which makes the record ready first), then the binding, then the
// entry confirmed. c is the cell client the writes go through (a cell
// admin's, in most specs). inst is updated from the answer. Instances are
// never created bound (design §4.12, B-create): a fixture creates the copy
// unbound, then binds it (CreateBound).
//
// An interface whose grant copy does not exist yet cannot be reserved: it is
// taken out of inst for the reservation and listed again in the write that
// binds (a bound instance may add interfaces), and its grant copy, created
// later, takes its slot by a NIC grow (CreateGrant). A Host that does not
// exist is bound to without a reservation, for the cell to judge.
//
// An execution is bound without such an interface, as the cell wants its grant copy first:
// CreateGrant lists it.
func Bind(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, host string) error {
	ref, err := HostRef(ctx, c, host)
	if err != nil {
		return err
	}
	if absent(ref.UID) {
		return bindUnreserved(ctx, c, inst, ref)
	}
	later, err := withoutUngranted(ctx, c, inst)
	if err != nil {
		return err
	}
	if inst.Spec.AssignmentRef != nil {
		later = nil
	}
	if err := reserveAndBind(ctx, c, inst, ref, func(i *runtimev1alpha1.MachineInstance) {
		i.Spec.Interfaces = append(i.Spec.Interfaces, later...)
	}); err != nil {
		return err
	}
	return confirm(ctx, c, inst, host)
}

// reserveAndBind reserves inst on ref's host (Reserve) and binds it to ref
// at the reserved revision, with bind's further changes, again from the
// reservation while another writer changed inst in between (its revision
// moved past the reservation's).
func reserveAndBind(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, ref runtimev1alpha1.HostReference,
	bind func(*runtimev1alpha1.MachineInstance)) error {
	return retry(ctx, func(ctx context.Context) error {
		if err := Reserve(ctx, c, inst, ref.Name); err != nil {
			return fmt.Errorf("reserving instance %s/%s on host %s: %w", inst.Namespace, inst.Name, ref.Name, err)
		}
		if inst.Labels == nil {
			inst.Labels = map[string]string{}
		}
		inst.Labels[runtimev1alpha1.LabelHost] = ref.Name
		inst.Spec.HostRef = &ref
		bind(inst)
		if err := c.Update(ctx, inst); err != nil {
			return fmt.Errorf("binding instance %s/%s to host %s: %w", inst.Namespace, inst.Name, ref.Name, err)
		}
		return nil
	})
}

// absent says whether uid is HostUID's answer for a Host that does not
// exist.
func absent(uid types.UID) bool { return strings.HasPrefix(string(uid), "absent-") }

// bindUnreserved applies inst's binding to ref with no reservation.
func bindUnreserved(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, ref runtimev1alpha1.HostReference) error {
	apply := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithLabels(map[string]string{runtimev1alpha1.LabelHost: ref.Name}).
		WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(hostRef(ref)))
	if err := c.Apply(ctx, apply, client.FieldOwner(runtimev1alpha1.FieldManagerHostScheduler), client.ForceOwnership); err != nil {
		return fmt.Errorf("binding instance %s/%s to host %s: %w", inst.Namespace, inst.Name, ref.Name, err)
	}
	return c.Get(ctx, client.ObjectKeyFromObject(inst), inst)
}

func hostRef(r runtimev1alpha1.HostReference) *runtimeac.HostReferenceApplyConfiguration {
	return runtimeac.HostReference().WithName(r.Name).WithUID(r.UID).WithGeneration(r.Generation)
}

// withoutUngranted takes the interfaces whose grant copies do not exist out
// of the unbound instance inst, and returns them.
func withoutUngranted(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance) ([]runtimev1alpha1.InstanceInterface, error) {
	if inst.Spec.Reservation != nil {
		return nil, nil // it has no grants, and says what it asks for
	}
	var later []runtimev1alpha1.InstanceInterface
	err := retry(ctx, func(ctx context.Context) error {
		if err := c.Get(ctx, client.ObjectKeyFromObject(inst), inst); err != nil {
			return err
		}
		later = nil
		var kept []runtimev1alpha1.InstanceInterface
		for _, f := range inst.Spec.Interfaces {
			g := &runtimev1alpha1.NetworkAttachment{}
			switch err := c.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: f.AttachmentName}, g); {
			case apierrors.IsNotFound(err):
				later = append(later, f)
			case err != nil:
				return err
			default:
				kept = append(kept, f)
			}
		}
		if len(later) == 0 {
			return nil
		}
		inst.Spec.Interfaces = kept
		return c.Update(ctx, inst)
	})
	return later, err
}

// CreateBound creates inst, which names the host it is to be bound to in
// spec.hostRef.name (or, without one, in its host label), unbound, then
// binds it there as Bind does: its interfaces, whose grant copies cannot
// exist before it does, are listed in the write that binds. Any other field
// of inst is created as given. So that no scheduler binds the copy in
// between, it is created without its pool (spec.cellRef and the pool
// label), which the binding update sets (a pool is set once: from none to
// its own).
//
// An execution always has its cell, is made with its assignment (CreateExecution), and is
// bound without its interfaces: CreateGrant lists each.
func CreateBound(ctx context.Context, c client.Client, inst *runtimev1alpha1.MachineInstance, opts ...client.CreateOption) error {
	host := inst.Labels[runtimev1alpha1.LabelHost]
	if inst.Spec.HostRef != nil {
		host = inst.Spec.HostRef.Name
	}
	create := func() error { return c.Create(ctx, inst, opts...) }
	run := inst.Spec.Role == runtimev1alpha1.RoleExecution && inst.Spec.AssignmentRef == nil
	if run {
		create = func() error { return CreateExecution(ctx, c, inst, opts...) }
	}
	if host == "" {
		return create()
	}
	ref, err := HostRef(ctx, c, host)
	if err != nil {
		return err
	}
	cell := inst.Spec.CellRef
	cellLabel, labelled := inst.Labels[runtimev1alpha1.LabelCell]
	interfaces := inst.Spec.Interfaces
	inst.Spec.HostRef = nil
	if !run {
		inst.Spec.CellRef = nil
	}
	if !absent(ref.UID) {
		inst.Spec.Interfaces = nil
	}
	delete(inst.Labels, runtimev1alpha1.LabelHost)
	delete(inst.Labels, runtimev1alpha1.LabelCell)
	if err := create(); err != nil {
		return err
	}
	if run {
		cell = inst.Spec.CellRef
	}
	bind := func(i *runtimev1alpha1.MachineInstance) {
		if labelled {
			i.Labels[runtimev1alpha1.LabelCell] = cellLabel
		}
		i.Spec.CellRef = cell
		if !run {
			i.Spec.Interfaces = interfaces
		}
	}
	if absent(ref.UID) {
		if inst.Labels == nil {
			inst.Labels = map[string]string{}
		}
		inst.Labels[runtimev1alpha1.LabelHost] = ref.Name
		inst.Spec.HostRef = &ref
		bind(inst)
		if err := c.Update(ctx, inst); err != nil {
			return fmt.Errorf("binding instance %s/%s to host %s: %w", inst.Namespace, inst.Name, ref.Name, err)
		}
		return nil
	}
	if err := reserveAndBind(ctx, c, inst, ref, bind); err != nil {
		return err
	}
	return confirm(ctx, c, inst, host)
}

// HostRef is what a binding to host names now: the Host's current incarnation, or
// one no Host has (HostUID), and its generation, which it gets if it has none
// (TakeGeneration).
func HostRef(ctx context.Context, c client.Client, host string) (runtimev1alpha1.HostReference, error) {
	if err := TakeGeneration(ctx, c, host); err != nil {
		return runtimev1alpha1.HostReference{}, err
	}
	h := &runtimev1alpha1.Host{}
	switch err := c.Get(ctx, client.ObjectKey{Name: host}, h); {
	case apierrors.IsNotFound(err):
		uid := types.UID("absent-" + host)
		return runtimev1alpha1.HostReference{Name: host, UID: uid, Generation: GenerationOf(uid)}, nil
	case err != nil:
		return runtimev1alpha1.HostReference{}, fmt.Errorf("reading host %s: %w", host, err)
	}
	return runtimev1alpha1.HostReference{Name: host, UID: h.UID, Generation: h.Status.HostGeneration.Name}, nil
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
// an incarnation no Host has. The Host gets its generation first, as from its
// computelet (TakeGeneration).
func HostLeaseHolder(ctx context.Context, c client.Client, host string) string {
	holder, err := ReadHostLeaseHolder(ctx, c, host)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	return holder
}

// ReadHostLeaseHolder is HostLeaseHolder for a goroutine that renews Leases until
// ctx is done: whether an error counts is its caller's to say.
func ReadHostLeaseHolder(ctx context.Context, c client.Client, host string) (string, error) {
	if err := TakeGeneration(ctx, c, host); err != nil {
		return "", err
	}
	uid, err := HostUID(ctx, c, host)
	if err != nil {
		return "", err
	}
	return hostlease.Holder(uid, testSession), nil
}

// GenerationOf is the generation, of this kernel's boot, that TakeGeneration gives the
// Host with uid.
func GenerationOf(uid types.UID) string {
	bootID, err := computelet.BootID()
	if err != nil {
		panic(err)
	}
	// All of a UID would make the name longer than a label value may be.
	return bootID + "." + string(uid[strings.LastIndexByte(string(uid), '-')+1:])
}

// TakeGeneration gives Host host a generation, as its computelet does before it
// renews the Lease, unless it has one or there is no Host. It is of this kernel's
// boot, so that a computelet that starts later keeps it.
func TakeGeneration(ctx context.Context, c client.Client, host string) error {
	bootID, err := computelet.BootID()
	if err != nil {
		return err
	}
	// On what was read: a computelet that started already may take one meanwhile.
	return clientretry.RetryOnConflict(clientretry.DefaultRetry, func() error {
		h := &runtimev1alpha1.Host{}
		switch err := c.Get(ctx, client.ObjectKey{Name: host}, h); {
		case apierrors.IsNotFound(err) || err == nil && h.Status.HostGeneration != nil:
			return nil
		case err != nil:
			return err
		}
		return c.Status().Apply(ctx, runtimeac.Host(host).WithUID(h.UID).WithResourceVersion(h.ResourceVersion).WithStatus(runtimeac.HostStatus().
			WithHostGeneration(runtimeac.HostGeneration().WithName(GenerationOf(h.UID)).WithBootID(bootID))),
			client.FieldOwner(FieldManagerComputelet+"-generation"), client.ForceOwnership)
	})
}

// DeleteHost deletes the Host name by force (AnnotationForceDelete), whatever a spec left on
// it: the cell refuses it otherwise. It is gone at once, as no cell controller manager has to
// run: this takes FinalizerHost off, which that one does once the host is cut off.
func DeleteHost(ctx context.Context, c client.Client, name string) error {
	h := &runtimev1alpha1.Host{}
	if err := c.Get(ctx, client.ObjectKey{Name: name}, h); err != nil {
		return err
	}
	forced := h.DeepCopy()
	metav1.SetMetaDataAnnotation(&forced.ObjectMeta, runtimev1alpha1.AnnotationForceDelete, string(h.UID))
	if err := c.Patch(ctx, forced, client.MergeFrom(h)); err != nil {
		return err
	}
	if err := c.Delete(ctx, forced, client.Preconditions{UID: &h.UID}); err != nil {
		return err
	}
	return clientretry.RetryOnConflict(clientretry.DefaultRetry, func() error {
		held := &runtimev1alpha1.Host{}
		if err := c.Get(ctx, client.ObjectKey{Name: name}, held); err != nil || held.UID != h.UID || !controllerutil.RemoveFinalizer(held, runtimev1alpha1.FinalizerHost) {
			return client.IgnoreNotFound(err)
		}
		return client.IgnoreNotFound(c.Update(ctx, held))
	})
}
