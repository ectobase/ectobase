// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/onsi/gomega"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
	"github.com/ectobase/ectobase/internal/binding"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
)

// CellDelegates plays, for the delegated Machines of one cell, what Delegates
// plays in central, and a host: the providers in the cell, which accept and
// release the executions' grants and enforce the cell's Fences, and the
// computelet that runs the executions and lets go of them and of their volumes. The cell's
// own controllers are not part of it (StartCellControllers). The providers say of
// every host that has a report of theirs that they are ready for it. Central makes
// the reports: where its controllers do not run there is none, and no scheduler
// places an execution. So CellDelegates binds them too, and an instance that only
// holds a place, unless SchedulerPlaces. No backend is behind it and no VM runs: a
// state it reports is made up.
type CellDelegates struct {
	c         client.Client
	cell      *Cell
	enforcers []string // the providers

	mu     sync.Mutex
	host   string
	placed bool // see SchedulerPlaces
	hold   func(client.Object) bool
	away   map[string]bool // see Away
	silent map[string]bool // see Silent
}

// StartCellDelegates runs a CellDelegates on cell until the suite, or the
// spec that started it, ends. The providers that enforce as enforcers serve the
// cell from now on: central places nothing there that needs another one. The
// executions stay unbound until RunOn.
func StartCellDelegates(ctx context.Context, cell *Cell, enforcers ...string) *CellDelegates {
	c, err := client.New(cell.AdminConfig(), client.Options{Scheme: CellScheme()})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	d := &CellDelegates{c: c, cell: cell, enforcers: enforcers, away: map[string]bool{}, silent: map[string]bool{}}
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() {
		defer close(done)
		for runCtx.Err() == nil {
			if err := d.pass(runCtx); err != nil && runCtx.Err() == nil {
				_, _ = fmt.Fprintf(ginkgo.GinkgoWriter, "cell delegates: %v\n", err)
			}
			select {
			case <-runCtx.Done():
			case <-time.After(50 * time.Millisecond):
			}
		}
	}()
	ginkgo.DeferCleanup(func() { cancel(); <-done })
	return d
}

// RunOn registers Host name, with address, room for resources and the network
// plugins plugins, keeps its Lease renewed, and binds every execution to it,
// which then reports Running, or Stopped once it is powered off. Where the cell's
// scheduler runs, call SchedulerPlaces too: otherwise the scheduler may say first that no
// host is ready, and the cell gives the Machine back.
func (d *CellDelegates) RunOn(ctx context.Context, name, address string, resources corev1.ResourceList, plugins ...string) {
	host, err := client.New(d.cell.HostConfig(name, net.ParseIP(address)), client.Options{Scheme: CellScheme()})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	owner := client.FieldOwner("computelet")
	gomega.Expect(host.Apply(ctx, runtimeac.Host(name).WithSpec(runtimeac.HostSpec().WithResources(resources)), owner, client.ForceOwnership)).To(gomega.Succeed())
	gomega.Expect(retry(ctx, func(ctx context.Context) error {
		h := &runtimev1alpha1.Host{}
		if err := host.Get(ctx, client.ObjectKey{Name: name}, h); err != nil {
			return err
		}
		h.Status.Addresses = []string{address}
		meta.SetStatusCondition(&h.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Test"})
		return host.Status().Update(ctx, h, owner)
	})).To(gomega.Succeed())
	gomega.Expect(advertise(ctx, d.c, name, plugins)).To(gomega.Succeed())
	gomega.Expect(clearHost(ctx, d.c, name)).To(gomega.Succeed())
	d.mu.Lock()
	defer d.mu.Unlock()
	d.host = name
}

// SchedulerPlaces leaves the binding to the cell's scheduler, and says that the machine
// runtime of the host is ready, as its computelet does. It is for a cell whose hosts
// central makes the providers' reports of. Call it after RunOn, before there is an execution.
// The report is named after the cell, so its broker must have identified it.
func (d *CellDelegates) SchedulerPlaces(ctx context.Context) {
	d.mu.Lock()
	d.placed = true
	host := d.host
	d.mu.Unlock()
	gomega.Expect(retry(ctx, func(ctx context.Context) error {
		err := d.c.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, &runtimev1alpha1.CellIdentity{})
		if apierrors.IsNotFound(err) {
			return errNotYet
		}
		return err
	})).To(gomega.Succeed())
	gomega.Expect(ReportReady(ctx, d.c, host)).To(gomega.Succeed())
}

// Away sets whether the provider that enforces as enforcer is away from the cell: it
// renews no Lease there, reports on no host and answers no new grant, as one that does not
// run, or was not told to serve the cell.
func (d *CellDelegates) Away(enforcer string, away bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.away[enforcer] = away
}

// Silent sets whether the provider that enforces as enforcer answers no new grant,
// while it renews its Lease.
func (d *CellDelegates) Silent(enforcer string, silent bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.silent[enforcer] = silent
}

func (d *CellDelegates) isAway(enforcer string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.away[enforcer]
}

// lead renews the Lease in the cell of the provider that enforces as enforcer.
func (d *CellDelegates) lead(ctx context.Context, enforcer string) error {
	provider, err := d.provider(enforcer)
	if err != nil {
		return err
	}
	name := runtimev1alpha1.ProviderLeaseName(enforcer)
	if pool, ok := strings.CutPrefix(enforcer, runtimev1alpha1.VolumePoolEnforcerPrefix); ok {
		name = runtimev1alpha1.VolumeProviderLeaseName(pool)
	}
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultElectionNamespace, Name: name}}
	err = d.c.Get(ctx, client.ObjectKeyFromObject(lease), lease)
	if err == nil && lease.Spec.RenewTime != nil && time.Since(lease.Spec.RenewTime.Time) < delegateLease/4 {
		return nil
	}
	lease.Spec = coordinationv1.LeaseSpec{HolderIdentity: ptr.To("delegates"), LeaseDurationSeconds: ptr.To(int32(delegateLease / time.Second)), RenewTime: ptr.To(metav1.NowMicro())}
	if apierrors.IsNotFound(err) {
		return provider.Create(ctx, lease)
	} else if err != nil {
		return err
	}
	return ignoreRace(provider.Update(ctx, lease))
}

// assess has the provider that enforces as enforcer say that it is ready for every
// host that has a report of it, as its library does while it holds its Lease.
func (d *CellDelegates) assess(ctx context.Context, enforcer string) error {
	kind, name := runtimev1alpha1.ProviderNetworkPlugin, enforcer
	if pool, ok := strings.CutPrefix(enforcer, runtimev1alpha1.VolumePoolEnforcerPrefix); ok {
		kind, name = runtimev1alpha1.ProviderVolumePool, pool
	}
	reports := &runtimev1alpha1.HostProviderStatusList{}
	if err := d.c.List(ctx, reports); err != nil {
		return err
	}
	for i := range reports.Items {
		r := &reports.Items[i]
		if r.Spec.ProviderRef.Kind != kind || r.Spec.ProviderRef.Name != name ||
			r.Status.ObservedGeneration == r.Generation && meta.IsStatusConditionTrue(r.Status.Conditions, runtimev1alpha1.ConditionProviderReady) {
			continue
		}
		provider, err := d.provider(enforcer)
		if err != nil {
			return err
		}
		assessed(r, metav1.Condition{Type: runtimev1alpha1.ConditionProviderReady, Status: metav1.ConditionTrue, Reason: runtimev1alpha1.ReasonReady})
		if err := ignoreRace(provider.Status().Update(ctx, r)); err != nil {
			return err
		}
	}
	return nil
}

// Hold makes the providers keep what hold names: a grant that is being
// deleted, or a Fence they have not enforced. nil holds nothing.
func (d *CellDelegates) Hold(hold func(client.Object) bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.hold = hold
}

func (d *CellDelegates) holds(obj client.Object) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.hold != nil && d.hold(obj)
}

func (d *CellDelegates) pass(ctx context.Context) error {
	if err := d.renew(ctx); err != nil {
		return err
	}
	for _, e := range d.enforcers {
		if d.isAway(e) {
			continue
		}
		if err := d.lead(ctx, e); err != nil {
			return fmt.Errorf("renewing the Lease of %s: %w", e, err)
		}
		if err := d.assess(ctx, e); err != nil {
			return fmt.Errorf("reporting on the hosts for %s: %w", e, err)
		}
	}
	vols, nets := &runtimev1alpha1.VolumeAttachmentList{}, &runtimev1alpha1.NetworkAttachmentList{}
	fences, instances := &runtimev1alpha1.FenceList{}, &runtimev1alpha1.MachineInstanceList{}
	for _, l := range []client.ObjectList{vols, nets, fences, instances} {
		if err := d.c.List(ctx, l); err != nil {
			return err
		}
	}
	var errs []error
	did := func(obj client.Object, err error) {
		if err := ignoreRace(err); err != nil {
			errs = append(errs, fmt.Errorf("%T %s: %w", obj, obj.GetName(), err))
		}
	}
	ready := map[string]bool{} // the executions' grants that are Ready
	for i := range vols.Items {
		if g := &vols.Items[i]; g.Spec.AssignmentRef != nil {
			did(g, d.grant(ctx, g, &g.Status.Phase, storagev1alpha1.FinalizerVolumeProvider, runtimev1alpha1.VolumePoolEnforcer(g.Labels[storagev1alpha1.LabelVolumePool])))
			ready[g.Namespace+"/"+g.Name] = g.Status.Phase == runtimev1alpha1.GrantPhaseReady
		}
	}
	for i := range nets.Items {
		if g := &nets.Items[i]; g.Spec.AssignmentRef != nil {
			did(g, d.grant(ctx, g, &g.Status.Phase, runtimev1alpha1.FinalizerNetworkProvider, g.Spec.PluginName()))
			ready[g.Namespace+"/"+g.Name] = g.Status.Phase == runtimev1alpha1.GrantPhaseReady
		}
	}
	for i := range fences.Items {
		if f := &fences.Items[i]; f.Spec.AssignmentRef != nil && !d.holds(f) {
			did(f, d.enforce(ctx, f))
		}
	}
	for i := range instances.Items {
		x := &instances.Items[i]
		if !x.DeletionTimestamp.IsZero() && x.Spec.Reservation == nil && binding.Holds(x) {
			// The scheduler held it for the host with the binding, and it ends only once that
			// lets go. One that only holds a place the scheduler lets go of itself.
			did(x, applyutil.DropFinalizer(ctx, d.c, d.c, x, runtimev1alpha1.FinalizerComputelet))
			continue
		}
		if !x.DeletionTimestamp.IsZero() || x.Spec.Role != runtimev1alpha1.RoleExecution && x.Spec.Reservation == nil {
			continue
		}
		held := types.UID("") // of the instance whose place x takes, as it is the first run of its delegation
		for _, i := range instances.Items {
			if i.Spec.Reservation != nil && x.Spec.Reservation == nil && i.Spec.HostRef != nil && i.Spec.MachineRef.UID == x.Spec.MachineRef.UID {
				held = i.UID
			}
		}
		did(x, d.place(ctx, x, held, ready))
	}
	return errors.Join(errs...)
}

func (d *CellDelegates) renew(ctx context.Context) error {
	d.mu.Lock()
	host := d.host
	d.mu.Unlock()
	if host == "" {
		return nil
	}
	lease := &coordinationv1.Lease{}
	if err := d.c.Get(ctx, client.ObjectKey{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: host}, lease); err != nil {
		return err
	}
	if lease.Spec.RenewTime != nil && time.Since(lease.Spec.RenewTime.Time) < time.Second {
		return nil
	}
	lease.Spec.RenewTime = ptr.To(metav1.NowMicro())
	return ignoreRace(d.c.Update(ctx, lease))
}

// grant is what the provider that enforces as enforcer does with the grant g:
// it accepts it, and releases it once it is being deleted. The scheduler holds a
// volume for the host, which lets go of it before that.
func (d *CellDelegates) grant(ctx context.Context, g client.Object, phase *runtimev1alpha1.GrantPhase, finalizer, enforcer string) error {
	if !g.GetDeletionTimestamp().IsZero() {
		if d.holds(g) {
			return nil
		}
		host, backend := controllerutil.RemoveFinalizer(g, runtimev1alpha1.FinalizerComputelet), controllerutil.RemoveFinalizer(g, finalizer)
		if !host && !backend {
			return nil
		}
		return d.c.Update(ctx, g)
	}
	d.mu.Lock()
	answers := !d.away[enforcer] && !d.silent[enforcer]
	d.mu.Unlock()
	if *phase == runtimev1alpha1.GrantPhaseReady || !answers {
		return nil
	}
	provider, err := d.provider(enforcer)
	if err != nil {
		return err
	}
	*phase = runtimev1alpha1.GrantPhaseReady
	return provider.Status().Update(ctx, g)
}

// enforce has every enforcer of f report it, each as itself.
func (d *CellDelegates) enforce(ctx context.Context, f *runtimev1alpha1.Fence) error {
	for _, enforcer := range f.Spec.Enforcers {
		if runtimev1alpha1.Enforcement(f, enforcer) != nil {
			continue
		}
		provider, err := d.provider(enforcer)
		if err != nil {
			return err
		}
		SetEnforcement(f, enforcer, runtimev1alpha1.FenceEnforcerEnforced, "")
		if err := provider.Status().Update(ctx, f); err != nil {
			return err
		}
	}
	return nil
}

// provider is a client of the provider that enforces as enforcer.
func (d *CellDelegates) provider(enforcer string) (client.Client, error) {
	return client.New(d.cell.ProviderConfig(enforcer), client.Options{Scheme: CellScheme()})
}

// place binds x to the host, if there is one, once its grants are ready, unless the
// scheduler does, and reports what it does there. x takes the place that the instance held has, if
// any.
func (d *CellDelegates) place(ctx context.Context, x *runtimev1alpha1.MachineInstance, held types.UID, ready map[string]bool) error {
	d.mu.Lock()
	host, scheduler := d.host, d.placed
	d.mu.Unlock()
	reserved := x.Spec.Reservation != nil
	waits := func(grant string) bool { return !reserved && grant != "" && !ready[x.Namespace+"/"+grant] }
	if host == "" || slices.ContainsFunc(x.Spec.Interfaces, func(i runtimev1alpha1.InstanceInterface) bool { return waits(i.AttachmentName) }) ||
		slices.ContainsFunc(x.Spec.Volumes, func(v runtimev1alpha1.InstanceVolume) bool { return waits(v.AttachmentName) }) {
		return nil
	}
	if x.Spec.HostRef == nil && scheduler {
		return nil
	}
	if x.Spec.HostRef == nil {
		entry, _, err := entryOf(ctx, d.c, x)
		if err != nil {
			return err
		}
		if err := reserve(ctx, d.c, x, host, entry, held); err != nil {
			return fmt.Errorf("reserving on host %s: %w", host, err)
		}
		if err := bindEntry(ctx, d.c, x, host); err != nil {
			return err
		}
	}
	if reserved {
		return nil // nothing runs there
	}
	state := runtimev1alpha1.InstanceStateRunning
	if x.Spec.Power == runtimev1alpha1.PowerOff {
		state = runtimev1alpha1.InstanceStateStopped
	}
	if c := meta.FindStatusCondition(x.Status.Conditions, runtimev1alpha1.ConditionReady); x.Status.State == state && x.Status.Host == host &&
		c != nil && c.ObservedGeneration == x.Generation {
		return nil
	}
	x.Status.State, x.Status.Host = state, host
	meta.SetStatusCondition(&x.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue,
		Reason: runtimev1alpha1.ReasonReady, ObservedGeneration: x.Generation})
	return d.c.Status().Update(ctx, x)
}
