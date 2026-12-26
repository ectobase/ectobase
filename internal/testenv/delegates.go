// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/onsi/gomega"

	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/pkg/providerreport"
)

// DelegateStep is something Delegates does with a base grant or a Fence.
type DelegateStep string

const (
	// StepDelegate answers a base grant: Delegated=True, and Ready once it is
	// placed. Before it a grant is Constrained, and an interface's has its
	// context.
	StepDelegate DelegateStep = "Delegate"
	// StepRelease drops the provider's finalizer of a base grant being deleted.
	StepRelease DelegateStep = "Release"
)

// StepFence reports enforcer of a Fence Enforced.
func StepFence(enforcer string) DelegateStep { return DelegateStep("Fence by " + enforcer) }

// Delegates writes to central what the provider libraries write for pools and
// plugins that support delegation, without a backend: the capability, Ready
// and the provider Lease, and per step what DelegateStep says. It stands in
// for them until they call Delegate themselves; what a backend decides is not
// tested with it.
type Delegates struct {
	c, provider client.Client
	admin       *rest.Config
	identity    string

	passing sync.Mutex // held during a pass; taken before mu

	mu       sync.Mutex
	pools    []string
	plugins  []string
	stopped  map[string]bool // provider Leases no longer renewed
	placed   bool            // see AfterPlacement
	live     func(client.Object) bool
	hold     func(DelegateStep, client.Object) bool
	renewals int
}

// StartDelegates runs a Delegates, under a provider identity of its own,
// until the suite, or the spec that started it, ends.
func StartDelegates(ctx context.Context, c client.Client, admin *rest.Config, identity string) *Delegates {
	cfg, _ := ProviderIdentity(ctx, admin, identity)
	d := &Delegates{c: c, provider: ProviderClient(cfg, c.Scheme()), admin: admin, identity: identity, stopped: map[string]bool{}}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for runCtx.Err() == nil {
			if err := d.pass(runCtx); err != nil && runCtx.Err() == nil {
				_, _ = fmt.Fprintf(ginkgo.GinkgoWriter, "delegates: %v\n", err)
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

// Pool registers VolumePool name, served by d and Ready.
func (d *Delegates) Pool(ctx context.Context, name string) {
	RegisterVolumePool(ctx, d.c, d.admin, name, d.identity)
	d.mu.Lock()
	d.pools = append(d.pools, name)
	d.mu.Unlock()
	d.Says(ctx, name, true, true)
}

// Plugin registers NetworkPlugin name, served by d and Ready, with a class of
// its name.
func (d *Delegates) Plugin(ctx context.Context, name string) {
	RegisterNetworkPlugin(ctx, d.c, d.admin, name, d.identity)
	CreateNetworkClass(ctx, d.c, name, name, networkingv1alpha1.HostFencingNotRequired)
	d.mu.Lock()
	d.plugins = append(d.plugins, name)
	d.mu.Unlock()
	d.Says(ctx, name, true, true)
}

// Says sets whether d's pool or plugin name supports delegation and is Ready.
func (d *Delegates) Says(ctx context.Context, name string, supports, ready bool) {
	d.mu.Lock()
	isPool := slices.Contains(d.pools, name)
	d.mu.Unlock()
	cond := metav1.Condition{Type: storagev1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Ready"}
	if !ready {
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, "EndpointsUnavailable", "told to be unavailable"
	}
	gomega.Eventually(func(g gomega.Gomega) {
		if isPool {
			p := &storagev1alpha1.VolumePool{}
			g.Expect(d.provider.Get(ctx, client.ObjectKey{Name: name}, p)).To(gomega.Succeed())
			p.Status.Capabilities = nil
			if supports {
				p.Status.Capabilities = []string{storagev1alpha1.VolumePoolCapabilityDelegation}
			}
			meta.SetStatusCondition(&p.Status.Conditions, cond)
			g.Expect(d.provider.Status().Update(ctx, p)).To(gomega.Succeed())
			return
		}
		p := &networkingv1alpha1.NetworkPlugin{}
		g.Expect(d.provider.Get(ctx, client.ObjectKey{Name: name}, p)).To(gomega.Succeed())
		p.Status.Capabilities = nil
		if supports {
			p.Status.Capabilities = []string{networkingv1alpha1.NetworkPluginCapabilityDelegation}
		}
		cond.Type = networkingv1alpha1.ConditionNetworkPluginReady
		meta.SetStatusCondition(&p.Status.Conditions, cond)
		g.Expect(d.provider.Status().Update(ctx, p)).To(gomega.Succeed())
	}).Should(gomega.Succeed())
}

// Reaches says from which cells d's pool name can be reached, as the volumeprovider
// does. Only their hosts get a report of it before they have a grant. Without it, no
// cell is one.
func (d *Delegates) Reaches(ctx context.Context, name string, cells *metav1.LabelSelector) {
	gomega.Eventually(func(g gomega.Gomega) {
		p := &storagev1alpha1.VolumePool{}
		g.Expect(d.provider.Get(ctx, client.ObjectKey{Name: name}, p)).To(gomega.Succeed())
		p.Status.ReachableFrom = cells
		g.Expect(d.provider.Status().Update(ctx, p)).To(gomega.Succeed())
	}).Should(gomega.Succeed())
}

// Provider acts as d's provider identity.
func (d *Delegates) Provider() client.Client { return d.provider }

// Runs sets whether the provider Lease of name is renewed.
func (d *Delegates) Runs(name string, runs bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stopped[name] = !runs
}

// AfterPlacement makes d wait for an interface's grant to be placed before it
// delegates it, as the network library does: Prepare comes first, and needs
// the cell. Without it d does not wait, for suites that run no scheduler.
func (d *Delegates) AfterPlacement() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.placed = true
}

// MigratesLive makes d say of every base grant that live names, with its delegation, that
// its Machine may migrate live; nil names none.
func (d *Delegates) MigratesLive(live func(client.Object) bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.live = live
}

// Hold makes d leave out every step that hold names; nil holds none.
//
// It counts once Hold returns: a pass that began before, and goes by what was held then, is
// over. hold must not call it.
func (d *Delegates) Hold(hold func(DelegateStep, client.Object) bool) {
	d.passing.Lock()
	defer d.passing.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()
	d.hold = hold
}

// delegateLease is how long a provider Lease of d lives without a renewal.
const delegateLease = 2 * time.Second

func (d *Delegates) pass(ctx context.Context) error {
	d.passing.Lock()
	defer d.passing.Unlock()
	d.mu.Lock()
	pools, plugins, hold, placed, live := slices.Clone(d.pools), slices.Clone(d.plugins), d.hold, d.placed, d.live
	var leases []string
	if d.renewals++; d.renewals%5 == 1 {
		for _, p := range pools {
			if !d.stopped[p] {
				leases = append(leases, runtimev1alpha1.VolumeProviderLeaseName(p))
			}
		}
		for _, p := range plugins {
			if !d.stopped[p] {
				leases = append(leases, runtimev1alpha1.ProviderLeaseName(p))
			}
		}
	}
	d.mu.Unlock()
	held := func(step DelegateStep, obj client.Object) bool { return hold != nil && hold(step, obj) }

	for _, name := range leases {
		if err := d.renew(ctx, name); err != nil {
			return err
		}
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := d.c.List(ctx, vols); err != nil {
		return err
	}
	for i := range vols.Items {
		g := &vols.Items[i]
		if g.Spec.Delegation != nil && slices.Contains(pools, g.Labels[storagev1alpha1.LabelVolumePool]) {
			s := served{finalizer: storagev1alpha1.FinalizerVolumeProvider, phase: &g.Status.Phase, conds: &g.Status.Conditions, placed: g.Spec.CellRef != nil}
			if live != nil && live(g) {
				s.live = &g.Status.LiveMigration
			}
			if err := d.serve(ctx, g, s, held); err != nil {
				return err
			}
		}
	}
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := d.c.List(ctx, nets); err != nil {
		return err
	}
	for i := range nets.Items {
		g := &nets.Items[i]
		if g.Spec.Delegation != nil && slices.Contains(plugins, g.Spec.PluginName()) {
			s := served{finalizer: runtimev1alpha1.FinalizerNetworkProvider, phase: &g.Status.Phase, conds: &g.Status.Conditions, placed: g.Spec.CellRef != nil,
				context: &g.Status.Context, waits: placed}
			if live != nil && live(g) {
				s.live = &g.Status.LiveMigration
			}
			if err := d.serve(ctx, g, s, held); err != nil {
				return err
			}
		}
	}
	fences := &runtimev1alpha1.FenceList{}
	if err := d.c.List(ctx, fences); err != nil {
		return err
	}
	for i := range fences.Items {
		if err := d.enforce(ctx, &fences.Items[i], pools, plugins, held); err != nil {
			return err
		}
	}
	return nil
}

// served is what serve reads and writes of a base grant.
type served struct {
	finalizer string
	phase     *runtimev1alpha1.GrantPhase
	conds     *[]metav1.Condition
	placed    bool    // it has a cell
	context   *[]byte // status.context of an interface's grant
	waits     bool    // it is not delegated before it is placed
	live      *bool   // status.liveMigration, if d says that
}

// serve makes the libraries' writes in their order, each one of its own:
// Constrained, the context of an interface, Delegated, Ready.
func (d *Delegates) serve(ctx context.Context, g client.Object, s served, held func(DelegateStep, client.Object) bool) error {
	if !g.GetDeletionTimestamp().IsZero() {
		// As the libraries: released once nobody but central holds it.
		foreign := slices.ContainsFunc(g.GetFinalizers(), func(f string) bool { return f != s.finalizer && f != runtimev1alpha1.FinalizerDelegation })
		if foreign || held(StepRelease, g) || !controllerutil.RemoveFinalizer(g, s.finalizer) {
			return nil
		}
		return ignoreRace(d.c.Update(ctx, g))
	}
	if *s.phase == "" {
		*s.phase = runtimev1alpha1.GrantPhaseConstrained
		if err := d.c.Status().Update(ctx, g); err != nil {
			return ignoreRace(err)
		}
	}
	if s.waits && !s.placed {
		return nil
	}
	if s.context != nil && len(*s.context) == 0 {
		*s.context = []byte("prepared for " + g.GetName())
		if err := d.c.Status().Update(ctx, g); err != nil {
			return ignoreRace(err)
		}
	}
	if held(StepDelegate, g) {
		return nil
	}
	// One that is there already may be a test's.
	if meta.FindStatusCondition(*s.conds, runtimev1alpha1.ConditionDelegated) == nil {
		if s.live != nil {
			*s.live = true
		}
		meta.SetStatusCondition(s.conds, metav1.Condition{Type: runtimev1alpha1.ConditionDelegated, Status: metav1.ConditionTrue,
			Reason: runtimev1alpha1.ReasonDelegated, ObservedGeneration: g.GetGeneration()})
		if err := d.c.Status().Update(ctx, g); err != nil {
			return ignoreRace(err)
		}
	}
	if !s.placed || *s.phase == runtimev1alpha1.GrantPhaseReady || !meta.IsStatusConditionTrue(*s.conds, runtimev1alpha1.ConditionDelegated) {
		return nil
	}
	*s.phase = runtimev1alpha1.GrantPhaseReady
	meta.SetStatusCondition(s.conds, metav1.Condition{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionTrue,
		Reason: runtimev1alpha1.ReasonReady, ObservedGeneration: g.GetGeneration()})
	return ignoreRace(d.c.Status().Update(ctx, g))
}

func (d *Delegates) enforce(ctx context.Context, f *runtimev1alpha1.Fence, pools, plugins []string, held func(DelegateStep, client.Object) bool) error {
	changed := false
	for _, name := range f.Spec.Enforcers {
		mine := slices.Contains(plugins, name) || slices.ContainsFunc(pools, func(p string) bool { return runtimev1alpha1.VolumePoolEnforcer(p) == name })
		done := meta.IsStatusConditionTrue(f.Status.Conditions, runtimev1alpha1.ConditionComplete) || runtimev1alpha1.Enforcement(f, name) != nil
		if !mine || done || held(StepFence(name), f) {
			continue
		}
		SetEnforcement(f, name, runtimev1alpha1.FenceEnforcerEnforced, "")
		changed = true
	}
	if !changed {
		return nil
	}
	return ignoreRace(d.provider.Status().Update(ctx, f))
}

func (d *Delegates) renew(ctx context.Context, name string) error {
	key := client.ObjectKey{Namespace: runtimev1alpha1.DefaultProviderLeaseNamespace, Name: name}
	lease := &coordinationv1.Lease{}
	err := d.c.Get(ctx, key, lease)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	lease.Namespace, lease.Name = key.Namespace, key.Name
	// Its assessments progress: central would make its hosts' reports stale.
	metav1.SetMetaDataAnnotation(&lease.ObjectMeta, runtimev1alpha1.AnnotationAssessmentSequence, strconv.FormatInt(providerreport.Sequence(lease)+1, 10))
	lease.Spec.HolderIdentity = ptr.To("delegates")
	lease.Spec.LeaseDurationSeconds = ptr.To(int32(delegateLease.Seconds()))
	lease.Spec.RenewTime = ptr.To(metav1.NowMicro())
	if err != nil {
		return ignoreRace(d.c.Create(ctx, lease))
	}
	return ignoreRace(d.c.Update(ctx, lease))
}

// ignoreRace drops the errors of a write another came before.
func ignoreRace(err error) error {
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) || apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// SetEnforcement has f say in memory what the enforcer name reports about f as it was
// read.
func SetEnforcement(f *runtimev1alpha1.Fence, name string, phase runtimev1alpha1.FenceEnforcerPhase, message string) {
	entry := runtimev1alpha1.FenceEnforcerStatus{Name: name, Phase: phase, Message: message, ObservedGeneration: f.Generation}
	if e := runtimev1alpha1.EnforcerStatus(f, name); e != nil {
		*e = entry
		return
	}
	f.Status.Enforcers = append(f.Status.Enforcers, entry)
}
