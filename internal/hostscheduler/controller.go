// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/cellconfig"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/liveness"
	"github.com/ectobase/ectobase/internal/progress"
)

// FieldManager is the server-side-apply field manager of the host scheduler.
const FieldManager = runtimev1alpha1.FieldManagerHostScheduler

// BindingFieldManager is the field manager of the binding controller
// (cell-apiserver spec §4.4): it owns the host label of an instance's grant
// copies. The host scheduler plays that role in 2b; it moves with the
// scheduler in 2c.
const BindingFieldManager = "ectobase-host-binding"

// Reconciler binds the instances delivered to a pool cluster to live Hosts of
// their pool. It runs a single worker, so two bindings never race for one
// host's last room.
type Reconciler struct {
	client.Client
	// APIReader reads past the cache; nil means Client. The takeback reads
	// the instance and its grant copies through it (see takeBack).
	APIReader client.Reader
	// LeaseNamespace holds the hosts' Leases.
	LeaseNamespace string
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
	// Config reads the cell's configuration (cellconfig.Reader.Get); every
	// placement reads it anew. While the cell has none
	// (cellconfig.ErrMissing) nothing is placed: the instance is looked at
	// again every cellconfig.Retry.
	Config func(context.Context) (runtimev1alpha1.CellConfigurationSpec, error)
	// Tracker, when set, records every Reconcile in flight, by the local
	// wall clock, for the process's progress Lease (progress.Renewer).
	Tracker *progress.Tracker

	// leases times the hosts' Lease renewals by the local clock.
	leases liveness.Observer

	mu      sync.Mutex
	assumed map[types.UID]assumption
}

// assumption is a binding the scheduler made that its cache may not show yet.
type assumption struct {
	host      runtimev1alpha1.HostReference
	resources corev1.ResourceList
}

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	inst := &runtimev1alpha1.MachineInstance{}
	if err := r.Get(ctx, req.NamespacedName, inst); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !inst.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	if Rejected(inst) {
		// The binding is leaving; takeBack moves it to Unbound once it is
		// Released, and the unbind's event brings the instance back to be placed.
		return ctrl.Result{}, r.takeBack(ctx, req.NamespacedName)
	}

	// Binding is sticky: a set hostRef, or one this scheduler assumed, is
	// never changed. Once the cache shows the binding, with its host label,
	// it is not applied again; only a lost label, or a binding the cache
	// does not show yet, is. The one exception, a copy its host rejected for
	// want of room, is taken back above (see takeBack).
	if host, ok := r.binding(inst); ok {
		if inst.Spec.HostRef == nil || inst.Labels[runtimev1alpha1.LabelHost] != host.Name {
			if err := r.bind(ctx, inst, host); err != nil {
				return ctrl.Result{}, ignoreGone(err)
			}
		}
		// The binding is persisted (bind succeeded, or the cache shows it):
		// its grant copies follow it (spec §4.4 sequencing, step 3).
		if err := r.labelGrants(ctx, inst, host); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.setHostScheduled(ctx, inst, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, "bound to host "+host.Name)
	}
	if inst.Spec.PoolRef == nil {
		return ctrl.Result{}, nil
	}

	nets, vols, err := r.grants(ctx, inst)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !Bindable(inst, nets, vols) {
		// Grant copy changes re-enqueue the instance.
		return ctrl.Result{}, nil
	}

	cfg, err := r.config(ctx)
	if errors.Is(err, cellconfig.ErrMissing) {
		return ctrl.Result{RequeueAfter: cellconfig.Retry}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	pool := inst.Spec.PoolRef.Name
	hosts, instances, quarantineEnd, err := r.liveHosts(ctx, pool, cfg)
	if err != nil {
		return ctrl.Result{}, err
	}
	// Every NIC must fit a plugin of the host, within its capacity
	// (network-plugins spec §4.2), migration targets included. Only the
	// hosts the instance may go to otherwise are checked, so a misfit
	// message names none it could never take. This decides a new binding
	// only: a bound instance stays where it is whatever its host's plugins
	// do later, as its computelet keeps its interfaces.
	used, err := r.pluginUsage(ctx, instances)
	if err != nil {
		return ctrl.Result{}, err
	}
	siblings := SiblingHosts(inst, instances)
	fit, misfits := NetworkFit(Eligible(hosts, inst, siblings), NICs(inst, nets), used)
	name, ok := Place(fit, inst, siblings)
	if !ok {
		// Host changes, a Lease going live, instance deletions on the pool and
		// configuration changes re-enqueue its bindable unbound instances. A
		// quarantine ending makes no event: look again when the first ends.
		reason := runtimev1alpha1.ReasonNoFit
		if RejectedHosts(inst).Len() > 0 {
			// Hosts that rejected it never take it at this epoch: the
			// operator is told (see UnplacedMessage), and central shows it.
			reason = runtimev1alpha1.ReasonRejected
		}
		return ctrl.Result{RequeueAfter: quarantineEnd}, r.setHostScheduled(ctx, inst, metav1.ConditionFalse, reason, UnplacedMessage(inst, pool, misfits))
	}
	// The binding names the Host incarnation, read past the cache: a Host
	// the cache shows under an old UID is never bound to (allocation and
	// fencing design §4.9, §4.14).
	h := &runtimev1alpha1.Host{}
	if err := r.reader().Get(ctx, client.ObjectKey{Name: name}, h); err != nil {
		return ctrl.Result{}, fmt.Errorf("reading host %s: %w", name, err)
	}
	host := runtimev1alpha1.HostReference{Name: h.Name, UID: h.UID}
	if err := r.bind(ctx, inst, host); err != nil {
		return ctrl.Result{}, ignoreGone(err)
	}
	r.assume(inst.UID, host, inst.Spec.Class.Resources)
	if err := r.labelGrants(ctx, inst, host); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.setHostScheduled(ctx, inst, metav1.ConditionTrue, runtimev1alpha1.ReasonHostScheduled, "bound to host "+host.Name)
}

// grants loads the grant copies inst names, by name. A missing copy is left out.
func (r *Reconciler) grants(ctx context.Context, inst *runtimev1alpha1.MachineInstance) (map[string]*runtimev1alpha1.NetworkAttachment, map[string]*runtimev1alpha1.VolumeAttachment, error) {
	nets := map[string]*runtimev1alpha1.NetworkAttachment{}
	for _, iface := range inst.Spec.Interfaces {
		na := &runtimev1alpha1.NetworkAttachment{}
		err := r.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: iface.AttachmentName}, na)
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return nil, nil, fmt.Errorf("reading network attachment copy %s: %w", iface.AttachmentName, err)
		default:
			nets[na.Name] = na
		}
	}
	vols := map[string]*runtimev1alpha1.VolumeAttachment{}
	for _, vol := range inst.Spec.Volumes {
		if vol.AttachmentName == "" {
			continue
		}
		va := &runtimev1alpha1.VolumeAttachment{}
		err := r.Get(ctx, client.ObjectKey{Namespace: inst.Namespace, Name: vol.AttachmentName}, va)
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return nil, nil, fmt.Errorf("reading volume attachment copy %s: %w", vol.AttachmentName, err)
		default:
			vols[va.Name] = va
		}
	}
	return nets, vols, nil
}

// liveHosts returns pool's eligible hosts (LiveHosts, a Lease seen
// renewed) with their usage (the instances the
// cache shows bound, plus the bindings this scheduler assumed), and every
// instance copy the cache shows, with the assumed bindings it does not show
// yet folded into their spec.hostRef: SiblingHosts then sees a copy this
// scheduler bound moments ago, so two copies of one Machine bound within one
// cache lag never share a host. It also returns how long until the first of
// pool's hosts in quarantine leaves it (see hosteligibility.NextQuarantineEnd).
func (r *Reconciler) liveHosts(ctx context.Context, pool string, cfg runtimev1alpha1.CellConfigurationSpec) ([]HostInfo, []runtimev1alpha1.MachineInstance, time.Duration, error) {
	hosts := &runtimev1alpha1.HostList{}
	if err := r.List(ctx, hosts, client.MatchingLabels{runtimev1alpha1.LabelPool: pool}); err != nil {
		return nil, nil, 0, fmt.Errorf("listing hosts: %w", err)
	}
	leases := &coordinationv1.LeaseList{}
	if err := r.List(ctx, leases, client.InNamespace(r.LeaseNamespace)); err != nil {
		return nil, nil, 0, fmt.Errorf("listing host leases: %w", err)
	}
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, instances); err != nil {
		return nil, nil, 0, fmt.Errorf("listing instances: %w", err)
	}
	r.leases.Retain(r.LeaseNamespace, leases.Items)
	now := r.now()
	// A host counts once a renewal of its Lease was seen: a renewTime only
	// found (at a start) may have been written by a computelet long gone.
	live := func(lease *coordinationv1.Lease) bool { return r.leases.Renewed(lease, now) }
	used := r.usage(instances.Items)
	r.foldAssumed(instances.Items)
	return LiveHosts(pool, hosts.Items, leases.Items, used, live, now, cfg), instances.Items,
		hosteligibility.NextQuarantineEnd(hosts.Items, now, cfg), nil
}

// pluginUsage is PluginUsage over the pool cluster's network grant copies,
// for instances as liveHosts returned them (bindings the cache does not
// show yet folded in).
func (r *Reconciler) pluginUsage(ctx context.Context, instances []runtimev1alpha1.MachineInstance) (map[string]map[string]int64, error) {
	list := &runtimev1alpha1.NetworkAttachmentList{}
	if err := r.List(ctx, list); err != nil {
		return nil, fmt.Errorf("listing network attachment copies: %w", err)
	}
	nets := make(map[types.NamespacedName]*runtimev1alpha1.NetworkAttachment, len(list.Items))
	for i := range list.Items {
		nets[client.ObjectKeyFromObject(&list.Items[i])] = &list.Items[i]
	}
	return PluginUsage(instances, nets), nil
}

// usage is Usage plus the assumed bindings the cache does not show yet. An
// assumption is dropped once the cache shows the binding or the instance is gone.
func (r *Reconciler) usage(instances []runtimev1alpha1.MachineInstance) map[string]corev1.ResourceList {
	used := Usage(instances)
	r.mu.Lock()
	defer r.mu.Unlock()
	present := make(map[types.UID]bool, len(instances))
	for i := range instances {
		present[instances[i].UID] = true
		if instances[i].Spec.HostRef != nil {
			delete(r.assumed, instances[i].UID) // the cache has caught up
		}
	}
	for uid, a := range r.assumed {
		if !present[uid] {
			delete(r.assumed, uid) // the instance is gone
			continue
		}
		AddUsage(used, a.host.Name, a.resources)
	}
	return used
}

// foldAssumed sets, on each instance the cache shows unbound, the hostRef
// this scheduler assumed for it. instances are the scheduler's own copies,
// as listed; usage must have read them first, or it would take every
// assumption as caught up.
func (r *Reconciler) foldAssumed(instances []runtimev1alpha1.MachineInstance) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := range instances {
		if a, ok := r.assumed[instances[i].UID]; ok && instances[i].Spec.HostRef == nil {
			instances[i].Spec.HostRef = new(a.host)
		}
	}
}

// binding returns the host incarnation inst is bound to: its hostRef, or
// else the one this scheduler assumed for it.
func (r *Reconciler) binding(inst *runtimev1alpha1.MachineInstance) (runtimev1alpha1.HostReference, bool) {
	if inst.Spec.HostRef != nil {
		return *inst.Spec.HostRef, true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.assumed[inst.UID]
	return a.host, ok
}

func (r *Reconciler) assume(uid types.UID, host runtimev1alpha1.HostReference, resources corev1.ResourceList) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.assumed == nil {
		r.assumed = map[types.UID]assumption{}
	}
	r.assumed[uid] = assumption{host: host, resources: resources.DeepCopy()}
}

// bind applies inst's binding to host: spec.hostRef and the host label,
// guarded by inst's UID and the resourceVersion read, so a binding never
// replaces another one a stale read did not show: spec.hostRef changes only
// from unset to a host (bind) and from a host to unset (unbind), never from
// one host to another (the binding invariant, plan B, Deviations, Phase 4).
// The broker's spec apply never includes hostRef (InstanceReplica clears
// it: central refuses one, and placement is this scheduler's alone), so the
// two field managers never conflict over it.
func (r *Reconciler) bind(ctx context.Context, inst *runtimev1alpha1.MachineInstance, host runtimev1alpha1.HostReference) error {
	binding := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithResourceVersion(inst.ResourceVersion).
		WithLabels(map[string]string{runtimev1alpha1.LabelHost: host.Name}).
		WithSpec(runtimeac.MachineInstanceSpec().WithHostRef(runtimeac.HostReference().WithName(host.Name).WithUID(host.UID)))
	if err := r.Apply(ctx, binding, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("binding instance to host %s (%s): %w", host.Name, host.UID, err)
	}
	// A first binding bumps metadata.generation; stamp the condition with
	// the generation the apiserver actually assigned.
	if binding.Generation != nil {
		inst.Generation = *binding.Generation
	}
	return nil
}

// ownedGrants returns the grant copies inst controls (controller owner
// reference to its UID), as reader lists them in inst's namespace.
func ownedGrants(ctx context.Context, reader client.Reader, inst *runtimev1alpha1.MachineInstance) ([]client.Object, error) {
	nets := &runtimev1alpha1.NetworkAttachmentList{}
	if err := reader.List(ctx, nets, client.InNamespace(inst.Namespace)); err != nil {
		return nil, fmt.Errorf("listing network attachment copies: %w", err)
	}
	vols := &runtimev1alpha1.VolumeAttachmentList{}
	if err := reader.List(ctx, vols, client.InNamespace(inst.Namespace)); err != nil {
		return nil, fmt.Errorf("listing volume attachment copies: %w", err)
	}
	var owned []client.Object
	for i := range nets.Items {
		if controlledBy(&nets.Items[i], inst.UID) {
			owned = append(owned, &nets.Items[i])
		}
	}
	for i := range vols.Items {
		if controlledBy(&vols.Items[i], inst.UID) {
			owned = append(owned, &vols.Items[i])
		}
	}
	return owned, nil
}

// controlledBy: obj's controller is the MachineInstance with uid.
func controlledBy(obj metav1.Object, uid types.UID) bool {
	c := metav1.GetControllerOfNoCopy(obj)
	return c != nil && c.Kind == "MachineInstance" && c.APIVersion == runtimev1alpha1.SchemeGroupVersion.String() && c.UID == uid
}

// hostLabel is the binding controller's apply on grant g: the host label set
// to host's name and the host-uid annotation to its UID, in one write,
// guarded by g's UID.
func hostLabel(g client.Object, host runtimev1alpha1.HostReference) runtime.ApplyConfiguration {
	labels := map[string]string{runtimev1alpha1.LabelHost: host.Name}
	annotations := map[string]string{runtimev1alpha1.AnnotationHostUID: string(host.UID)}
	switch g.(type) {
	case *runtimev1alpha1.NetworkAttachment:
		return runtimeac.NetworkAttachment(g.GetName(), g.GetNamespace()).WithUID(g.GetUID()).WithLabels(labels).WithAnnotations(annotations)
	default:
		return runtimeac.VolumeAttachment(g.GetName(), g.GetNamespace()).WithUID(g.GetUID()).WithLabels(labels).WithAnnotations(annotations)
	}
}

// removal is a merge patch that removes the host label and, for an
// instance, spec.hostRef, for a grant copy the host-uid annotation, whoever owns them (cell-apiserver spec §4.2: a
// removal by apply omission would leave a field another manager co-owns).
// It carries the object's UID and resourceVersion rv, so it conflicts with
// any change since rv, a replacement included.
func removal(uid types.UID, rv string, instance bool) client.Patch {
	body := map[string]any{"metadata": map[string]any{
		"uid": uid, "resourceVersion": rv,
		"labels": map[string]any{runtimev1alpha1.LabelHost: nil},
	}}
	if instance {
		body["spec"] = map[string]any{"hostRef": nil}
	} else {
		body["metadata"].(map[string]any)["annotations"] = map[string]any{runtimev1alpha1.AnnotationHostUID: nil}
	}
	raw, err := json.Marshal(body)
	if err != nil {
		panic(err) // a map of strings and nils
	}
	return client.RawPatch(types.MergePatchType, raw)
}

// labelGrants labels every grant copy inst controls with host, its Bound
// binding (spec §4.4 step 3), as the cache shows them; a copy the cache does
// not show yet enqueues inst once it does (grantToInstance). It labels only
// while inst, read past the cache, is bound to host and neither rejected nor
// being deleted: a label is set only while its owner is bound to that host
// (the binding invariant, plan B, Deviations, Phase 4). The read cannot race
// an unbind: only this reconciler unbinds, and never for the same instance
// at once.
func (r *Reconciler) labelGrants(ctx context.Context, inst *runtimev1alpha1.MachineInstance, host runtimev1alpha1.HostReference) error {
	fresh := &runtimev1alpha1.MachineInstance{}
	if err := r.reader().Get(ctx, client.ObjectKeyFromObject(inst), fresh); err != nil {
		return client.IgnoreNotFound(err)
	}
	if fresh.UID != inst.UID || fresh.Spec.HostRef == nil || *fresh.Spec.HostRef != host || Rejected(fresh) || !fresh.DeletionTimestamp.IsZero() {
		return nil
	}
	grants, err := ownedGrants(ctx, r.Client, inst)
	if err != nil {
		return err
	}
	for _, g := range grants {
		if g.GetLabels()[runtimev1alpha1.LabelHost] == host.Name && g.GetAnnotations()[runtimev1alpha1.AnnotationHostUID] == string(host.UID) {
			continue
		}
		if err := r.Apply(ctx, hostLabel(g, host), client.FieldOwner(BindingFieldManager), client.ForceOwnership); ignoreGone(err) != nil {
			return fmt.Errorf("labelling grant copy %s with host %s (%s): %w", g.GetName(), host.Name, host.UID, err)
		}
	}
	return nil
}

// takeBack moves a rejected instance's binding from Released to Unbound
// (cell-apiserver spec §4.4). It reads the instance and the grant copies it
// controls past the cache and does nothing unless the instance as read is
// rejected by its host, not being deleted, and no computelet finalizer
// remains on it or any of the copies: the release that drops the last one
// enqueues the instance again (For, grantToInstance). Then it sends every
// checked copy, labelled or not, a patch that removes its host label and
// carries the copy's resourceVersion as read (on an unlabelled copy a
// no-op that still checks it; see removal), and only then records the
// rejecting host and unbinds, both guarded by the instance's
// resourceVersion (see unbind). A hold committed after the read changes its
// object's resourceVersion, so the write conflicts and nothing is rebound
// while the hold exists: the takeback never relies on a read alone. A
// conflict ends the takeback without an error: the change behind it
// enqueues the instance again.
//
// The label only keeps a copy in its host's selected lists and watches;
// a host's access to a copy comes from the owner instance's hostRef and
// UID (spec §4.5, §10a), which the unbind takes away.
func (r *Reconciler) takeBack(ctx context.Context, key types.NamespacedName) error {
	inst := &runtimev1alpha1.MachineInstance{}
	if err := r.reader().Get(ctx, key, inst); err != nil {
		return client.IgnoreNotFound(err)
	}
	grants, err := ownedGrants(ctx, r.reader(), inst)
	if err != nil {
		return err
	}
	held := binding.Holds(inst) || slices.ContainsFunc(grants, func(g client.Object) bool { return binding.Holds(g) })
	if f := binding.Of(inst, held); f.State() != binding.Released || !f.Rejected || f.Deleting {
		// Only a rejection is taken back; a deleting instance keeps its
		// binding until it is gone.
		return nil
	}
	for _, g := range grants {
		err := r.Patch(ctx, g, removal(g.GetUID(), g.GetResourceVersion(), false), client.FieldOwner(BindingFieldManager))
		switch {
		case apierrors.IsNotFound(err):
		case apierrors.IsConflict(err):
			logf.FromContext(ctx).V(1).Info("a checked grant copy changed before the takeback's write", "grant", g.GetName())
			return nil
		case err != nil:
			return fmt.Errorf("unlabelling grant copy %s: %w", g.GetName(), err)
		}
	}
	err = r.unbind(ctx, inst)
	if apierrors.IsConflict(err) {
		logf.FromContext(ctx).V(1).Info("the instance changed before the takeback's write", "err", err)
		return nil
	}
	return ignoreGone(err)
}

// reader reads past the cache.
func (r *Reconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// RejectedFieldManager is the field manager under which the host scheduler
// records the hosts that rejected an instance (AnnotationRejectedHosts). A
// manager of its own keeps a binding's apply under FieldManager, which
// leaves the annotation out, from removing it.
const RejectedFieldManager = "ectobase-hostscheduler-rejected"

// unbind takes back inst's binding to the host that rejected it for want of
// room (terminated-recovery spec §3; see Rejected). It first records that
// host in AnnotationRejectedHosts (under RejectedFieldManager, guarded by
// inst's UID and the resourceVersion read, so a copy changed since stays as
// it is), which then lists every host that rejected it, none of which binds
// it again (see Eligible); the record is durable before the binding goes.
// Then a patch removes spec.hostRef and the host label, whoever co-owns them
// (see removal), guarded by the resourceVersion the record left, and any
// binding assumed for inst is forgotten. This is the one exception to
// sticky bindings: the rejecting host never created the machine, and its
// computelet released what it acquired before it let go of the copy.
func (r *Reconciler) unbind(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
	host := inst.Spec.HostRef.Name
	hosts := RejectedHosts(inst)
	hosts.Insert(host)
	record := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithResourceVersion(inst.ResourceVersion).
		WithAnnotations(map[string]string{runtimev1alpha1.AnnotationRejectedHosts: strings.Join(sets.List(hosts), ",")})
	if err := r.Apply(ctx, record, client.FieldOwner(RejectedFieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("recording that host %s rejected the instance: %w", host, err)
	}
	if record.ResourceVersion == nil {
		return fmt.Errorf("recording that host %s rejected the instance: no resourceVersion came back", host)
	}
	if err := r.Patch(ctx, inst.DeepCopy(), removal(inst.UID, *record.ResourceVersion, true), client.FieldOwner(FieldManager)); err != nil {
		return fmt.Errorf("taking back the binding of an instance host %s rejected: %w", host, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.assumed, inst.UID)
	return nil
}

// config reads the cell's configuration; without a Config, none.
func (r *Reconciler) config(ctx context.Context) (runtimev1alpha1.CellConfigurationSpec, error) {
	if r.Config == nil {
		return runtimev1alpha1.CellConfigurationSpec{}, errors.New("the host scheduler has no configuration reader")
	}
	return r.Config(ctx)
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// setHostScheduled applies the HostScheduled condition. It writes nothing when
// the condition, its ObservedGeneration included, is unchanged, and keeps
// lastTransitionTime unless the status flips.
func (r *Reconciler) setHostScheduled(ctx context.Context, inst *runtimev1alpha1.MachineInstance, status metav1.ConditionStatus, reason, message string) error {
	transition := metav1.Now()
	if c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled); c != nil && c.Status == status {
		if c.Reason == reason && c.Message == message && c.ObservedGeneration == inst.Generation {
			return nil
		}
		transition = c.LastTransitionTime
	}
	condition := metav1ac.Condition().
		WithType(runtimev1alpha1.ConditionHostScheduled).
		WithStatus(status).
		WithReason(reason).
		WithMessage(message).
		WithObservedGeneration(inst.Generation).
		WithLastTransitionTime(transition)
	obj := runtimeac.MachineInstance(inst.Name, inst.Namespace).
		WithUID(inst.UID).
		WithStatus(runtimeac.MachineInstanceStatus().WithConditions(condition))
	if err := r.Status().Apply(ctx, obj, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return ignoreGone(fmt.Errorf("setting %s condition: %w", runtimev1alpha1.ConditionHostScheduled, err))
	}
	return nil
}

// ignoreGone drops the errors of an apply whose object was deleted after it
// was read: the UID precondition makes the apiserver answer 409 Conflict (or
// 404) instead of creating an orphan.
func ignoreGone(err error) error {
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil
	}
	return err
}

// unboundIn returns a request for every instance of pool that a host with
// room could take now: unbound, Active, not terminating, and with every grant
// copy Ready (see Bindable). They are what a change that may make room on
// pool wakes up.
func (r *Reconciler) unboundIn(ctx context.Context, pool string) []reconcile.Request {
	if pool == "" {
		return nil
	}
	return r.unbound(ctx, func(p string) bool { return p == pool })
}

// unbound returns a request for every instance a host with room could take
// now (see unboundIn) on a pool that matches.
func (r *Reconciler) unbound(ctx context.Context, matches func(pool string) bool) []reconcile.Request {
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := r.List(ctx, instances); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range instances.Items {
		inst := &instances.Items[i]
		if inst.Spec.PoolRef == nil || !matches(inst.Spec.PoolRef.Name) || inst.Spec.HostRef != nil || !inst.DeletionTimestamp.IsZero() {
			continue
		}
		nets, vols, err := r.grants(ctx, inst)
		if err != nil || !Bindable(inst, nets, vols) {
			// An instance waiting for grants is woken by its grant copies.
			continue
		}
		reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(inst)})
	}
	return reqs
}

// poolOfHost returns the pool of the Host named host, or "" if there is none.
func (r *Reconciler) poolOfHost(ctx context.Context, host string) string {
	h := &runtimev1alpha1.Host{}
	if err := r.Get(ctx, client.ObjectKey{Name: host}, h); err != nil {
		return ""
	}
	return h.Labels[runtimev1alpha1.LabelPool]
}

// SetupWithManager registers the host scheduler with a single worker.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Config == nil {
		return errors.New("no configuration reader (Config)")
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	grantToInstance := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		var instance string
		switch g := obj.(type) {
		case *runtimev1alpha1.NetworkAttachment:
			instance = g.Spec.InstanceName
		case *runtimev1alpha1.VolumeAttachment:
			instance = g.Spec.InstanceName
		}
		if instance == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: instance}}}
	})

	// A change that may make room on a pool wakes that pool's instances
	// waiting for room: a Host added, changed or removed (on an update, the
	// pool before and after), a Lease going live, or an instance deleted.
	byHost := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		return r.unboundIn(ctx, obj.GetLabels()[runtimev1alpha1.LabelPool])
	})
	byLeaseHost := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		return r.unboundIn(ctx, r.poolOfHost(ctx, obj.GetName()))
	})
	// A change of the cell's configuration (a quarantine shortened or
	// lengthened, the configuration created at last) may make room on any
	// pool, or take it away: every waiting instance looks again at once.
	byConfiguration := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
		return r.unbound(ctx, func(string) bool { return true })
	})
	byInstancePool := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		inst, ok := obj.(*runtimev1alpha1.MachineInstance)
		if !ok || inst.Spec.PoolRef == nil {
			return nil
		}
		return r.unboundIn(ctx, inst.Spec.PoolRef.Name)
	})

	// Only a Lease going live makes room: a renewal seen to happen after the
	// one before had expired or was only found (liveness.Observer.BecameLive).
	// A heartbeat renewing a live Lease does not, nor does a Lease only
	// found (at a start), and a Lease lapsing or removed takes room away.
	asLease := func(obj client.Object) *coordinationv1.Lease {
		lease, _ := obj.(*coordinationv1.Lease)
		return lease
	}
	leaseWentLive := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return e.Object.GetNamespace() == r.LeaseNamespace && r.leases.BecameLive(asLease(e.Object), r.now())
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectNew.GetNamespace() == r.LeaseNamespace && r.leases.BecameLive(asLease(e.ObjectNew), r.now())
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	deleted := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	return ctrl.NewControllerManagedBy(mgr).
		Named("host-scheduler").
		For(&runtimev1alpha1.MachineInstance{}).
		Watches(&runtimev1alpha1.NetworkAttachment{}, grantToInstance).
		Watches(&runtimev1alpha1.VolumeAttachment{}, grantToInstance).
		Watches(&runtimev1alpha1.Host{}, byHost).
		Watches(&coordinationv1.Lease{}, byLeaseHost, builder.WithPredicates(leaseWentLive)).
		Watches(&runtimev1alpha1.MachineInstance{}, byInstancePool, builder.WithPredicates(deleted)).
		Watches(&runtimev1alpha1.CellConfiguration{}, byConfiguration).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Complete(r.tracked())
}
