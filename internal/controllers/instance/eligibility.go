// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// Delegated reports whether m's current epoch is delegated to its cell. The
// range is written with the epoch, so this one field tells, whatever became
// of the class, and also before the epoch's assignment exists.
func Delegated(m *computev1alpha1.Machine) bool {
	return m.Status.Epoch > 0 && m.Status.DelegatedUpToEpoch > m.Status.Epoch
}

// NextEpoch is the epoch m moves to next: above its epoch, above every epoch
// a migration attempt took, and above the last range a cell got. None of
// those is ever used again.
func NextEpoch(m *computev1alpha1.Machine) int64 {
	next := max(m.Status.Epoch, m.Status.DelegatedUpToEpoch)
	if st := m.Status.Migration; st != nil {
		next = max(next, st.LastAttemptEpoch)
	}
	return next + 1
}

// refusalOrder is the order of the reasons why a Machine is not delegated
// (DelegationReady): the first that holds is shown.
var refusalOrder = []string{
	computev1alpha1.ReasonEpochsExhausted,
	computev1alpha1.ReasonNoPersistentVolume,
	computev1alpha1.ReasonProviderDoesNotSupportDelegation,
	computev1alpha1.ReasonNoProvider,
	computev1alpha1.ReasonProviderUnavailable,
	computev1alpha1.ReasonIntegrityIncident,
}

// refusals are the reasons found, each with its messages.
type refusals map[string][]string

func (r refusals) add(reason, format string, args ...any) {
	r[reason] = append(r[reason], fmt.Sprintf(format, args...))
}

func (r refusals) merge(o refusals) {
	for reason, msgs := range o {
		r[reason] = append(r[reason], msgs...)
	}
}

// first is the first reason in refusalOrder and its messages, "" for none.
func (r refusals) first() (reason, message string) {
	for _, reason := range refusalOrder {
		if msgs := r[reason]; len(msgs) > 0 {
			return reason, strings.Join(msgs, "; ")
		}
	}
	return "", ""
}

// condition is DelegationReady=False for the first reason, nil for none.
func (r refusals) condition() *metav1.Condition {
	reason, message := r.first()
	if reason == "" {
		return nil
	}
	return &metav1.Condition{Type: computev1alpha1.ConditionDelegationReady, Status: metav1.ConditionFalse, Reason: reason, Message: message}
}

// Ineligible returns why m cannot be delegated at epoch, as DelegationReady
// shows it, or nil if it can. It is asked before the epoch is taken: with a
// reason, no epoch is taken and no instance created. It goes by what the
// providers advertise and report, never by who they are:
//   - the ranges of the Machine and of every volume fit
//   - there is a persistent volume, which is what keeps two executions apart
//   - the pool of every persistent volume, and the plugin of every interface,
//     supports delegation, runs, is Ready and has no open integrity incident
//
// A Volume that does not exist or is on no pool yet has no provider to ask,
// so it counts as NoProvider. Everything is read past the cache but the
// provider's Lease, which is timed by the local clock, and the incidents.
func (r *Reconciler) Ineligible(ctx context.Context, m *computev1alpha1.Machine, epoch int64) (*metav1.Condition, error) {
	out := refusals{}
	if _, err := runtimev1alpha1.DelegatedRangeEnd(epoch, runtimev1alpha1.MaxDelegatedMachineEpoch); err != nil {
		out.add(computev1alpha1.ReasonEpochsExhausted, "the Machine: %v", err)
	}
	persistent := false
	for _, mv := range m.Spec.Volumes {
		if mv.VolumeRef == nil {
			continue
		}
		persistent = true
		vol := &storagev1alpha1.Volume{}
		found, err := lookupIn(ctx, r.APIReader, vol, client.ObjectKey{Namespace: m.Namespace, Name: mv.VolumeRef.Name})
		if err != nil {
			return nil, fmt.Errorf("reading volume %s: %w", mv.VolumeRef.Name, err)
		}
		if !found {
			out.add(computev1alpha1.ReasonNoProvider, "volume %s: Volume %s does not exist", mv.Name, mv.VolumeRef.Name)
			continue
		}
		refused, err := r.volumeRefusals(ctx, mv.Name, vol)
		if err != nil {
			return nil, err
		}
		out.merge(refused)
	}
	if !persistent {
		out.add(computev1alpha1.ReasonNoPersistentVolume, "a delegated Machine needs a persistent volume: nothing else keeps two executions of it apart")
	}
	networks, err := r.networks(ctx, m, epoch)
	if noClass := classNotFound(ctx, err); noClass != nil {
		out.add(computev1alpha1.ReasonNoProvider, "%s", ClassNotFound(noClass).Message)
	} else if err != nil {
		return nil, err
	}
	for _, iface := range m.Spec.Interfaces {
		if res, ok := networks[iface.Name]; ok {
			refused, err := r.pluginRefusals(ctx, iface.Name, res.PluginRef)
			if err != nil {
				return nil, err
			}
			out.merge(refused)
		}
	}
	return out.condition(), nil
}

// volumeRefusals are the reasons why vol, machine volume name, cannot be
// delegated.
func (r *Reconciler) volumeRefusals(ctx context.Context, name string, vol *storagev1alpha1.Volume) (refusals, error) {
	out := refusals{}
	if _, err := runtimev1alpha1.DelegatedRangeEnd(vol.Status.AttachmentEpoch+1, runtimev1alpha1.MaxDelegatedVolumeEpoch); err != nil {
		out.add(computev1alpha1.ReasonEpochsExhausted, "volume %s: %v", name, err)
	}
	if meta.IsStatusConditionFalse(vol.Status.Conditions, storagev1alpha1.ConditionFenceIntegrity) {
		c := meta.FindStatusCondition(vol.Status.Conditions, storagev1alpha1.ConditionFenceIntegrity)
		out.add(computev1alpha1.ReasonIntegrityIncident, "volume %s: %s", name, c.Message)
	}
	poolName := PlacedPool(vol)
	if poolName == "" {
		out.add(computev1alpha1.ReasonNoProvider, "volume %s: Volume %s is on no pool yet", name, vol.Name)
		return out, nil
	}
	pool := &storagev1alpha1.VolumePool{}
	found, err := lookupIn(ctx, r.APIReader, pool, client.ObjectKey{Name: poolName})
	if err != nil {
		return nil, fmt.Errorf("reading volume pool %s: %w", poolName, err)
	}
	return out, r.providerRefusals(ctx, out, provider{
		what: fmt.Sprintf("volume %s: pool %s", name, poolName), found: found,
		supports: slices.Contains(pool.Status.Capabilities, storagev1alpha1.VolumePoolCapabilityDelegation),
		ready:    meta.FindStatusCondition(pool.Status.Conditions, storagev1alpha1.ConditionReady),
		lease:    runtimev1alpha1.VolumeProviderLeaseName(poolName),
		ref:      runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderVolumePool, Name: poolName, UID: pool.UID},
	})
}

// pluginRefusals are the reasons why interface name, served by the plugin
// registration ref, cannot be delegated.
func (r *Reconciler) pluginRefusals(ctx context.Context, name string, ref runtimev1alpha1.NetworkPluginReference) (refusals, error) {
	plugin := &networkingv1alpha1.NetworkPlugin{}
	found, err := lookupIn(ctx, r.APIReader, plugin, client.ObjectKey{Name: ref.Name})
	if err != nil {
		return nil, fmt.Errorf("reading network plugin %s: %w", ref.Name, err)
	}
	out := refusals{}
	return out, r.providerRefusals(ctx, out, provider{
		// A plugin registered anew under its name takes over no interface.
		what: fmt.Sprintf("interface %s: network plugin %s", name, ref.Name), found: found && plugin.UID == ref.UID,
		supports: slices.Contains(plugin.Status.Capabilities, networkingv1alpha1.NetworkPluginCapabilityDelegation),
		ready:    meta.FindStatusCondition(plugin.Status.Conditions, networkingv1alpha1.ConditionNetworkPluginReady),
		lease:    runtimev1alpha1.ProviderLeaseName(ref.Name),
		ref:      runtimev1alpha1.ProviderReference{Kind: runtimev1alpha1.ProviderNetworkPlugin, Name: ref.Name, UID: ref.UID},
	})
}

// provider is what a VolumePool or a NetworkPlugin says of itself.
type provider struct {
	what     string
	found    bool
	supports bool
	ready    *metav1.Condition
	lease    string
	ref      runtimev1alpha1.ProviderReference
}

func (r *Reconciler) providerRefusals(ctx context.Context, out refusals, p provider) error {
	if !p.found {
		out.add(computev1alpha1.ReasonNoProvider, "%s is not registered", p.what)
		return nil
	}
	if !p.supports {
		// The capability survives an outage, so this holds whether it runs or not.
		out.add(computev1alpha1.ReasonProviderDoesNotSupportDelegation, "%s does not support delegation", p.what)
	}
	lease := &coordinationv1.Lease{}
	key := client.ObjectKey{Namespace: r.leaseNamespace(), Name: p.lease}
	if found, err := r.lookup(ctx, lease, key); err != nil {
		return fmt.Errorf("reading the provider Lease: %w", err)
	} else if !found || !r.leases.Live(lease, time.Now()) {
		out.add(computev1alpha1.ReasonNoProvider, "%s has no running provider: no live Lease %s", p.what, key)
	}
	if p.ready == nil {
		out.add(computev1alpha1.ReasonProviderUnavailable, "%s has not reported Ready", p.what)
	} else if p.ready.Status != metav1.ConditionTrue {
		out.add(computev1alpha1.ReasonProviderUnavailable, "%s is not ready: %s", p.what, p.ready.Message)
	}
	reports := &runtimev1alpha1.HostProviderStatusList{}
	if err := r.List(ctx, reports); err != nil {
		return fmt.Errorf("listing the providers' reports: %w", err)
	}
	for i := range reports.Items {
		if reports.Items[i].Spec.ProviderRef != p.ref {
			continue
		}
		for _, in := range reports.Items[i].Status.Incidents {
			if in.Scope == runtimev1alpha1.IncidentScopeProvider {
				out.add(computev1alpha1.ReasonIntegrityIncident, "%s has an open integrity incident %s", p.what, in.ID)
				return nil // every host's report names it
			}
		}
	}
	return nil
}

func (r *Reconciler) leaseNamespace() string {
	if r.LeaseNamespace != "" {
		return r.LeaseNamespace
	}
	return runtimev1alpha1.DefaultProviderLeaseNamespace
}

// awaitsProvider reports whether m, or a volume or interface of it, may wait
// for a provider to support, or serve, its delegation.
func awaitsProvider(m *computev1alpha1.Machine) bool {
	conds := m.Status.Conditions
	return meta.FindStatusCondition(conds, computev1alpha1.ConditionDelegationReady) != nil &&
		(!meta.IsStatusConditionTrue(conds, computev1alpha1.ConditionDelegationReady) ||
			meta.IsStatusConditionFalse(conds, computev1alpha1.ConditionVolumesReady) ||
			meta.IsStatusConditionFalse(conds, computev1alpha1.ConditionNetworkReady))
}

// providerChanged lets through a VolumePool's or NetworkPlugin's events that
// can change whether it takes delegations: its registration, its
// capabilities and its Ready status.
func providerChanged() predicate.Predicate {
	says := func(obj client.Object) (capabilities []string, conds []metav1.Condition) {
		switch o := obj.(type) {
		case *storagev1alpha1.VolumePool:
			return o.Status.Capabilities, o.Status.Conditions
		case *networkingv1alpha1.NetworkPlugin:
			return o.Status.Capabilities, o.Status.Conditions
		}
		return nil, nil
	}
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			was, before := says(e.ObjectOld)
			is, now := says(e.ObjectNew)
			// Both kinds name it Ready.
			return !slices.Equal(was, is) ||
				meta.IsStatusConditionTrue(before, storagev1alpha1.ConditionReady) != meta.IsStatusConditionTrue(now, storagev1alpha1.ConditionReady)
		},
		DeleteFunc: func(event.DeleteEvent) bool { return false },
	}
}

// leaseResumed lets through a Lease of namespace that is new, has another
// holder, or is renewed after it ran out: every other renewal says what the
// one before did. Both times are the renewer's.
func leaseResumed(namespace string) predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return e.Object.GetNamespace() == namespace },
		UpdateFunc: func(e event.UpdateEvent) bool {
			was, ok := e.ObjectOld.(*coordinationv1.Lease)
			is, ok2 := e.ObjectNew.(*coordinationv1.Lease)
			if !ok || !ok2 || is.Namespace != namespace || is.Spec.RenewTime == nil {
				return false
			}
			if was.Spec.RenewTime == nil || was.Spec.LeaseDurationSeconds == nil || ptr.Deref(was.Spec.HolderIdentity, "") != ptr.Deref(is.Spec.HolderIdentity, "") {
				return true
			}
			return is.Spec.RenewTime.Sub(was.Spec.RenewTime.Time) > time.Duration(*was.Spec.LeaseDurationSeconds)*time.Second
		},
		DeleteFunc: func(event.DeleteEvent) bool { return false },
	}
}
