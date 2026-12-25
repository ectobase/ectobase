// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/ptr"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/hosteligibility"
	"github.com/ectobase/ectobase/internal/hostscheduler"
	"github.com/ectobase/ectobase/internal/liveness"
)

// ServingProviders reads HealthReport's Serving and Unobserved, sorted, from the
// Leases of the election namespace, by the rules of ControllerLiveness.
func ServingProviders(leases []coordinationv1.Lease, obs *liveness.Observer, now, since time.Time) (serving, unobserved []computev1alpha1.CellServingProvider) {
	for i := range leases {
		l := &leases[i]
		p := computev1alpha1.CellServingProvider{}
		if name, ok := strings.CutPrefix(l.Name, runtimev1alpha1.VolumeProviderLeaseName("")); ok {
			p.Kind, p.Name = string(runtimev1alpha1.ProviderVolumePool), name
		} else if name, ok := strings.CutPrefix(l.Name, runtimev1alpha1.ProviderLeaseName("")); ok {
			p.Kind, p.Name = string(runtimev1alpha1.ProviderNetworkPlugin), name
		}
		renewed := obs.Renewed(l, now)
		switch {
		case p.Name == "" || ptr.Deref(l.Spec.HolderIdentity, "") == "":
		case renewed:
			serving = append(serving, p)
		case now.Before(since.Add(time.Duration(ptr.Deref(l.Spec.LeaseDurationSeconds, 0)) * time.Second)):
			unobserved = append(unobserved, p)
		}
	}
	for _, s := range [][]computev1alpha1.CellServingProvider{serving, unobserved} {
		slices.SortFunc(s, compareServing)
	}
	return serving, unobserved
}

// notWell takes the providers out of rep.Serving that reports find well on none of healthy,
// the hosts that take a placement: central would place a Machine that needs one here, and
// get it back. While the hosts are not observed yet, they stay as central has them. Without
// any such host nothing is placed here, and it is not for the providers to say why.
func (rep *HealthReport) notWell(healthy []hostscheduler.HostInfo, reports []runtimev1alpha1.HostProviderStatus, observed bool) {
	if len(healthy) == 0 {
		return
	}
	on := sets.New[types.UID]()
	for _, h := range healthy {
		on.Insert(h.UID)
	}
	rep.Serving = slices.DeleteFunc(rep.Serving, func(p computev1alpha1.CellServingProvider) bool {
		if hosteligibility.Serves(runtimev1alpha1.ProviderKind(p.Kind), p.Name, on, reports) {
			return false
		}
		if !observed {
			rep.Unobserved = append(rep.Unobserved, p)
		}
		return true
	})
	slices.SortFunc(rep.Unobserved, compareServing)
}

func compareServing(a, b computev1alpha1.CellServingProvider) int {
	return cmp.Or(strings.Compare(a.Kind, b.Kind), strings.Compare(a.Name, b.Name))
}

// setServing sets status.servingProviders: those that serve, and those that did
// by the last report and are not observed yet.
func setServing(u *unstructured.Unstructured, rep HealthReport) error {
	stored, _, err := unstructured.NestedSlice(u.Object, "status", "servingProviders")
	if err != nil {
		return fmt.Errorf("the stored serving providers: %w", err)
	}
	serving := slices.Clone(rep.Serving)
	for _, s := range stored {
		m, _ := s.(map[string]any)
		kind, _ := m["kind"].(string)
		name, _ := m["name"].(string)
		if p := (computev1alpha1.CellServingProvider{Kind: kind, Name: name}); slices.Contains(rep.Unobserved, p) {
			serving = append(serving, p)
		}
	}
	if len(serving) == 0 {
		unstructured.RemoveNestedField(u.Object, "status", "servingProviders")
		return nil
	}
	slices.SortFunc(serving, compareServing)
	out := make([]any, 0, len(serving))
	for _, p := range serving {
		out = append(out, map[string]any{"kind": p.Kind, "name": p.Name})
	}
	return unstructured.SetNestedSlice(u.Object, out, "status", "servingProviders")
}
