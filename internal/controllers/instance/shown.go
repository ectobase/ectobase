// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package instance

import (
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// shows reports whether live, an instance or a grant, has all that want, the
// apply configuration this controller expands for it, would write, so that the
// apply is not needed. Its cell is the scheduler's. A field of the spec that
// want lacks counts as a difference: it is one that want takes away, or one
// that somebody else set, and then the apiserver decides.
func shows(live client.Object, want any) bool {
	switch live := live.(type) {
	case *runtimev1alpha1.MachineInstance:
		w := &runtimev1alpha1.MachineInstance{}
		if applyutil.Convert(want, w) != nil {
			return false
		}
		w.Spec.CellRef = live.Spec.CellRef
		return showsMeta(live, w) && apiequality.Semantic.DeepEqual(live.Spec, w.Spec)
	case *runtimev1alpha1.NetworkAttachment:
		w := &runtimev1alpha1.NetworkAttachment{}
		if applyutil.Convert(want, w) != nil {
			return false
		}
		w.Spec.CellRef = live.Spec.CellRef
		return showsMeta(live, w) && apiequality.Semantic.DeepEqual(live.Spec, w.Spec)
	case *runtimev1alpha1.VolumeAttachment:
		w := &runtimev1alpha1.VolumeAttachment{}
		if applyutil.Convert(want, w) != nil {
			return false
		}
		w.Spec.CellRef = live.Spec.CellRef
		return showsMeta(live, w) && apiequality.Semantic.DeepEqual(live.Spec, w.Spec)
	}
	return false
}

// showsMeta reports whether live has the labels, finalizers and owners of want, and its
// UID if want names one. Others may have added to them.
func showsMeta(live, want client.Object) bool {
	if uid := want.GetUID(); uid != "" && uid != live.GetUID() {
		return false
	}
	for k, v := range want.GetLabels() {
		if got, ok := live.GetLabels()[k]; !ok || got != v {
			return false
		}
	}
	owners := map[types.UID]metav1.OwnerReference{}
	for _, o := range live.GetOwnerReferences() {
		owners[o.UID] = o
	}
	for _, o := range want.GetOwnerReferences() {
		if got, ok := owners[o.UID]; !ok || !apiequality.Semantic.DeepEqual(got, o) {
			return false
		}
	}
	return sets.New(live.GetFinalizers()...).HasAll(want.GetFinalizers()...)
}
