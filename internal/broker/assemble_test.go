// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
)

// The central cache holds the cell's own objects only, by the selectors
// central's authorizer accepts from the cell's principal (spec §3.4): its
// ComputeCell and MachinePool by name, the runtime objects by its pool's
// label (Equals, never "in"); MachineClasses, which every cell reads, in
// full; nothing else.
func TestCentralCacheOptions(t *testing.T) {
	o := broker.CentralCacheOptions("cell-a", "pool-a")
	byName := map[reflect.Type]string{}
	for obj, by := range o.ByObject {
		typ := reflect.TypeOf(obj).Elem()
		switch obj.(type) {
		case *computev1alpha1.ComputeCell:
			if by.Field == nil || by.Field.String() != fields.OneTermEqualSelector("metadata.name", "cell-a").String() || by.Label != nil {
				t.Errorf("ComputeCell by %v / %v", by.Field, by.Label)
			}
		case *computev1alpha1.MachinePool:
			if by.Field == nil || by.Field.String() != fields.OneTermEqualSelector("metadata.name", "pool-a").String() || by.Label != nil {
				t.Errorf("MachinePool by %v / %v", by.Field, by.Label)
			}
		case *runtimev1alpha1.MachineInstance, *runtimev1alpha1.NetworkAttachment, *runtimev1alpha1.VolumeAttachment:
			if by.Label == nil || by.Label.String() != labels.SelectorFromSet(labels.Set{runtimev1alpha1.LabelPool: "pool-a"}).String() || by.Field != nil {
				t.Errorf("%s by %v / %v", typ.Name(), by.Field, by.Label)
			}
		default:
			t.Errorf("%s is cached by %+v", typ.Name(), by)
		}
		byName[typ] = typ.Name()
	}
	if len(byName) != 5 {
		t.Errorf("selected kinds %v, want ComputeCell, MachinePool, MachineInstance, NetworkAttachment, VolumeAttachment", byName)
	}
	if o.DefaultLabelSelector != nil || o.DefaultFieldSelector != nil || len(o.DefaultNamespaces) != 0 {
		t.Errorf("defaults %+v: only MachineClasses are cached unscoped", o)
	}
}
