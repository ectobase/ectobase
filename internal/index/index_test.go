// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package index_test

import (
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/index"
)

// TestAddTwice: two controllers of one cache may ask for the same index, which a
// cache itself refuses, and another cache gets its own.
func TestAddTwice(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := runtimev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	mapper := meta.NewDefaultRESTMapper(nil)
	for _, kind := range []string{"MachineInstance", "VolumeAttachment"} {
		mapper.Add(runtimev1alpha1.SchemeGroupVersion.WithKind(kind), meta.RESTScopeNamespace)
	}
	for range 2 {
		c, err := cache.New(&rest.Config{}, cache.Options{Scheme: scheme, Mapper: mapper})
		if err != nil {
			t.Fatal(err)
		}
		if err := index.MachineUID.Add(c, &runtimev1alpha1.MachineInstance{}); err != nil {
			t.Fatal(err)
		}
		if err := index.MachineUID.Add(c, &runtimev1alpha1.MachineInstance{}, &runtimev1alpha1.VolumeAttachment{}); err != nil {
			t.Fatalf("a second time: %v", err)
		}
		if err := c.IndexField(t.Context(), &runtimev1alpha1.MachineInstance{}, index.MachineUID.Name, index.MachineUID.Of); err == nil {
			t.Fatal("the cache takes the index again: Add had not added it, or need not remember")
		}
		if err := c.IndexField(t.Context(), &runtimev1alpha1.VolumeAttachment{}, index.MachineUID.Name, index.MachineUID.Of); err == nil {
			t.Fatal("the second kind was not added")
		}
	}
}

// TestLabel: an index by a label finds what the label selector finds.
func TestLabel(t *testing.T) {
	for name, tc := range map[string]struct {
		labels map[string]string
		want   []string
	}{
		"none":         {nil, nil},
		"another":      {map[string]string{runtimev1alpha1.LabelMachine: "web"}, nil},
		"the UID":      {map[string]string{runtimev1alpha1.LabelMachineUID: "m-1"}, []string{"m-1"}},
		"an empty one": {map[string]string{runtimev1alpha1.LabelMachineUID: ""}, []string{""}},
	} {
		obj := &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Labels: tc.labels}}
		if got := index.MachineUID.Of(obj); !slices.Equal(got, tc.want) {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
	}
}
