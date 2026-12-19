// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellserver

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/boundary"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

func TestValidate(t *testing.T) {
	valid := func() Options {
		return Options{ClientCAFile: "/ca.crt", Pool: "pool-a", HostLabelKeys: []string{"zone", "topology.ectobase.dev/rack"},
			HostLeaseNamespace: "ectobase-system", HostLeaseDurationMin: 20 * time.Second, HostLeaseDurationMax: time.Minute}
	}
	for name, tt := range map[string]struct {
		mutate func(*Options)
		ok     bool
	}{
		"valid":              {func(*Options) {}, true},
		"min equals max":     {func(o *Options) { o.HostLeaseDurationMax = o.HostLeaseDurationMin }, true},
		"no client CA":       {func(o *Options) { o.ClientCAFile = "" }, false},
		"no pool":            {func(o *Options) { o.Pool = "" }, false},
		"invalid pool":       {func(o *Options) { o.Pool = "Pool.A" }, false},
		"invalid label key":  {func(o *Options) { o.HostLabelKeys = []string{"bad key"} }, false},
		"election namespace": {func(o *Options) { o.HostLeaseNamespace = "ectobase-election" }, false},
		"no lease namespace": {func(o *Options) { o.HostLeaseNamespace = "" }, false},
		"min above max":      {func(o *Options) { o.HostLeaseDurationMin = 2 * time.Minute }, false},
		"min below a second": {func(o *Options) { o.HostLeaseDurationMin = 500 * time.Millisecond }, false},
	} {
		o := valid()
		tt.mutate(&o)
		if err := o.validate(); (err == nil) != tt.ok {
			t.Errorf("%s: %v, want ok=%v", name, err, tt.ok)
		}
	}
}

// TestChainOrder: the hypervisor admission's binding transitions (I1–I4)
// run first, for every writer, then the controllers' field ownership; each
// refuses what the other would admit.
func TestChainOrder(t *testing.T) {
	o := &Options{Pool: "pool-a", HostLeaseNamespace: "ectobase-system", HostLeaseDurationMin: 20 * time.Second, HostLeaseDurationMax: time.Minute,
		boundary: boundary.New(boundary.Hooks{})}
	chain := o.admission()
	id := func(g string) user.Info {
		return &user.DefaultInfo{Name: g, Groups: []string{g, user.AllAuthenticated}}
	}
	bound := func(h string) *runtimeapi.MachineInstance {
		i := &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "t", Name: "web.e1", UID: "u1"}}
		if h != "" {
			i.Spec.HostRef = &runtimeapi.LocalObjectReference{Name: h}
			i.Labels = map[string]string{runtimev1alpha1.LabelHost: h}
		}
		return i
	}
	gvr := runtimev1alpha1.SchemeGroupVersion.WithResource("machineinstances")
	validate := func(u user.Info, op admission.Operation, opts runtime.Object, cur, old runtime.Object) error {
		a := admission.NewAttributesRecord(cur, old, schema.GroupVersionKind{}, "t", "web.e1", gvr, "", op, opts, false, u)
		return chain.(admission.ValidationInterface).Validate(context.Background(), a, nil)
	}

	// A rebind, which the scheduler's field ownership allows: I3 refuses it.
	err := validate(id(policy.GroupCellScheduler), admission.Update, &metav1.UpdateOptions{}, bound("b"), bound("a"))
	if err == nil || !strings.Contains(err.Error(), "unbind first") {
		t.Errorf("a rebind by the scheduler: %v", err)
	}
	// A bound create under the host scheduler's field manager, which the
	// binding transitions allow: the broker's ownership refuses it.
	err = validate(id(policy.GroupCellBroker), admission.Create, &metav1.CreateOptions{FieldManager: runtimev1alpha1.FieldManagerHostScheduler}, bound("a"), nil)
	if err == nil || !strings.Contains(err.Error(), "unbound") {
		t.Errorf("a bound create by the broker: %v", err)
	}
	// Both refuse a bound create by the broker under its own field manager:
	// the binding transitions answer first.
	err = validate(id(policy.GroupCellBroker), admission.Create, &metav1.CreateOptions{FieldManager: "ectobase-broker"}, bound("a"), nil)
	if err == nil || !strings.Contains(err.Error(), "only by the host scheduler") {
		t.Errorf("hvadmission is not first: %v", err)
	}
	// The scheduler's bind passes both.
	if err := validate(id(policy.GroupCellScheduler), admission.Update, &metav1.UpdateOptions{}, bound("a"), bound("")); err != nil {
		t.Errorf("a bind by the scheduler: %v", err)
	}
}
