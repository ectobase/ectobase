// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"errors"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

func controlledBy(owner *runtimeapi.MachineInstance) []metav1.OwnerReference {
	return []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
		Name: owner.Name, UID: owner.UID, Controller: ptr.To(true)}}
}

func netGrant(owner *runtimeapi.MachineInstance) *runtimeapi.NetworkAttachment {
	return &runtimeapi.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "n", Name: "web.eth0", UID: "na-uid", ResourceVersion: "20",
			Labels: map[string]string{runtimev1alpha1.LabelHost: "a"}, OwnerReferences: controlledBy(owner)},
		Spec: runtimeapi.NetworkAttachmentSpec{InstanceName: "web", InstanceUID: "central-web-uid", Interface: "eth0", Epoch: 3},
		Status: runtimeapi.NetworkAttachmentStatus{Phase: "Ready", Context: []byte("ctx"),
			Conditions: []metav1.Condition{condition("Provider", metav1.ConditionTrue, "Ok")}},
	}
}

func volGrant(owner *runtimeapi.MachineInstance) *runtimeapi.VolumeAttachment {
	return &runtimeapi.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "n", Name: "web.root", UID: "va-uid", ResourceVersion: "21",
			Labels: map[string]string{runtimev1alpha1.LabelHost: "a"}, OwnerReferences: controlledBy(owner)},
		Spec:   runtimeapi.VolumeAttachmentSpec{InstanceName: "web", InstanceUID: "central-web-uid", Volume: "root", Epoch: 3},
		Status: runtimeapi.VolumeAttachmentStatus{Phase: "Ready", Context: []byte("secret")},
	}
}

// grantFinalizer returns a request by a that adds (or, with add false,
// drops) the computelet's finalizer on grant g.
func grantFinalizer(g runtime.Object, add bool) admission.Attributes {
	old := g.DeepCopyObject()
	cur := g.DeepCopyObject()
	o, c := old.(metav1.Object), cur.(metav1.Object)
	if add {
		c.SetFinalizers(append(c.GetFinalizers(), fin))
	} else {
		o.SetFinalizers(append(o.GetFinalizers(), fin))
	}
	c.SetResourceVersion("99")
	return attrs(hypervisor("a"), admission.Update, "", cur, old)
}

func TestGrantFinalizers(t *testing.T) {
	owner := boundInstance("a")
	failing := New(Options{Owner: func(context.Context, string, string) (*runtimeapi.MachineInstance, error) {
		return nil, errors.New("etcd unavailable")
	}})
	stray := netGrant(owner)
	stray.OwnerReferences[0].UID = "an-earlier-incarnation"
	orphan := netGrant(owner)
	orphan.OwnerReferences = nil
	notController := netGrant(owner)
	notController.OwnerReferences[0].Controller = nil
	for _, tt := range []struct {
		name  string
		p     *Plugin
		a     admission.Attributes
		admit bool
	}{
		{"network: acquire, owner Bound to a", testPlugin(owner), grantFinalizer(netGrant(owner), true), true},
		{"network: acquire, owner rejected by a", testPlugin(rejectedBy(boundInstance("a"), "a")), grantFinalizer(netGrant(owner), true), false},
		{"network: acquire, owner deleting", testPlugin(deleting(boundInstance("a"))), grantFinalizer(netGrant(owner), true), false},
		{"network: acquire, owner bound to b", testPlugin(boundInstance("b")), grantFinalizer(netGrant(owner), true), false},
		{"network: acquire, owner unbound", testPlugin(func() *runtimeapi.MachineInstance { i := boundInstance("a"); i.Spec.HostRef = nil; return i }()),
			grantFinalizer(netGrant(owner), true), false},
		{"network: acquire, owner UID mismatch", testPlugin(owner), grantFinalizer(stray, true), false},
		{"network: acquire, no controller reference", testPlugin(owner), grantFinalizer(orphan, true), false},
		{"network: acquire, owner reference not the controller", testPlugin(owner), grantFinalizer(notController, true), false},
		{"network: acquire, owner gone", testPlugin(), grantFinalizer(netGrant(owner), true), false},
		{"network: acquire, owner read fails", failing, grantFinalizer(netGrant(owner), true), false},
		{"network: release, owner rejected", testPlugin(rejectedBy(boundInstance("a"), "a")), grantFinalizer(netGrant(owner), false), true},
		{"network: release, owner gone", testPlugin(), grantFinalizer(netGrant(owner), false), true},
		{"volume: acquire, owner Bound to a", testPlugin(owner), grantFinalizer(volGrant(owner), true), true},
		{"volume: acquire, owner rejected by a", testPlugin(rejectedBy(boundInstance("a"), "a")), grantFinalizer(volGrant(owner), true), false},
		{"volume: release, owner rejected", testPlugin(rejectedBy(boundInstance("a"), "a")), grantFinalizer(volGrant(owner), false), true},
	} {
		if err := validate(tt.p, tt.a); (err == nil) != tt.admit {
			t.Errorf("%s: %v, want admitted=%v", tt.name, err, tt.admit)
		}
	}

	// Main-resource writes of anything but the finalizer.
	for name, mutate := range map[string]func(*runtimeapi.NetworkAttachment){
		"a label": func(g *runtimeapi.NetworkAttachment) { g.Labels[runtimev1alpha1.LabelHost] = "b" },
		"spec":    func(g *runtimeapi.NetworkAttachment) { g.Spec.Epoch = 4 },
		"status, main path": func(g *runtimeapi.NetworkAttachment) {
			g.Status.Binding = &runtimeapi.NetworkBinding{Data: []byte("n"), Epoch: 3}
		},
	} {
		old := netGrant(owner)
		cur := old.DeepCopy()
		mutate(cur)
		if err := validate(testPlugin(owner), attrs(hypervisor("a"), admission.Update, "", cur, old)); err == nil {
			t.Errorf("network grant, %s: admitted", name)
		}
	}
}

// TestGrantAcquisitionReadsTheOwnerAfresh: every validation reads the owner
// as it is then (on every storage retry), so an acquisition that commits
// after the host scheduler's takeback began, when the binding has left
// Bound, is refused (Phase 1 review: "no late acquisition").
func TestGrantAcquisitionReadsTheOwnerAfresh(t *testing.T) {
	stored := boundInstance("a")
	reads := 0
	p := New(Options{Owner: func(context.Context, string, string) (*runtimeapi.MachineInstance, error) {
		reads++
		return stored.DeepCopy(), nil
	}})
	acquire := grantFinalizer(netGrant(stored), true)
	if err := validate(p, acquire); err != nil {
		t.Fatalf("acquisition while Bound: %v", err)
	}
	rejectedBy(stored, "a") // the host rejected it; the takeback writes next
	if err := validate(p, acquire); err == nil {
		t.Fatal("an acquisition retried after the binding left Bound was admitted")
	}
	stored.Spec.HostRef = nil // the takeback unbound it
	if err := validate(p, acquire); err == nil {
		t.Fatal("an acquisition after the unbind was admitted")
	}
	if reads != 3 {
		t.Fatalf("the owner was read %d times for 3 validations", reads)
	}
}

func TestNetworkBinding(t *testing.T) {
	owner := boundInstance("a")
	binding := func(epoch int64) *runtimeapi.NetworkBinding {
		return &runtimeapi.NetworkBinding{Data: []byte("node-1"), Epoch: epoch}
	}
	bound := func() *runtimeapi.NetworkAttachment { g := netGrant(owner); g.Status.Binding = binding(3); return g }
	for _, tt := range []struct {
		name   string
		owner  *runtimeapi.MachineInstance
		old    *runtimeapi.NetworkAttachment
		mutate func(*runtimeapi.NetworkAttachment)
		admit  bool
	}{
		{"a binding at the grant's epoch", owner, netGrant(owner), func(g *runtimeapi.NetworkAttachment) { g.Status.Binding = binding(3) }, true},
		{"a binding at the grant's epoch, owner rejected (Releasing)", rejectedBy(boundInstance("a"), "a"), netGrant(owner),
			func(g *runtimeapi.NetworkAttachment) { g.Status.Binding = binding(3) }, true},
		{"another epoch", owner, netGrant(owner), func(g *runtimeapi.NetworkAttachment) { g.Status.Binding = binding(4) }, false},
		{"clear the binding", owner, bound(), func(g *runtimeapi.NetworkAttachment) { g.Status.Binding = nil }, false},
		{"phase", owner, netGrant(owner), func(g *runtimeapi.NetworkAttachment) { g.Status.Phase = "Failed" }, false},
		{"context", owner, netGrant(owner), func(g *runtimeapi.NetworkAttachment) { g.Status.Context = []byte("mine") }, false},
		{"promotedEpoch", owner, netGrant(owner), func(g *runtimeapi.NetworkAttachment) { g.Status.PromotedEpoch = 3 }, false},
		{"committedEpoch", owner, netGrant(owner), func(g *runtimeapi.NetworkAttachment) { g.Status.CommittedEpoch = 3 }, false},
		{"committedBinding", owner, netGrant(owner), func(g *runtimeapi.NetworkAttachment) { g.Status.CommittedBinding = binding(3) }, false},
		{"hostBinding", owner, netGrant(owner), func(g *runtimeapi.NetworkAttachment) {
			g.Status.HostBinding = &runtimeapi.HostBinding{Revision: 1, HostRef: runtimeapi.HostReference{Name: "a"}, InstanceUID: owner.UID, MachineEpoch: 3}
		}, false},
		{"a condition", owner, netGrant(owner), func(g *runtimeapi.NetworkAttachment) { g.Status.Conditions = nil }, false},
		{"owner bound to b", boundInstance("b"), netGrant(owner), func(g *runtimeapi.NetworkAttachment) { g.Status.Binding = binding(3) }, false},
	} {
		cur := tt.old.DeepCopy()
		cur.ResourceVersion = "99"
		tt.mutate(cur)
		if err := validate(testPlugin(tt.owner), attrs(hypervisor("a"), admission.Update, "status", cur, tt.old)); (err == nil) != tt.admit {
			t.Errorf("%s: %v, want admitted=%v", tt.name, err, tt.admit)
		}
	}
}

func TestVolumeGrantStatus(t *testing.T) {
	owner := boundInstance("a")
	old := volGrant(owner)
	for name, mutate := range map[string]func(*runtimeapi.VolumeAttachment){
		"context":   func(g *runtimeapi.VolumeAttachment) { g.Status.Context = []byte("other") },
		"no change": func(*runtimeapi.VolumeAttachment) {},
	} {
		cur := old.DeepCopy()
		mutate(cur)
		if err := validate(testPlugin(owner), attrs(hypervisor("a"), admission.Update, "status", cur, old)); err == nil {
			t.Errorf("volume grant status, %s: admitted", name)
		}
	}
	cur := old.DeepCopy()
	cur.Status.Context = []byte("other")
	if err := validate(testPlugin(owner), attrs(hypervisor("a"), admission.Update, "", cur, old)); err == nil {
		t.Error("a volume grant's context changed through the main resource")
	}
}

func TestNonHypervisorsAndDeletes(t *testing.T) {
	owner := boundInstance("a")
	p := testPlugin(owner)
	old := netGrant(owner)
	cur := old.DeepCopy()
	cur.Status.Context = []byte("new")
	if err := validate(p, attrs(broker, admission.Update, "status", cur, old)); err != nil {
		t.Errorf("the broker: %v", err)
	}
	if err := validate(p, attrs(hypervisor("a"), admission.Delete, "", old, old)); err == nil {
		t.Error("a host deleted a grant")
	}
	if err := validate(p, attrs(hypervisor("a"), admission.Create, "", old, nil)); err == nil {
		t.Error("a host created a grant")
	}
}

// A host learns nothing internal from a refusal whose owner read failed.
func TestOwnerReadFailureDisclosesNothing(t *testing.T) {
	failing := New(Options{Owner: func(context.Context, string, string) (*runtimeapi.MachineInstance, error) {
		return nil, errors.New("etcd unavailable")
	}})
	owner := boundInstance("a")
	for name, a := range map[string]admission.Attributes{
		"network finalizer": grantFinalizer(netGrant(owner), true),
		"volume finalizer":  grantFinalizer(volGrant(owner), true),
	} {
		err := validate(failing, a)
		if err == nil || strings.Contains(err.Error(), "etcd") {
			t.Errorf("%s: %v", name, err)
		}
		// B7.4b review, I3: retried, not a decision.
		if !apierrors.IsServiceUnavailable(err) {
			t.Errorf("%s: %v, want 503 with Retry-After", name, err)
		}
	}
}

// A host says that it let go of a volume grant copy (AnnotationReleaseStatement)
// once per binding, only about its own, on a copy it holds: as it drops its
// finalizer, or before (a live migration's source). It never changes that, and
// takes no copy again that it let go of.
func TestVolumeGrantReleaseStatements(t *testing.T) {
	owner := boundInstance("a")
	key := runtimev1alpha1.ReleaseStatementKey
	// holding is a's copy, bound to it at revision 2, for which it is authorized,
	// with these statements.
	holding := func(statements ...int64) *runtimeapi.VolumeAttachment {
		g := volGrant(owner)
		g.Finalizers = []string{fin}
		g.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: "host-uid"}
		ref := runtimeapi.HostReference{Name: "a", UID: "host-uid", Generation: "x"}
		g.Status.HostBinding = &runtimeapi.HostBinding{HostRef: ref, Revision: 2}
		g.Status.Authorization = &runtimeapi.VolumeAuthorization{HostRef: ref, BindingRevision: 2}
		for _, rev := range statements {
			g.Annotations[key(rev)] = "said"
		}
		return g
	}
	unheld := func(g *runtimeapi.VolumeAttachment) *runtimeapi.VolumeAttachment { g.Finalizers = nil; return g }
	of := func(g *runtimeapi.VolumeAttachment, host, uid string) *runtimeapi.VolumeAttachment {
		g.Status.HostBinding.HostRef = runtimeapi.HostReference{Name: host, UID: types.UID(uid), Generation: "x"}
		return g
	}
	say := func(rev int64, text string) func(*runtimeapi.VolumeAttachment) {
		return func(g *runtimeapi.VolumeAttachment) { g.Annotations[key(rev)] = text }
	}
	and := func(fs ...func(*runtimeapi.VolumeAttachment)) func(*runtimeapi.VolumeAttachment) {
		return func(g *runtimeapi.VolumeAttachment) {
			for _, f := range fs {
				f(g)
			}
		}
	}
	drop := func(g *runtimeapi.VolumeAttachment) { g.Finalizers = nil }
	take := func(g *runtimeapi.VolumeAttachment) { g.Finalizers = []string{fin} }
	unsay := func(rev int64) func(*runtimeapi.VolumeAttachment) {
		return func(g *runtimeapi.VolumeAttachment) { delete(g.Annotations, key(rev)) }
	}
	for _, tt := range []struct {
		name   string
		old    *runtimeapi.VolumeAttachment
		mutate func(*runtimeapi.VolumeAttachment)
		admit  bool
	}{
		{"the finalizer dropped with the statement", holding(), and(drop, say(2, "x")), true},
		{"the finalizer dropped alone", holding(), drop, true},
		{"the statement, the finalizer kept", holding(), say(2, "x"), true},
		{"the finalizer dropped after the statement", holding(2), drop, true},
		{"on a copy the host does not hold", unheld(holding()), say(2, "x"), false},
		{"with the finalizer taken", unheld(holding()), and(take, say(2, "x")), false},
		{"about an earlier binding", holding(), say(1, "x"), false},
		{"about a later binding", holding(), say(3, "x"), false},
		{"about another host's binding", of(holding(), "b", "host-uid"), say(2, "x"), false},
		{"about the host's earlier incarnation", of(holding(), "a", "other-uid"), say(2, "x"), false},
		{"empty", holding(), say(2, ""), false},
		{"with another annotation", holding(), and(say(2, "x"), func(g *runtimeapi.VolumeAttachment) { g.Annotations["other"] = "x" }), false},
		{"changed", holding(2), say(2, "x"), false},
		{"removed", holding(2), unsay(2), false},
		{"removed, of a binding before the authorized one", holding(1), unsay(1), true},
		{"a copy taken again after the host let go", unheld(holding(2)), take, false},
		{"a copy taken that an earlier host let go", unheld(holding(1)), take, true},
	} {
		cur := tt.old.DeepCopy()
		cur.ResourceVersion = "99"
		tt.mutate(cur)
		if err := validate(testPlugin(owner), attrs(hypervisor("a"), admission.Update, "", cur, tt.old)); (err == nil) != tt.admit {
			t.Errorf("%s: %v, want admitted=%v", tt.name, err, tt.admit)
		}
	}
}
