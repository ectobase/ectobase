// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/utils/ptr"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

// hostUID is the UID of host's current incarnation in these tests.
func hostUID(host string) types.UID { return types.UID("hu-" + host) }

// boundTo is instance ns/web (UID u1) bound to host's current incarnation
// with its host label; unbound for "".
func boundTo(host string) *runtimeapi.MachineInstance {
	i := &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web", UID: "u1"}}
	if host != "" {
		i.Spec.HostRef = &runtimeapi.HostReference{Name: host, UID: hostUID(host), Generation: "x"}
		i.Labels = map[string]string{runtimev1alpha1.LabelHost: host}
	}
	return i
}

func labelled(host string, owner types.UID) *runtimeapi.NetworkAttachment {
	g := &runtimeapi.NetworkAttachment{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web.eth0", Labels: map[string]string{}}}
	if host != "" {
		g.Labels[runtimev1alpha1.LabelHost] = host
		g.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: string(hostUID(host))}
	}
	if owner != "" {
		g.OwnerReferences = []metav1.OwnerReference{{APIVersion: runtimev1alpha1.SchemeGroupVersion.String(), Kind: "MachineInstance",
			Name: "web", UID: owner, Controller: ptr.To(true)}}
	}
	return g
}

func volLabelled(host string, owner types.UID) *runtimeapi.VolumeAttachment {
	na := labelled(host, owner)
	if host != "" {
		na.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
	}
	return &runtimeapi.VolumeAttachment{ObjectMeta: *na.ObjectMeta.DeepCopy()}
}

// create is a create of obj by the broker under field manager manager.
func create(obj runtime.Object, manager string) admission.Attributes {
	m := obj.(metav1.Object)
	return admission.NewAttributesRecord(obj, nil, schema.GroupVersionKind{}, m.GetNamespace(), m.GetName(),
		schema.GroupVersionResource{}, "", admission.Create, &metav1.CreateOptions{FieldManager: manager}, false, broker)
}

// TestBindingTransitions: every writer, the broker and admins included,
// keeps the transitions the hypervisor watch boundary's revocations rest on.
func TestBindingTransitions(t *testing.T) {
	owner := boundTo("a") // UID u1, bound to a
	for _, tt := range []struct {
		name     string
		old, cur runtime.Object
		ok       bool
	}{
		{"bind", boundTo(""), boundTo("a"), true},
		{"unbind", boundTo("a"), boundTo(""), true},
		{"unchanged", boundTo("a"), boundTo("a"), true},
		{"rebind in one write", boundTo("a"), boundTo("b"), false},
		{"rebind to another incarnation of the host in one write", boundTo("a"), func() *runtimeapi.MachineInstance {
			i := boundTo("a")
			i.Spec.HostRef.UID = "hu-a-2"
			return i
		}(), false},
		{"label a grant without host-uid", labelled("", "u1"), func() *runtimeapi.NetworkAttachment {
			g := labelled("a", "u1")
			g.Annotations = nil
			return g
		}(), false},
		{"host-uid without the label", labelled("", "u1"), func() *runtimeapi.NetworkAttachment {
			g := labelled("", "u1")
			g.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: "hu-a"}
			return g
		}(), false},
		{"change host-uid while labelled", labelled("a", "u1"), func() *runtimeapi.NetworkAttachment {
			g := labelled("a", "u1")
			g.Annotations[runtimev1alpha1.AnnotationHostUID] = "hu-a-2"
			return g
		}(), false},
		{"remove the label, leaving host-uid", labelled("a", "u1"), func() *runtimeapi.NetworkAttachment {
			g := labelled("", "u1")
			g.Annotations = map[string]string{runtimev1alpha1.AnnotationHostUID: "hu-a"}
			return g
		}(), false},
		{"label a grant", labelled("", "u1"), labelled("a", "u1"), true},
		{"unlabel a grant", labelled("a", "u1"), labelled("", "u1"), true},
		{"relabel a grant in one write", labelled("a", "u1"), labelled("b", "u1"), false},
		{"re-own a labelled grant", labelled("a", "u1"), labelled("a", "u2"), false},
		{"drop a labelled grant's owner", labelled("a", "u1"), labelled("a", ""), false},
		{"re-own an unlabelled grant", labelled("", "u1"), labelled("", "u2"), true},
		{"re-own while unlabelling", labelled("a", "u1"), labelled("", "u2"), false},
		{"change a labelled grant's controller kind, keeping its UID", labelled("a", "u1"), func() *runtimeapi.NetworkAttachment {
			g := labelled("a", "u1")
			g.OwnerReferences[0].Kind = "Machine"
			return g
		}(), false},
		{"change a labelled grant's controller name, keeping its UID", labelled("a", "u1"), func() *runtimeapi.NetworkAttachment {
			g := labelled("a", "u1")
			g.OwnerReferences[0].Name = "other"
			return g
		}(), false},
	} {
		err := validate(testPlugin(owner), attrs(broker, admission.Update, "", tt.cur, tt.old))
		if (err == nil) != tt.ok {
			t.Errorf("%s by the broker: %v, want admitted=%v", tt.name, err, tt.ok)
		}
	}
}

// I1 for every writer: a grant copy's host label is set to h, on a create
// or an update, only while its controller owner, read afresh by UID, is
// bound to h in state Bound. A stale leader's label apply onto an owner
// unbound or rebound meanwhile is refused.
func TestGrantLabelOnlyForTheOwnersBinding(t *testing.T) {
	rejected := boundTo("a")
	rejected.Status.Host = "a"
	rejected.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: runtimev1alpha1.ReasonNoFit}}
	now := metav1.Now()
	beingDeleted := boundTo("a")
	beingDeleted.DeletionTimestamp = &now
	failing := New(Options{Owner: func(context.Context, string, string) (*runtimeapi.MachineInstance, error) {
		return nil, errors.New("etcd unavailable")
	}})
	for _, tt := range []struct {
		name string
		p    *Plugin
		ok   bool
	}{
		{"owner bound to a", testPlugin(boundTo("a")), true},
		{"owner unbound (a stale leader after the unbind)", testPlugin(boundTo("")), false},
		{"owner bound to b (a stale leader after a rebind)", testPlugin(boundTo("b")), false},
		{"owner bound to another incarnation of a", testPlugin(func() *runtimeapi.MachineInstance {
			i := boundTo("a")
			i.Spec.HostRef.UID = "hu-a-2"
			return i
		}()), false},
		{"owner rejected by a", testPlugin(rejected), false},
		{"owner being deleted", testPlugin(beingDeleted), false},
		{"no owner", testPlugin(), false},
		{"owner read fails", failing, false},
		{"another incarnation of the owner (a foreign controller UID)", testPlugin(func() *runtimeapi.MachineInstance {
			i := boundTo("a")
			i.UID = "u2"
			return i
		}()), false},
	} {
		for kind, a := range map[string]admission.Attributes{
			"create":             create(labelled("a", "u1"), "ectobase-host-binding"),
			"update":             attrs(broker, admission.Update, "", labelled("a", "u1"), labelled("", "u1")),
			"volume update":      attrs(broker, admission.Update, "", volLabelled("a", "u1"), volLabelled("", "u1")),
			"create by an admin": create(volLabelled("a", "u1"), "kubectl"),
		} {
			if err := validate(tt.p, a); (err == nil) != tt.ok {
				t.Errorf("%s, %s: %v, want admitted=%v", tt.name, kind, err, tt.ok)
			}
		}
	}
	// A volume grant is held for the host in the write that labels it: that host
	// has to let go of it, also if it never takes it.
	unheld := volLabelled("a", "u1")
	unheld.Finalizers = nil
	for name, a := range map[string]admission.Attributes{
		"update": attrs(broker, admission.Update, "", unheld, volLabelled("", "u1")),
		"create": create(unheld, "kubectl"),
	} {
		if err := validate(testPlugin(boundTo("a")), a); err == nil {
			t.Errorf("%s: a volume grant labelled without the computelet's finalizer is admitted", name)
		}
	}
	// It goes, and the label stays.
	if err := validate(failing, attrs(broker, admission.Update, "", unheld, volLabelled("a", "u1"))); err != nil {
		t.Errorf("a released volume grant that keeps its label: %v", err)
	}
	// A label kept as it is needs no owner read: the broker's re-sync of a
	// labelled copy goes on while its owner is being taken back.
	if err := validate(failing, attrs(broker, admission.Update, "", labelled("a", "u1"), labelled("a", "u1"))); err != nil {
		t.Errorf("an update keeping the label: %v", err)
	}
	// An unlabelled create needs none either.
	if err := validate(failing, create(labelled("", "u1"), "ectobase-broker")); err != nil {
		t.Errorf("an unlabelled create: %v", err)
	}
}

// An instance's host label always names its spec.hostRef. That no instance
// is created bound at all is allocadmission's (B-create): this plugin does
// not look at a create's field manager.
func TestInstanceBinding(t *testing.T) {
	labelOnly := boundTo("")
	labelOnly.Labels = map[string]string{runtimev1alpha1.LabelHost: "a"}
	hostRefOnly := boundTo("a")
	hostRefOnly.Labels = nil
	mismatched := boundTo("a")
	mismatched.Labels[runtimev1alpha1.LabelHost] = "b"
	for _, tt := range []struct {
		name string
		a    admission.Attributes
		ok   bool
	}{
		{"an unbound create by the broker", create(boundTo(""), "ectobase-broker"), true},
		{"a create carrying only the label", create(labelOnly, "ectobase-broker"), false},
		{"a create carrying only hostRef", create(hostRefOnly, "ectobase-broker"), false},
		{"a consistent bound create (allocadmission refuses it)", create(boundTo("a"), runtimev1alpha1.FieldManagerHostScheduler), true},
		{"a mismatched create by the host scheduler", create(mismatched, runtimev1alpha1.FieldManagerHostScheduler), false},
		{"a bind without the label", attrs(broker, admission.Update, "", hostRefOnly, boundTo("")), false},
		{"a label without the bind", attrs(broker, admission.Update, "", labelOnly, boundTo("")), false},
		{"a label naming another host", attrs(broker, admission.Update, "", mismatched, boundTo("a")), false},
		{"dropping the label alone", attrs(broker, admission.Update, "", hostRefOnly, boundTo("a")), false},
		{"a write to an instance left mismatched, keeping both", attrs(broker, admission.Update, "status", mismatched, mismatched), true},
		{"repairing a mismatched instance", attrs(broker, admission.Update, "", boundTo("a"), mismatched), true},
	} {
		if err := validate(testPlugin(), tt.a); (err == nil) != tt.ok {
			t.Errorf("%s: %v, want admitted=%v", tt.name, err, tt.ok)
		}
	}
}

// TestAnAdminLeavesALostHostsNetworkHold: a cell admin takes the computelet's hold off
// a network grant while the host is there, and not once it is gone, replaced or Lost:
// it is then the only sign that the host never let go of the interface. The refusal
// says what to do instead.
func TestAnAdminLeavesALostHostsNetworkHold(t *testing.T) {
	admin := &user.DefaultInfo{Name: "op", Groups: []string{policy.GroupCellAdmins, user.AllAuthenticated}}
	grant := labelled("a", "u1")
	grant.Name, grant.Labels[runtimev1alpha1.LabelMachine], grant.Labels[runtimev1alpha1.LabelEpoch] = "web.e1.eth0", "web", "1"
	held := grant.DeepCopy()
	held.Finalizers = []string{runtimev1alpha1.FinalizerComputelet}
	there := &runtimeapi.Host{ObjectMeta: metav1.ObjectMeta{Name: "a", UID: hostUID("a")}}
	replaced, lost := there.DeepCopy(), there.DeepCopy()
	replaced.UID = "another"
	lost.Status.Conditions = []metav1.Condition{{Type: runtimev1alpha1.ConditionLost, Status: metav1.ConditionTrue}}
	for name, tt := range map[string]struct {
		host *runtimeapi.Host
		err  error
		ok   bool
	}{
		"there": {host: there, ok: true}, "gone": {}, "replaced": {host: replaced}, "Lost": {host: lost}, "unreadable": {host: there, err: errors.New("etcd down")},
	} {
		p := New(Options{Host: func(context.Context, string) (*runtimeapi.Host, error) { return tt.host, tt.err }})
		err := validate(p, attrs(admin, admission.Update, "", grant, held))
		if (err == nil) != tt.ok {
			t.Errorf("a host that is %s: %v, want admitted=%v", name, err, tt.ok)
		}
		if err != nil && tt.err == nil && (!strings.Contains(err.Error(), "web.e1.eth0") || !strings.Contains(err.Error(), "compute.ectobase.dev/recover")) {
			t.Errorf("a host that is %s: the refusal does not say what to do: %v", name, err)
		}
	}
}

// TestNoBindingChangeWhileHeld: the 2b rule "the binding may not change
// while Bound or Releasing" for every writer but a hypervisor (cell-apiserver
// spec §4.4): an instance that carries the computelet's finalizer keeps its
// spec.hostRef (no unbind, no rebind), and a grant copy that carries it
// keeps its host label (a label is never removed while a computelet
// finalizer is present). A copy whose hold is gone (released, or forced
// out by the cell controller manager for a deleted Host) may change; a
// bind of an unbound copy, or a label set on an unlabelled one, is not
// this rule's.
func TestNoBindingChangeWhileHeld(t *testing.T) {
	admin := &user.DefaultInfo{Name: "op", Groups: []string{policy.GroupCellAdmins, user.AllAuthenticated}}
	scheduler := &user.DefaultInfo{Name: policy.GroupCellScheduler, Groups: []string{policy.GroupCellScheduler, user.AllAuthenticated}}
	held := func(obj metav1.Object) {
		obj.SetFinalizers(append(obj.GetFinalizers(), runtimev1alpha1.FinalizerComputelet))
	}
	heldInstance := func(host string) *runtimeapi.MachineInstance { i := boundTo(host); held(i); return i }
	heldGrant := func(host string) *runtimeapi.NetworkAttachment { g := labelled(host, "u1"); held(g); return g }
	heldVolume := func(host string) *runtimeapi.VolumeAttachment { g := volLabelled(host, "u1"); held(g); return g }
	for _, u := range []user.Info{scheduler, broker, admin} {
		for _, tt := range []struct {
			name     string
			sub      string
			old, cur runtime.Object
			ok       bool
		}{
			{"unbind a held instance", "", heldInstance("a"), heldInstance(""), false},
			{"unbind a held instance, dropping the hold in the same write", "", heldInstance("a"), boundTo(""), false},
			{"unbind an instance no longer held", "", boundTo("a"), boundTo(""), true},
			{"bind an unbound instance a stale hold remains on", "", heldInstance(""), heldInstance("a"), true},
			{"a status write to a held instance", "status", heldInstance("a"), heldInstance("a"), true},
			{"release a held instance", "", heldInstance("a"), boundTo("a"), true},
			{"unlabel a held grant", "", heldGrant("a"), heldGrant(""), false},
			{"unlabel a held volume grant", "", heldVolume("a"), heldVolume(""), false},
			{"unlabel a grant no longer held", "", labelled("a", "u1"), labelled("", "u1"), true},
			{"label an unlabelled held grant", "", heldGrant(""), heldGrant("a"), true},
		} {
			err := validate(testPlugin(boundTo("a")), attrs(u, admission.Update, tt.sub, tt.cur, tt.old))
			if (err == nil) != tt.ok {
				t.Errorf("%s by %s: %v, want admitted=%v", tt.name, u.GetName(), err, tt.ok)
			}
		}
	}
}
