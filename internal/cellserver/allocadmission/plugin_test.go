// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package allocadmission

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/authentication/user"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"
)

func identity(id string) user.Info {
	return &user.DefaultInfo{Name: id, Groups: []string{id, user.AllAuthenticated}}
}

var (
	broker            = identity(policy.GroupCellBroker)
	scheduler         = identity(policy.GroupCellScheduler)
	controllerManager = identity(policy.GroupCellControllerManager)
	admin             = &user.DefaultInfo{Name: "op", Groups: []string{policy.GroupCellAdmins, user.AllAuthenticated}}
	hypervisor        = &user.DefaultInfo{Name: policy.HypervisorPrefix + "a", Groups: []string{policy.GroupHypervisors, user.AllAuthenticated}}
	everyone          = []user.Info{broker, scheduler, controllerManager, hypervisor, admin}
)

func resourceOf(obj runtime.Object) schema.GroupVersionResource {
	res := map[string]string{"MachineInstance": "machineinstances", "HostAllocation": "hostallocations",
		"NetworkAttachment": "networkattachments", "VolumeAttachment": "volumeattachments", "Host": "hosts", "RevokedHostCredential": "revokedhostcredentials"}[typeName(obj)]
	return runtimev1alpha1.SchemeGroupVersion.WithResource(res)
}

func typeName(obj runtime.Object) string {
	switch obj.(type) {
	case *runtimeapi.MachineInstance:
		return "MachineInstance"
	case *runtimeapi.HostAllocation:
		return "HostAllocation"
	case *runtimeapi.NetworkAttachment:
		return "NetworkAttachment"
	case *runtimeapi.VolumeAttachment:
		return "VolumeAttachment"
	case *runtimeapi.Host:
		return "Host"
	case *runtimeapi.RevokedHostCredential:
		return "RevokedHostCredential"
	}
	return ""
}

// create is u's create of cur under field manager manager; update u's
// write of cur over old on subresource sub; del u's deletion of old.
func create(u user.Info, cur runtime.Object, manager string) admission.Attributes {
	m := cur.(metav1.Object)
	return admission.NewAttributesRecord(cur, nil, schema.GroupVersionKind{}, m.GetNamespace(), m.GetName(),
		resourceOf(cur), "", admission.Create, &metav1.CreateOptions{FieldManager: manager}, false, u)
}

func update(u user.Info, sub string, cur, old runtime.Object) admission.Attributes {
	m := cur.(metav1.Object)
	return admission.NewAttributesRecord(cur, old, schema.GroupVersionKind{}, m.GetNamespace(), m.GetName(),
		resourceOf(cur), sub, admission.Update, &metav1.UpdateOptions{}, false, u)
}

func del(u user.Info, old runtime.Object) admission.Attributes {
	m := old.(metav1.Object)
	return admission.NewAttributesRecord(nil, old, schema.GroupVersionKind{}, m.GetNamespace(), m.GetName(),
		resourceOf(old), "", admission.Delete, &metav1.DeleteOptions{}, false, u)
}

// instance is the unbound instance copy tenant-a/web.e1.
func instance() *runtimeapi.MachineInstance {
	return &runtimeapi.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "web.e1", UID: "i1",
		Labels: map[string]string{runtimeapi.LabelMachineUID: "m1"}},
		Spec: runtimeapi.MachineInstanceSpec{MachineRef: runtimeapi.MachineReference{Name: "web", UID: "m1"}, Epoch: 1}}
}

// TestBoundCreate: B-create (cell allocation and fencing design §4.5,
// §4.18). No instance is ever created bound, by anyone, under any field
// manager: an entry keys on the UID the server assigns on create, so no
// reservation can exist for it.
func TestBoundCreate(t *testing.T) {
	p := New(Options{})
	hostRef := func() *runtimeapi.MachineInstance {
		i := instance()
		i.Spec.HostRef = &runtimeapi.HostReference{Name: "a", UID: "hu-a", Generation: "x"}
		return i
	}
	label := func() *runtimeapi.MachineInstance {
		i := instance()
		i.Labels[runtimeapi.LabelHost] = "a"
		return i
	}
	both := func() *runtimeapi.MachineInstance {
		i := hostRef()
		i.Labels[runtimeapi.LabelHost] = "a"
		return i
	}
	for _, u := range everyone {
		for name, inst := range map[string]*runtimeapi.MachineInstance{"hostRef": hostRef(), "the host label": label(), "both": both()} {
			for _, manager := range []string{"", "kubectl", runtimev1alpha1.FieldManagerHostScheduler} {
				err := p.Validate(context.Background(), create(u, inst, manager), nil)
				if err == nil || !strings.Contains(err.Error(), "never created bound") {
					t.Errorf("%s creates an instance with %s under %q: %v", u.GetName(), name, manager, err)
				}
			}
		}
		if err := p.Validate(context.Background(), create(u, instance(), ""), nil); err != nil {
			t.Errorf("%s creates an unbound instance: %v", u.GetName(), err)
		}
	}
	if !p.Handles(admission.Create) || !p.Handles(admission.Update) || !p.Handles(admission.Delete) {
		t.Error("the plugin does not see every write")
	}
}

// TestReadFailureIsRetryable (B7.4b review, I3): a rule that could not read
// what it decides on answers 503 with Retry-After, never a 403 a writer
// takes for a decision.
func TestReadFailureIsRetryable(t *testing.T) {
	c := reserveCell(func(c *cell) { c.err = errors.New("etcd down") })
	stored := clearedRecord()
	err := c.plugin().Validate(context.Background(),
		update(scheduler, "", plus(stored, entryOf(boundInstance("1", "", ""), runtimeapi.AllocationReserved, "evpn")), stored), nil)
	var s apierrors.APIStatus
	if !apierrors.IsServiceUnavailable(err) || !errors.As(err, &s) || s.Status().Details == nil || s.Status().Details.RetryAfterSeconds != 1 {
		t.Fatalf("a read failure: %#v", err)
	}
}

// TestCredentialDelete (B7.4b.15 Step 6; design §4.20): a retired
// credential is deleted only once the certificate has expired by the cell's
// clock, its skew bound included: until then the record is what refuses
// it.
func TestCredentialDelete(t *testing.T) {
	cred := func(notAfter time.Time) *runtimeapi.RevokedHostCredential {
		return &runtimeapi.RevokedHostCredential{ObjectMeta: metav1.ObjectMeta{Name: "sha256-" + strings.Repeat("ab", 32)},
			Spec: runtimeapi.RevokedHostCredentialSpec{Host: "h1", NotAfter: metav1.NewTime(notAfter)}}
	}
	// testConfig's clock skew bound is 2 s.
	check(t, "before the certificate's expiry", testCell(), del(admin, cred(testNow.Add(time.Hour))), "notAfter")
	check(t, "within the skew bound after it", testCell(), del(admin, cred(testNow.Add(-time.Second))), "notAfter")
	check(t, "past it and the skew bound", testCell(), del(admin, cred(testNow.Add(-3*time.Second))), "")
	check(t, "no configuration to tell the skew", func() *cell { c := testCell(); c.config = nil; return c }(),
		del(admin, cred(testNow.Add(-time.Hour))), "configuration")
}
