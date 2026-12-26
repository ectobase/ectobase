// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cell_test

import (
	"context"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/policy"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// request is one request of the permission matrix: verb on resource (and
// subresource) in namespace ns, named name. A create sends body, as a dry
// run; an update or patch names an object that does not exist, so an
// authorized one answers 404 before any admission.
type request struct {
	verb, resource, sub, ns, name string
	body                          map[string]any
}

func (r request) String() string {
	s := r.verb + " " + r.resource
	if r.sub != "" {
		s += "/" + r.sub
	}
	return s + " " + r.ns + "/" + r.name
}

var (
	runtimeGroup = runtimev1alpha1.SchemeGroupVersion
	leases       = schema.GroupVersionResource{Group: "coordination.k8s.io", Version: "v1", Resource: "leases"}
)

// do sends r as cfg's identity.
func do(ctx context.Context, cfg *rest.Config, r request) error {
	gvr := runtimeGroup.WithResource(r.resource)
	if r.resource == "leases" {
		gvr = leases
	}
	var c dynamic.ResourceInterface = dynamic.NewForConfigOrDie(cfg).Resource(gvr)
	if r.ns != "" {
		c = dynamic.NewForConfigOrDie(cfg).Resource(gvr).Namespace(r.ns)
	}
	var subs []string
	if r.sub != "" {
		subs = []string{r.sub}
	}
	var err error
	switch r.verb {
	case "get":
		_, err = c.Get(ctx, r.name, metav1.GetOptions{}, subs...)
	case "list":
		_, err = c.List(ctx, metav1.ListOptions{Limit: 1})
	case "watch":
		var w interface{ Stop() }
		w, err = c.Watch(ctx, metav1.ListOptions{})
		if err == nil {
			w.Stop()
		}
	case "create":
		_, err = c.Create(ctx, &unstructured.Unstructured{Object: r.body}, metav1.CreateOptions{DryRun: []string{metav1.DryRunAll}}, subs...)
	case "patch":
		_, err = c.Patch(ctx, r.name, types.MergePatchType, []byte(`{}`), metav1.PatchOptions{}, subs...)
	case "update":
		u := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": r.name, "namespace": r.ns}}}
		u.SetGroupVersionKind(gvr.GroupVersion().WithKind("x"))
		_, err = c.Update(ctx, u, metav1.UpdateOptions{}, subs...)
	case "delete":
		err = c.Delete(ctx, r.name, metav1.DeleteOptions{}, subs...)
	case "deletecollection":
		err = c.DeleteCollection(ctx, metav1.DeleteOptions{}, metav1.ListOptions{})
	default:
		Fail("unknown verb " + r.verb)
	}
	return err
}

// authorized: the authorizer let r through (whatever happened after);
// denied: the cell refused it. The authorizer decides everything but a
// Lease create's name, which is in the body: the cellcontrollers admission
// pins that (plan B D-B2). An admission refusal (the fields a write may
// change, the fencing token of an elected identity's write) comes after.
func authorized(id string, r request, err error) bool {
	return err == nil || !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), authzReason(id, r))
}
func denied(id string, r request, err error) bool {
	if r.verb == "create" && r.resource == "leases" && r.ns == runtimev1alpha1.DefaultElectionNamespace {
		return apierrors.IsForbidden(err)
	}
	return apierrors.IsForbidden(err) && strings.Contains(err.Error(), authzReason(id, r))
}

// authzReason is the start of the reason the cell's authorizer gives when it
// denies identity id the request r (policy, controllers.go): an admission
// refusal never carries it.
func authzReason(id string, r request) string {
	return fmt.Sprintf("%s may not %s ", id, r.verb)
}

func obj(apiVersion, kind, ns, name string, rest map[string]any) map[string]any {
	md := map[string]any{"name": name}
	if ns != "" {
		md["namespace"] = ns
	}
	o := map[string]any{"apiVersion": apiVersion, "kind": kind, "metadata": md}
	for k, v := range rest {
		o[k] = v
	}
	return o
}

func instanceBody(ns, name string) map[string]any {
	return obj(runtimeGroup.String(), "MachineInstance", ns, name, map[string]any{"spec": map[string]any{
		"machineRef": map[string]any{"name": "web"}, "epoch": 1, "role": "Reservation", "reservation": map[string]any{}, "class": map[string]any{"name": "small"}}})
}

func fenceBody(ns, name string) map[string]any {
	return obj(runtimeGroup.String(), "Fence", ns, name, map[string]any{"spec": map[string]any{
		"machineRef": map[string]any{"name": "web", "uid": "m1"}, "epoch": 2, "reason": "Migration"}})
}

func leaseBody(name string) map[string]any {
	return obj("coordination.k8s.io/v1", "Lease", runtimev1alpha1.DefaultElectionNamespace, name,
		map[string]any{"spec": map[string]any{"holderIdentity": "pod-1", "leaseDurationSeconds": 15}})
}

var _ = Describe("the cell's permission matrix (cell-controllers spec §5.3)", func() {
	const ns, el, hl = "ecto-matrix", runtimev1alpha1.DefaultElectionNamespace, runtimev1alpha1.DefaultHostLeaseNamespace
	identityBody := obj(runtimeGroup.String(), "CellIdentity", "", runtimev1alpha1.CellIdentityName, map[string]any{
		"spec": map[string]any{"computeCellRef": map[string]any{"name": "cell-a", "uid": "c1"},
			"central": map[string]any{"server": "https://central.example:6443", "trustAnchors": []any{strings.Repeat("a", 64)}}},
		"status": map[string]any{"registration": "Pending"}})

	DescribeTable("lets each controller identity do exactly its matrix row",
		func(ctx SpecContext, id string, allowed []request, refused []request) {
			cfg := cell.Config(id, id)
			for _, r := range allowed {
				err := do(ctx, cfg, r)
				Expect(authorized(id, r, err)).To(BeTrue(), "%s: %s: %v", id, r, err)
			}
			for _, r := range refused {
				err := do(ctx, cfg, r)
				Expect(denied(id, r, err)).To(BeTrue(), "%s: %s: %v", id, r, err)
			}
		},
		Entry("the broker", policy.GroupCellBroker,
			[]request{
				{verb: "list", resource: "hostallocations"},
				{verb: "get", resource: "hostallocations", name: "x"},
				{verb: "get", resource: "machineinstances", ns: ns, name: "x"},
				{verb: "list", resource: "machineinstances"},
				{verb: "watch", resource: "networkattachments"},
				{verb: "create", resource: "machineinstances", ns: ns, body: instanceBody(ns, "web.e1")},
				{verb: "patch", resource: "machineinstances", ns: ns, name: "x"},
				{verb: "update", resource: "machineinstances", ns: ns, name: "x"},
				{verb: "patch", resource: "machineinstances", sub: "status", ns: ns, name: "x"},
				{verb: "delete", resource: "machineinstances", ns: ns, name: "x"},
				{verb: "patch", resource: "networkattachments", ns: ns, name: "x"},
				{verb: "patch", resource: "networkattachments", sub: "status", ns: ns, name: "x"},
				{verb: "delete", resource: "volumeattachments", ns: ns, name: "x"},
				{verb: "patch", resource: "volumeattachments", sub: "status", ns: ns, name: "x"},
				{verb: "list", resource: "hosts"},
				{verb: "get", resource: "hosts", name: "x"},
				{verb: "list", resource: "leases", ns: hl},
				{verb: "watch", resource: "leases", ns: el},
				{verb: "get", resource: "leases", ns: el, name: policy.LeaseSchedulerProgress},
				{verb: "create", resource: "leases", ns: el, body: leaseBody(policy.LeaseBroker)},
				{verb: "patch", resource: "leases", ns: el, name: policy.LeaseBroker},
				{verb: "create", resource: "leases", ns: el, body: leaseBody(policy.LeaseBrokerCentral)},
				{verb: "patch", resource: "leases", ns: el, name: policy.LeaseBrokerCentral},
				{verb: "get", resource: "cellconfigurations", name: runtimev1alpha1.CellConfigurationName},
				{verb: "list", resource: "cellconfigurations"},
				{verb: "watch", resource: "cellconfigurations"},
				{verb: "get", resource: "cellidentities", name: runtimev1alpha1.CellIdentityName},
				{verb: "create", resource: "cellidentities", body: identityBody},
				{verb: "patch", resource: "cellidentities", sub: "status", name: runtimev1alpha1.CellIdentityName},
				// Provider reports, reflected from central (design §4.26).
				{verb: "list", resource: "hostproviderstatuses"},
				{verb: "patch", resource: "hostproviderstatuses", name: "x"},
				{verb: "patch", resource: "hostproviderstatuses", sub: "status", name: "x"},
				{verb: "delete", resource: "hostproviderstatuses", name: "x"},
			},
			[]request{
				// B7.4b.15: a cell admin's alone.
				{verb: "list", resource: "revokedhostcredentials"},
				{verb: "get", resource: "revokedhostcredentials", name: "x"},
				{verb: "create", resource: "revokedhostcredentials", body: credentialBody()},
				{verb: "patch", resource: "hostallocations", name: "x"},
				{verb: "delete", resource: "hostallocations", name: "x"},
				{verb: "deletecollection", resource: "machineinstances", ns: ns},
				{verb: "patch", resource: "hosts", sub: "status", name: "x"},
				{verb: "patch", resource: "hosts", name: "x"},
				{verb: "patch", resource: "leases", ns: el, name: policy.LeaseScheduler},
				{verb: "create", resource: "leases", ns: el, body: leaseBody(policy.LeaseScheduler)},
				{verb: "create", resource: "leases", ns: hl, body: leaseBody(policy.LeaseBroker)},
				{verb: "patch", resource: "leases", ns: hl, name: "x"},
				{verb: "list", resource: "leases"},
				{verb: "list", resource: "leases", ns: "default"},
				{verb: "patch", resource: "cellconfigurations", name: runtimev1alpha1.CellConfigurationName},
				{verb: "delete", resource: "cellconfigurations", name: runtimev1alpha1.CellConfigurationName},
				{verb: "patch", resource: "cellidentities", name: runtimev1alpha1.CellIdentityName},
				{verb: "delete", resource: "cellidentities", name: runtimev1alpha1.CellIdentityName},
				{verb: "get", resource: "fences", ns: ns, name: "x"},
				{verb: "create", resource: "fences", ns: ns, body: fenceBody(ns, "web.e2")},
				{verb: "patch", resource: "fences", sub: "status", ns: ns, name: "x"},
				{verb: "delete", resource: "fences", ns: ns, name: "x"},
			}),
		Entry("the cell scheduler", policy.GroupCellScheduler,
			[]request{
				{verb: "get", resource: "hostallocations", name: "x"},
				{verb: "list", resource: "hostallocations"},
				{verb: "watch", resource: "hostallocations"},
				{verb: "create", resource: "hostallocations", body: obj(runtimeGroup.String(), "HostAllocation", "", "x", map[string]any{"spec": map[string]any{"hostUID": "u"}})},
				{verb: "patch", resource: "hostallocations", name: "x"},
				{verb: "delete", resource: "hostallocations", name: "x"},
				{verb: "list", resource: "machineinstances"},
				{verb: "patch", resource: "machineinstances", ns: ns, name: "x"},
				{verb: "patch", resource: "machineinstances", sub: "status", ns: ns, name: "x"},
				{verb: "watch", resource: "volumeattachments"},
				{verb: "patch", resource: "volumeattachments", ns: ns, name: "x"},
				{verb: "patch", resource: "networkattachments", ns: ns, name: "x"},
				{verb: "list", resource: "hosts"},
				{verb: "list", resource: "leases", ns: hl},
				{verb: "list", resource: "leases", ns: el},
				{verb: "create", resource: "leases", ns: el, body: leaseBody(policy.LeaseScheduler)},
				{verb: "patch", resource: "leases", ns: el, name: policy.LeaseScheduler},
				{verb: "patch", resource: "leases", ns: el, name: policy.LeaseSchedulerProgress},
				{verb: "get", resource: "cellconfigurations", name: runtimev1alpha1.CellConfigurationName},
				{verb: "list", resource: "cellconfigurations"},
				{verb: "watch", resource: "cellconfigurations"},
				{verb: "list", resource: "hostproviderstatuses"},
				{verb: "get", resource: "hostproviderstatuses", name: "x"},
			},
			[]request{
				{verb: "get", resource: "cellidentities", name: runtimev1alpha1.CellIdentityName},
				// B7.4b.15: a cell admin's alone.
				{verb: "list", resource: "revokedhostcredentials"},
				{verb: "get", resource: "revokedhostcredentials", name: "x"},
				{verb: "create", resource: "revokedhostcredentials", body: credentialBody()},
				{verb: "patch", resource: "hostproviderstatuses", sub: "status", name: "x"},
				{verb: "delete", resource: "hostproviderstatuses", name: "x"},
				{verb: "create", resource: "machineinstances", ns: ns, body: instanceBody(ns, "web.e1")},
				{verb: "delete", resource: "machineinstances", ns: ns, name: "x"},
				{verb: "patch", resource: "networkattachments", sub: "status", ns: ns, name: "x"},
				{verb: "patch", resource: "volumeattachments", sub: "status", ns: ns, name: "x"},
				{verb: "delete", resource: "networkattachments", ns: ns, name: "x"},
				{verb: "patch", resource: "hosts", sub: "status", name: "x"},
				{verb: "patch", resource: "leases", ns: el, name: policy.LeaseBroker},
				{verb: "create", resource: "leases", ns: el, body: leaseBody(policy.LeaseBroker)},
				{verb: "patch", resource: "leases", ns: el, name: policy.LeaseControllerManagerProgress},
				{verb: "patch", resource: "cellconfigurations", name: runtimev1alpha1.CellConfigurationName},
				{verb: "deletecollection", resource: "hostallocations"},
				{verb: "list", resource: "cellidentities"},
				{verb: "patch", resource: "cellidentities", sub: "status", name: runtimev1alpha1.CellIdentityName},
				{verb: "list", resource: "fences"},
				{verb: "create", resource: "fences", ns: ns, body: fenceBody(ns, "web.e2")},
				{verb: "patch", resource: "fences", sub: "status", ns: ns, name: "x"},
			}),
		Entry("the cell controller manager", policy.GroupCellControllerManager,
			[]request{
				{verb: "list", resource: "hostallocations"},
				{verb: "watch", resource: "hostallocations"},
				{verb: "list", resource: "hosts"},
				{verb: "patch", resource: "hosts", sub: "status", name: "x"},
				{verb: "update", resource: "hosts", sub: "status", name: "x"},
				// The hostwatch: a provider's refusal of a host's generation.
				{verb: "list", resource: "hostproviderstatuses"},
				{verb: "get", resource: "machineinstances", ns: ns, name: "x"},
				{verb: "patch", resource: "machineinstances", ns: ns, name: "x"},
				{verb: "patch", resource: "machineinstances", sub: "status", ns: ns, name: "x"},
				{verb: "patch", resource: "networkattachments", ns: ns, name: "x"},
				{verb: "patch", resource: "volumeattachments", ns: ns, name: "x"},
				{verb: "list", resource: "leases", ns: hl},
				{verb: "create", resource: "leases", ns: el, body: leaseBody(policy.LeaseControllerManager)},
				{verb: "patch", resource: "leases", ns: el, name: policy.LeaseControllerManagerProgress},
				{verb: "list", resource: "cellconfigurations"},
				{verb: "watch", resource: "cellconfigurations"},
				{verb: "get", resource: "cellconfigurations", name: runtimev1alpha1.CellConfigurationName},
				// M5: a delegated Machine's executions, their grants and
				// Fences. Which objects, the admission decides.
				{verb: "create", resource: "machineinstances", ns: ns, body: instanceBody(ns, "web.e1")},
				{verb: "delete", resource: "machineinstances", ns: ns, name: "x"},
				{verb: "patch", resource: "networkattachments", sub: "status", ns: ns, name: "x"},
				{verb: "patch", resource: "volumeattachments", sub: "status", ns: ns, name: "x"},
				{verb: "delete", resource: "volumeattachments", ns: ns, name: "x"},
				{verb: "list", resource: "fences"},
				{verb: "watch", resource: "fences"},
				{verb: "create", resource: "fences", ns: ns, body: fenceBody(ns, "web.e2")},
				{verb: "patch", resource: "fences", ns: ns, name: "x"},
				{verb: "patch", resource: "fences", sub: "status", ns: ns, name: "x"},
				{verb: "delete", resource: "fences", ns: ns, name: "x"},
			},
			[]request{
				// B7.4b.15: a cell admin's alone.
				{verb: "list", resource: "revokedhostcredentials"},
				{verb: "get", resource: "revokedhostcredentials", name: "x"},
				{verb: "create", resource: "revokedhostcredentials", body: credentialBody()},
				{verb: "patch", resource: "hosts", name: "x"},
				{verb: "patch", resource: "hostproviderstatuses", sub: "status", name: "x"},
				{verb: "delete", resource: "hosts", name: "x"},
				{verb: "patch", resource: "hostallocations", name: "x"},
				{verb: "create", resource: "hostallocations", body: obj(runtimeGroup.String(), "HostAllocation", "", "x", map[string]any{"spec": map[string]any{"hostUID": "u"}})},
				{verb: "deletecollection", resource: "machineinstances", ns: ns},
				{verb: "deletecollection", resource: "fences", ns: ns},
				{verb: "patch", resource: "leases", ns: el, name: policy.LeaseSchedulerProgress},
				{verb: "patch", resource: "leases", ns: hl, name: "x"},
				{verb: "create", resource: "leases", ns: el, body: leaseBody(policy.LeaseBroker)},
				{verb: "patch", resource: "leases", ns: el, name: policy.LeaseBrokerCentral},
				{verb: "patch", resource: "cellconfigurations", name: runtimev1alpha1.CellConfigurationName},
				{verb: "get", resource: "cellidentities", name: runtimev1alpha1.CellIdentityName},
			}),
	)
})

var _ = Describe("a controller's Lease name, however the Lease is created (cell-controllers spec §5.3)", func() {
	// apply applies a Lease named name in the election namespace as cfg's
	// identity: an apply to a missing object creates it.
	apply := func(ctx context.Context, cfg *rest.Config, name string, dryRun bool) error {
		body := []byte(`{"apiVersion":"coordination.k8s.io/v1","kind":"Lease","metadata":{"name":"` + name + `","namespace":"` +
			runtimev1alpha1.DefaultElectionNamespace + `"},"spec":{"holderIdentity":"pod-1","leaseDurationSeconds":15}}`)
		opts := metav1.PatchOptions{FieldManager: "test", Force: ptr.To(true)}
		if dryRun {
			opts.DryRun = []string{metav1.DryRunAll}
		}
		_, err := dynamic.NewForConfigOrDie(cfg).Resource(leases).Namespace(runtimev1alpha1.DefaultElectionNamespace).
			Patch(ctx, name, types.ApplyPatchType, body, opts)
		return err
	}
	// generate creates a Lease whose name the server generates from prefix.
	generate := func(ctx context.Context, cfg *rest.Config, prefix string) error {
		u := &unstructured.Unstructured{Object: leaseBody("")}
		u.SetName("")
		u.SetGenerateName(prefix)
		_, err := dynamic.NewForConfigOrDie(cfg).Resource(leases).Namespace(runtimev1alpha1.DefaultElectionNamespace).
			Create(ctx, u, metav1.CreateOptions{})
		return err
	}

	It("refuses a Lease created by generateName, by an apply to a missing Lease, or by a dry-run apply, under another name", func(ctx SpecContext) {
		for _, tc := range []struct {
			cfg     *rest.Config
			own     string
			foreign string
		}{
			{cell.BrokerConfig(), policy.LeaseBroker, policy.LeaseScheduler},
			{cell.SchedulerConfig(), policy.LeaseSchedulerProgress, policy.LeaseControllerManagerProgress},
			{cell.ControllerManagerConfig(), policy.LeaseControllerManagerProgress, policy.LeaseBroker},
		} {
			By(tc.cfg.Username + tc.own)
			for _, prefix := range []string{tc.foreign, tc.own} {
				err := generate(ctx, tc.cfg, prefix)
				Expect(apierrors.IsForbidden(err)).To(BeTrue(), "generateName %s: %v", prefix, err)
			}
			err := apply(ctx, tc.cfg, tc.foreign, false)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "apply-create of %s: %v", tc.foreign, err)
			err = apply(ctx, tc.cfg, tc.foreign, true)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "dry-run apply of %s: %v", tc.foreign, err)
			Expect(apply(ctx, tc.cfg, tc.own, true)).To(Succeed(), "a dry-run apply of its own Lease")
		}
	})
})

// credentialBody is a RevokedHostCredential of host a.
func credentialBody() map[string]any {
	return obj(runtimeGroup.String(), "RevokedHostCredential", "", "sha256-"+strings.Repeat("ab", 32),
		map[string]any{"spec": map[string]any{"host": "a", "revokedAt": "2026-12-19T10:00:00Z", "notAfter": "2027-12-19T10:00:00Z"}})
}
