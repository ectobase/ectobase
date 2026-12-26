// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/fake"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/pkg/computelet"
)

const (
	publishCall   = volumeruntimev1alpha1.VolumeRuntime_Publish_FullMethodName
	authorizeCall = volumeruntimev1alpha1.VolumeRuntime_AuthorizeHost_FullMethodName
	fenceCall     = volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName
)

// cellGrant is a grant of an execution in cell-a, whose provider is driven pass by pass.
type cellGrant struct {
	*betweenCells
	cell *grantReconciler
	va   *runtimev1alpha1.VolumeAttachment
}

// h1 and h2 are hosts of cell-a.
var (
	h1 = runtimev1alpha1.HostReference{Name: "h1", UID: "h1-uid", Generation: "x"}
	h2 = runtimev1alpha1.HostReference{Name: "h2", UID: "h2-uid", Generation: "x"}
)

// newCellGrant is the grant at volume epoch 13, of an assignment that begins at 11. It is
// published, and bound to no host yet.
func newCellGrant(t *testing.T) *cellGrant {
	t.Helper()
	b := newBetweenCells(t)
	b.assign(1, "cell-a", 0)
	g := &cellGrant{betweenCells: b, cell: b.cells["cell-a"]}
	g.va = g.at(13)
	g.pass(g.cell, g.va)
	g.expect(g.va, runtimev1alpha1.ReasonReady, "the cell published it")
	return g
}

// at makes the cell's grant at epoch, which no pass has seen.
func (g *cellGrant) at(epoch int64) *runtimev1alpha1.VolumeAttachment {
	g.t.Helper()
	va := execution(epoch)
	va.Namespace, va.ResourceVersion = "cell-a", ""
	va.Spec.AssignmentRef.UID, va.Spec.AssignmentRef.GrantUID = "a1", "g1"
	g.ok(g.Create(g.t.Context(), va))
	return va
}

func (g *cellGrant) ctx() context.Context { return cellconn.WithAssignment(g.t.Context(), "a1") }

// authorized checks that va shows its authorization on host at revision, and returns the
// credential.
func (g *cellGrant) authorized(revision int64, host runtimev1alpha1.HostReference) string {
	g.t.Helper()
	c, a := meta.FindStatusCondition(g.va.Status.Conditions, runtimev1alpha1.ConditionAuthorized), g.va.Status.Authorization
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != runtimev1alpha1.ReasonAuthorized || a == nil || a.BindingRevision != revision || a.HostRef != host {
		g.t.Fatalf("%+v, %+v; want host %s authorized at revision %d", c, a, host.Name, revision)
	}
	if len(a.Credential) == 0 {
		g.t.Fatal("no credential")
	}
	return string(a.Credential)
}

// refused checks that va shows reason and no authorization, and is still published: the
// refusal is Authorized's only.
func (g *cellGrant) refused(reason string) {
	g.t.Helper()
	c := meta.FindStatusCondition(g.va.Status.Conditions, runtimev1alpha1.ConditionAuthorized)
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != reason || g.va.Status.Authorization != nil {
		g.t.Fatalf("%+v, %+v; want no authorization for %s", c, g.va.Status.Authorization, reason)
	}
	g.expect(g.va, runtimev1alpha1.ReasonReady, "refused for "+reason)
	if g.va.Status.Phase != runtimev1alpha1.GrantPhaseReady {
		g.t.Fatalf("phase %s", g.va.Status.Phase)
	}
}

// onH1 binds va to h1, and has it authorized there.
func (g *cellGrant) onH1() (credential string) {
	g.t.Helper()
	g.report(g.va, h1, "192.0.2.1")
	g.bind(g.va, 1, h1)
	g.pass(g.cell, g.va)
	return g.authorized(1, h1)
}

// restarted is the cell's side of the library in a new process, which reads the cell
// through c.
func (g *cellGrant) restarted(c client.Client) *grantReconciler {
	return &grantReconciler{Client: c, reader: c, inCell: true, pool: g.cell.pool, resync: g.cell.resync, callTimeout: g.cell.callTimeout,
		handoverDeadline: g.cell.handoverDeadline, eps: g.cell.eps, volumes: g.cell.volumes}
}

// staleClient shows the grant old as it was: a cache that is behind.
type staleClient struct {
	client.Client
	old *runtimev1alpha1.VolumeAttachment
}

func (s staleClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if va, ok := obj.(*runtimev1alpha1.VolumeAttachment); ok && key == client.ObjectKeyFromObject(s.old) {
		s.old.DeepCopyInto(va)
		return nil
	}
	return s.Client.Get(ctx, key, obj, opts...)
}

// TestAuthorizationIsForExactlyTheBinding: nothing is authorized before the cell bound the
// grant to a host, and then exactly that binding.
func TestAuthorizationIsForExactlyTheBinding(t *testing.T) {
	g := newCellGrant(t)
	g.pass(g.cell, g.va)
	if c := meta.FindStatusCondition(g.va.Status.Conditions, runtimev1alpha1.ConditionAuthorized); c != nil || g.va.Status.Authorization != nil || g.calls.count(authorizeCall) != 0 {
		t.Fatalf("without a binding: %+v, %+v", c, g.va.Status.Authorization)
	}
	addresses := []string{"192.0.2.1", "192.0.2.2"}
	g.report(g.va, h1, addresses...)
	g.bind(g.va, 1, h1)
	g.pass(g.cell, g.va)
	credential, id := g.authorized(1, h1), g.va.BackendAttachmentID()
	if err := g.backend.CheckCredential(id, []byte(credential)); err != nil {
		t.Fatal(err)
	}
	req := g.backend.Authorization(id)
	if req.GetVolumeId() != "v-uid" || req.GetHost().GetName() != h1.Name || req.GetHost().GetUid() != string(h1.UID) || req.GetCellUid() != "cell-a-uid" ||
		req.GetInstanceUid() != "i" || req.GetMode() != corev1alpha1.GrantMode_GRANT_MODE_ACTIVE {
		t.Errorf("asked for %v", req)
	}
	if !slices.Equal(req.GetAddresses(), addresses) {
		t.Errorf("addresses %v, want the report's", req.GetAddresses())
	}
	if req.GetEpoch() != 13 || req.GetMachineEpoch() != 7 {
		t.Errorf("volume epoch %d and machine epoch %d, want 13 and 7: they are two counters", req.GetEpoch(), req.GetMachineEpoch())
	}
	conn := &corev1alpha1.VolumeConnection{}
	if err := proto.Unmarshal(g.va.Status.Context, conn); err != nil || len(conn.GetCredential()) != 0 {
		t.Errorf("the connection %v, %v; want one without a credential", conn, err)
	}
}

// TestAuthorizationWaitsForTheRevocationBefore: the binding before is not revoked yet. Each
// pass asks again, and the earlier host's credential is dead once the next has one.
func TestAuthorizationWaitsForTheRevocationBefore(t *testing.T) {
	g := newCellGrant(t)
	first, id := g.onH1(), g.va.BackendAttachmentID()
	g.report(g.va, h2, "192.0.2.2")
	g.backend.HoldRevocation(id, true)
	g.bind(g.va, 2, h2)
	for n := range 3 {
		if result, err := g.cell.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(g.va)}); err != nil || result.RequeueAfter != DefaultResyncInterval {
			t.Fatalf("%v, %v; want it asked again after the resync interval", result, err)
		}
		g.ok(g.Get(t.Context(), client.ObjectKeyFromObject(g.va), g.va))
		g.refused(runtimev1alpha1.ReasonPreviousBindingNotRevoked)
		if got := g.calls.count(authorizeCall); got != 2+n {
			t.Fatalf("%d AuthorizeHost calls, want %d", got, 2+n)
		}
	}
	g.backend.HoldRevocation(id, false)
	g.pass(g.cell, g.va)
	if second := g.authorized(2, h2); second == first {
		t.Error("the second host has the first one's credential")
	}
	if g.backend.CheckCredential(id, []byte(first)) == nil {
		t.Error("the first host's credential still works")
	}
}

// TestAuthorizationUnderAnIncident: an incident lifts it, also one under which the backend
// does not even repeat the Publish, and it returns with the same credential.
func TestAuthorizationUnderAnIncident(t *testing.T) {
	g := newCellGrant(t)
	credential := g.onH1()
	for scope, target := range map[string]string{fake.IncidentScopeHost: string(h1.UID), fake.IncidentScopeVolume: "v-uid", fake.IncidentScopeProvider: ""} {
		g.backend.Hosts.OpenIncident("i-1", scope, target)
		g.pass(g.cell, g.va)
		g.refused(runtimev1alpha1.ReasonIntegrityIncident)
		g.backend.Hosts.CloseIncident("i-1")
		g.pass(g.cell, g.va)
		if got := g.authorized(1, h1); got != credential {
			t.Errorf("after an incident of scope %s: another credential for the same binding", scope)
		}
	}
}

// TestAuthorizationRefusedForGood: the backend knows a newer binding. The grant is not
// asked for again until it has another one.
func TestAuthorizationRefusedForGood(t *testing.T) {
	g := newCellGrant(t)
	g.report(g.va, h1, "192.0.2.1")
	newer := g.va.DeepCopy()
	newer.Status.HostBinding = &runtimev1alpha1.HostBinding{Revision: 2, HostRef: h2, InstanceUID: "i", MachineEpoch: 7}
	req, err := AuthorizeHostRequest(newer, []string{"192.0.2.2"})
	g.ok(err)
	_, err = g.cell.volumes.AuthorizeHost(g.ctx(), req)
	g.ok(err)

	g.bind(g.va, 1, h1)
	g.pass(g.cell, g.va)
	g.refused(runtimev1alpha1.ReasonStaleBindingRevision)
	asked, published := g.calls.count(authorizeCall), g.calls.count(publishCall)
	g.pass(g.cell, g.va)
	if g.calls.count(authorizeCall) != asked || g.calls.count(publishCall) != published+1 {
		t.Fatal("asked again for a binding that is stale for good")
	}

	g.bind(g.va, 2, h1) // the revision that the backend has, on another host
	g.pass(g.cell, g.va)
	g.refused(runtimev1alpha1.ReasonBindingRevisionConflict)
	g.bind(g.va, 3, h1)
	g.pass(g.cell, g.va)
	g.authorized(3, h1)
}

// TestAuthorizationSurvivesAnOutageAndARestart: a call without an answer changes nothing of
// the grant, and neither does the first pass of the next process.
func TestAuthorizationSurvivesAnOutageAndARestart(t *testing.T) {
	g := newCellGrant(t)
	credential := g.onH1()
	before := g.va.ResourceVersion
	g.calls.failWith(authorizeCall, status.Error(codes.Unavailable, "the backend restarts"))
	if _, err := g.cell.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(g.va)}); status.Code(err) != codes.Unavailable {
		t.Fatalf("Reconcile: %v, want the outage, so that it is asked again soon", err)
	}
	g.calls.failWith(authorizeCall, nil)
	g.pass(g.restarted(g), g.va)
	if got := g.authorized(1, h1); got != credential || g.va.ResourceVersion != before {
		t.Fatalf("the grant changed: %+v", g.va.Status)
	}
}

// TestAuthorizationWithoutTheHostsReport: no host is authorized before the cell reported
// it. What is authorized stays when the report goes.
func TestAuthorizationWithoutTheHostsReport(t *testing.T) {
	g := newCellGrant(t)
	g.bind(g.va, 1, h2)
	g.pass(g.cell, g.va)
	g.refused(runtimev1alpha1.ReasonProviderNotReady)
	if n := g.calls.count(authorizeCall); n != 0 {
		t.Fatalf("%d AuthorizeHost calls for a host without a report", n)
	}
	report := g.report(g.va, h1, "192.0.2.1")
	g.bind(g.va, 2, h1)
	g.pass(g.cell, g.va)
	credential, before := g.authorized(2, h1), g.va.ResourceVersion
	g.ok(g.Delete(t.Context(), report))
	g.pass(g.cell, g.va)
	if got := g.authorized(2, h1); got != credential || g.va.ResourceVersion != before {
		t.Fatalf("the grant changed: %+v", g.va.Status)
	}
}

// TestTheGrantOfAnEpochBeforeComesLate: a pass of the cell from before a release may make a
// grant of the epoch that ended after the next epoch's is served. It gets no
// authorization, and goes without a Fence. The next epoch's stays as it is.
func TestTheGrantOfAnEpochBeforeComesLate(t *testing.T) {
	g := newCellGrant(t)
	credential := g.onH1()
	late := g.at(12)
	g.report(late, h2, "192.0.2.2")
	g.bind(late, 1, h2)
	g.pass(g.cell, late)
	if c := meta.FindStatusCondition(late.Status.Conditions, runtimev1alpha1.ConditionReady); c == nil || c.Reason != runtimev1alpha1.ReasonSuperseded || late.Status.Authorization != nil {
		t.Fatalf("the late grant: %+v, %+v; want it superseded", c, late.Status.Authorization)
	}
	if g.backend.Usable(late.BackendAttachmentID()) || !g.backend.Usable(g.va.BackendAttachmentID()) {
		t.Fatal("the late grant took the volume")
	}
	late.Finalizers = []string{storagev1alpha1.FinalizerVolumeProvider} // its host let go
	g.ok(g.Update(t.Context(), late))
	g.release(g.cell, late)
	if err := g.Get(t.Context(), client.ObjectKeyFromObject(late), late); !apierrors.IsNotFound(err) {
		t.Fatalf("the late grant stays: %v", err)
	}
	g.pass(g.cell, g.va)
	if got := g.authorized(1, h1); got != credential || g.backend.CheckCredential(g.va.BackendAttachmentID(), []byte(got)) != nil {
		t.Error("the next epoch's authorization changed")
	}
	if n := g.calls.count(fenceCall); n != 0 {
		t.Errorf("%d fences", n)
	}
}

// supersede fences va's epoch as its cell does.
func (g *cellGrant) supersede() {
	g.t.Helper()
	_, err := g.cell.volumes.Fence(g.ctx(), &volumeruntimev1alpha1.FenceRequest{VolumeId: "v-uid", UpToEpoch: 13, Reason: string(runtimev1alpha1.FenceReasonManual)})
	g.ok(err)
}

// TestAuthorizationGoesWithASupersededGrant: the grant's epoch is over, and so is its
// host's authorization.
func TestAuthorizationGoesWithASupersededGrant(t *testing.T) {
	g := newCellGrant(t)
	g.onH1()
	g.supersede()
	g.pass(g.cell, g.va)
	for _, typ := range []string{runtimev1alpha1.ConditionAuthorized, runtimev1alpha1.ConditionReady} {
		if c := meta.FindStatusCondition(g.va.Status.Conditions, typ); c == nil || c.Status != metav1.ConditionFalse || c.Reason != runtimev1alpha1.ReasonSuperseded {
			t.Errorf("%s is %+v, want False for %s", typ, c, runtimev1alpha1.ReasonSuperseded)
		}
	}
	if g.va.Status.Authorization != nil {
		t.Errorf("still authorized: %+v", g.va.Status.Authorization)
	}
}

// TestALateAnswerForAnEarlierBindingIsNotShown: a pass that read revision 1 gets its answer
// after the cell bound the grant again. The answer is written neither over the newer
// binding nor over the newer binding's authorization.
func TestALateAnswerForAnEarlierBindingIsNotShown(t *testing.T) {
	g := newCellGrant(t)
	g.report(g.va, h1, "192.0.2.1")
	g.report(g.va, h2, "192.0.2.2")
	g.bind(g.va, 1, h1)
	late := g.restarted(staleClient{g, g.va.DeepCopy()})
	g.bind(g.va, 2, h2)
	g.pass(late, g.va)
	if n := g.calls.count(authorizeCall); n != 1 {
		t.Fatalf("%d AuthorizeHost calls, want the backend's answer to the late one", n)
	}
	if c := meta.FindStatusCondition(g.va.Status.Conditions, runtimev1alpha1.ConditionAuthorized); c != nil || g.va.Status.Authorization != nil {
		t.Fatalf("the late answer is shown: %+v, %+v", c, g.va.Status.Authorization)
	}
	g.pass(g.cell, g.va)
	g.authorized(2, h2)
	before := g.va.ResourceVersion
	g.pass(late, g.va)
	g.authorized(2, h2)
	if g.va.ResourceVersion != before {
		t.Error("the late pass wrote")
	}
}

// TestACellPublishes: the grant shows the volume's connection, under the id that its base
// grant and its epoch give it. A grant without the provider's finalizer gets nothing: what
// is published without it would never be released.
func TestACellPublishes(t *testing.T) {
	g := newCellGrant(t)
	if g.va.Status.Phase != runtimev1alpha1.GrantPhaseReady {
		t.Errorf("phase %s", g.va.Status.Phase)
	}
	conn, err := computelet.VolumeConnection(g.va) // as the computelet decodes it
	if err != nil || conn.GetDriver() != "fake" || conn.GetHandle() != "v-uid" || len(conn.GetCredential()) != 0 {
		t.Errorf("connection %v, %v", conn, err)
	}
	if ids := g.backend.AttachmentIDs(); !slices.Equal(ids, []string{"g1.13"}) {
		t.Errorf("the backend publishes %v", ids)
	}

	bare := g.at(14)
	bare.Finalizers = nil
	g.ok(g.Update(t.Context(), bare))
	published := g.calls.count(publishCall)
	g.pass(g.cell, bare)
	if g.calls.count(publishCall) != published || bare.Status.Phase != "" {
		t.Errorf("a grant without the finalizer: %+v", bare.Status)
	}
}

// TestASupersededGrantIsPublishedNoMore, and is unpublished all the same.
func TestASupersededGrantIsPublishedNoMore(t *testing.T) {
	g := newCellGrant(t)
	g.supersede()
	g.pass(g.cell, g.va)
	published, unpublished := g.calls.count(publishCall), g.calls.count(volumeruntimev1alpha1.VolumeRuntime_Unpublish_FullMethodName)
	g.pass(g.cell, g.va)
	if g.calls.count(publishCall) != published {
		t.Error("published again")
	}
	g.release(g.cell, g.va)
	if g.calls.count(volumeruntimev1alpha1.VolumeRuntime_Unpublish_FullMethodName) != unpublished+1 {
		t.Error("not unpublished")
	}
}

// TestASupersededGrantOnAStaleCache: the pass that hears that the grant's epoch is over sees
// the grant as it was created. What it would write, no phase and no context, is refused,
// and the next pass keeps both.
func TestASupersededGrantOnAStaleCache(t *testing.T) {
	b := newBetweenCells(t)
	b.assign(1, "cell-a", 0)
	g := &cellGrant{betweenCells: b, cell: b.cells["cell-a"]}
	g.va = g.at(13)
	created := g.va.DeepCopy()
	g.pass(g.cell, g.va)
	g.supersede()
	g.pass(g.restarted(staleClient{g, created}), g.va)
	g.expect(g.va, runtimev1alpha1.ReasonReady, "a stale pass wrote nothing")
	g.pass(g.cell, g.va)
	if c := meta.FindStatusCondition(g.va.Status.Conditions, runtimev1alpha1.ConditionReady); c.Reason != runtimev1alpha1.ReasonSuperseded || g.va.Status.Phase != runtimev1alpha1.GrantPhaseReady {
		t.Errorf("%+v in phase %s", c, g.va.Status.Phase)
	}
	if conn, err := computelet.VolumeConnection(g.va); err != nil || conn.GetDriver() != "fake" {
		t.Errorf("connection %v, %v", conn, err)
	}
}

// TestARefusedPublishIsAskedAgain: the grant shows why, keeps what it had, and is asked for
// again after the resync interval. None of these answers is final: the volume may be
// restored, and what the backend calls invalid may be the provider's configuration.
func TestARefusedPublishIsAskedAgain(t *testing.T) {
	for reason, answer := range map[string]error{
		ReasonVolumeLost:              status.Error(codes.NotFound, "no volume v-uid"),
		runtimev1alpha1.ReasonInvalid: status.Error(codes.InvalidArgument, "bad"),
	} {
		t.Run(reason, func(t *testing.T) {
			g := newCellGrant(t)
			kept := g.va.Status.Context
			g.calls.failWith(publishCall, answer)
			result, err := g.cell.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(g.va)})
			if err != nil || result.RequeueAfter != DefaultResyncInterval {
				t.Fatalf("%v, %v; want it asked again after the resync interval", result, err)
			}
			g.ok(g.Get(t.Context(), client.ObjectKeyFromObject(g.va), g.va))
			c := meta.FindStatusCondition(g.va.Status.Conditions, runtimev1alpha1.ConditionReady)
			if c.Status != metav1.ConditionFalse || c.Reason != reason || g.va.Status.Phase != runtimev1alpha1.GrantPhaseReady || !slices.Equal(g.va.Status.Context, kept) {
				t.Fatalf("%+v in phase %s", c, g.va.Status.Phase)
			}
			g.calls.failWith(publishCall, nil)
			g.pass(g.cell, g.va)
			g.expect(g.va, runtimev1alpha1.ReasonReady, "the backend takes it again")
		})
	}
}

// TestABaseGrantOfALostVolume: the backend does not have the volume. The grant says so as
// its Volume reads it (see lostGrant), and is asked for again.
func TestABaseGrantOfALostVolume(t *testing.T) {
	vol := placedVolume()
	vol.Status.Phase = storagev1alpha1.VolumePhaseAvailable
	h := newHarness(t, vol, standardClass(), placedGrant())
	result, err := h.grants.Reconcile(t.Context(), grantKey)
	if err != nil || result.RequeueAfter != DefaultResyncInterval {
		t.Fatalf("%v, %v; want it asked again after the resync interval", result, err)
	}
	reasons := map[string]string{}
	for _, c := range h.lastGrantStatus().Status.Conditions {
		reasons[*c.Type] = string(*c.Status) + " " + *c.Reason
	}
	if reasons[runtimev1alpha1.ConditionReady] != "False "+ReasonVolumeLost || reasons[runtimev1alpha1.ConditionDelegated] != "False "+runtimev1alpha1.ReasonProviderNotReady {
		t.Errorf("the grant shows %v", reasons)
	}
}
