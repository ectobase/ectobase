// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apiserver/pkg/admission"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellserver/refusal"
	"github.com/ectobase/ectobase/internal/fieldallow"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// lease admits a host's write to its own Lease (spec §4.6): named after it,
// in the host Lease namespace, held by its current incarnation and a
// computelet session (holder <hostUID>/<sessionUID>, cell allocation and
// fencing design §4.21: a Lease is evidence only for the incarnation it
// names), for a duration within the installer's range. Only the holder,
// duration, renew and acquire times may change.
func (p *Plugin) lease(ctx context.Context, host string, a admission.Attributes, cur *coordinationv1.Lease) error {
	switch {
	case a.GetSubresource() != "":
		return fmt.Errorf("hosts write no leases/%s", a.GetSubresource())
	case cur.Namespace != p.o.HostLeaseNamespace || cur.Name != host:
		return fmt.Errorf("host %s renews only Lease %s/%s", host, p.o.HostLeaseNamespace, host)
	case cur.Spec.HolderIdentity == nil:
		return fmt.Errorf("lease %s names its holder", host)
	case cur.Spec.LeaseDurationSeconds == nil:
		return errors.New("a host Lease has a duration")
	}
	old, _ := a.GetOldObject().(*coordinationv1.Lease)
	if err := lostMarker(old, cur); err != nil {
		return err
	}
	if err := p.holder(ctx, host, *cur.Spec.HolderIdentity); err != nil {
		return err
	}
	if d := time.Duration(*cur.Spec.LeaseDurationSeconds) * time.Second; d < p.o.LeaseDurationMin || d > p.o.LeaseDurationMax {
		return fmt.Errorf("a host Lease lasts from %s to %s, not %s", p.o.LeaseDurationMin, p.o.LeaseDurationMax, d)
	}
	if old == nil {
		old = &coordinationv1.Lease{ObjectMeta: fieldallow.CreatedMeta(cur)}
	}
	want := old.DeepCopy()
	if err := journalAnnotation(old.Annotations[runtimev1alpha1.AnnotationJournal], cur.Annotations[runtimev1alpha1.AnnotationJournal]); err != nil {
		return err
	}
	if j, ok := cur.Annotations[runtimev1alpha1.AnnotationJournal]; ok {
		if want.Annotations == nil {
			want.Annotations = map[string]string{}
		}
		want.Annotations[runtimev1alpha1.AnnotationJournal] = j
	}
	want.Spec.HolderIdentity = cur.Spec.HolderIdentity
	want.Spec.LeaseDurationSeconds = cur.Spec.LeaseDurationSeconds
	want.Spec.RenewTime = cur.Spec.RenewTime
	want.Spec.AcquireTime = cur.Spec.AcquireTime
	if !fieldallow.SameAfter(want, cur) {
		return errors.New("a host changes only its Lease's holder, duration, renew and acquire times, and its journal annotation")
	}
	return ownership(old, cur, []fieldpath.Path{fieldallow.Path("spec", "holderIdentity"), fieldallow.Path("spec", "leaseDurationSeconds"),
		fieldallow.Path("spec", "renewTime"), fieldallow.Path("spec", "acquireTime"), fieldallow.Path("metadata", "annotations", runtimev1alpha1.AnnotationJournal)})
}

// lostMarker: a host never writes its Lease once the Lease carries the lost
// marker (runtimev1alpha1.AnnotationLost) of the incarnation it writes for
// (cell allocation and fencing design §4.21): the hostwatch decided that
// incarnation lost by a write conditional on the Lease being unrenewed
// since it looked, so a renewal and the decision are serialized on the
// Lease, and once the decision committed, no session of that incarnation
// renews before the cell controller manager took the marker off again. The
// refusal carries hostlease.CauseLost: the computelet then says on its Host that
// it has returned (status.returnedFrom). A host never sets, changes or removes the marker
// itself; a marker naming another incarnation (one that is gone: the
// holder check admits only the Host's current one) stays on the Lease,
// inert.
func lostMarker(old, cur *coordinationv1.Lease) error {
	var was string
	if old != nil {
		was = old.Annotations[runtimev1alpha1.AnnotationLost]
	}
	if cur.Annotations[runtimev1alpha1.AnnotationLost] != was {
		return errors.New("a host never sets, changes or removes its Lease's lost marker: the cell controller manager does")
	}
	if uid, _, ok := hostlease.Parse(*cur.Spec.HolderIdentity); ok && was != "" && hostlease.Marked(old) == uid {
		return refusal.WithCause(hostlease.CauseLost, fmt.Errorf("host incarnation %s was declared lost (its Lease carries %s=%s): no session of it renews the Lease until it has returned", uid, runtimev1alpha1.AnnotationLost, was))
	}
	return nil
}

// journalAnnotation: a host sets its Lease's journal annotation
// (<journalID>/<generation>, cell allocation and fencing design §4.19, T5)
// when absent, and raises its generation for the same journal; it never
// changes the journal, lowers the generation, or removes it: that is a cell
// admin's, after the host lost its journal.
func journalAnnotation(old, cur string) error {
	if cur == old {
		return nil
	}
	if cur == "" {
		return errors.New("a host never removes its Lease's journal annotation: a cell admin does, once the journal is lost")
	}
	id, gen, err := parseJournal(cur)
	if err != nil {
		return err
	}
	if old == "" {
		return nil
	}
	oldID, oldGen, err := parseJournal(old)
	if err != nil {
		return nil // an unparsable stored value is replaced
	}
	switch {
	case id != oldID:
		return fmt.Errorf("the Lease names journal %s; a host never changes it to %s (a cell admin removes the annotation first)", oldID, id)
	case gen < oldGen:
		return fmt.Errorf("journal %s is at generation %d; a host never lowers it to %d", id, oldGen, gen)
	}
	return nil
}

// parseJournal parses <journalID>/<generation>.
func parseJournal(s string) (string, int64, error) {
	id, g, ok := strings.Cut(s, "/")
	gen, err := strconv.ParseInt(g, 10, 64)
	if !ok || id == "" || err != nil || gen < 1 {
		return "", 0, fmt.Errorf("a journal annotation is <journalID>/<generation>, not %q", s)
	}
	return id, gen, nil
}

// holder: a host Lease's holder is <hostUID>/<sessionUID>, the UID the
// host's Host has now (read afresh) and a UUID its computelet chose at
// start (hostlease.Holder). A read error, or no Host, refuses; so does a Host
// without a generation, which could get no work that a provider can end.
func (p *Plugin) holder(ctx context.Context, host, holder string) error {
	uid, _, ok := hostlease.Parse(holder)
	if !ok {
		return fmt.Errorf("a host Lease is held by <hostUID>/<sessionUID>, a session UUID: not %q", holder)
	}
	if p.o.Host == nil {
		return errors.New("the cell cannot read Hosts: no host Lease is written")
	}
	h, err := p.o.Host(ctx, host)
	if err != nil {
		return refusal.ReadFailed("the Host of host "+host+"'s Lease", err)
	}
	if h == nil || h.UID != uid {
		return fmt.Errorf("host %s's Lease names incarnation %s, not its Host's current one", host, uid)
	}
	if h.Status.HostGeneration == nil {
		return fmt.Errorf("host %s has no generation: it takes one before it renews its Lease", host)
	}
	return nil
}
