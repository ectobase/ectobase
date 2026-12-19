// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	authenticationv1 "k8s.io/api/authentication/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// PrincipalName is the user name cell's principal authenticates as with
// central (spec §3.2).
func PrincipalName(cell string) string {
	return "system:serviceaccount:" + computev1alpha1.CellNamespace + ":" + cell
}

// Principal returns the UID of the principal cs authenticates as with
// central's kube-apiserver (a SelfSubjectReview), which must be cell's
// (PrincipalName); otherwise an error names the identity found.
func Principal(ctx context.Context, cs kubernetes.Interface, cell string) (types.UID, error) {
	r, err := cs.AuthenticationV1().SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("asking central who this cell is: %w", err)
	}
	u := r.Status.UserInfo
	switch {
	case u.Username != PrincipalName(cell):
		return "", fmt.Errorf("central authenticates this broker as %q, not as cell %s's principal %q", u.Username, cell, PrincipalName(cell))
	case u.UID == "":
		return "", fmt.Errorf("central authenticates %q without a UID: the principal is bound to its UID", u.Username)
	}
	return types.UID(u.UID), nil
}

// RegistrationState is how far the broker's registration with central is
// confirmed (spec §3.5).
type RegistrationState int

const (
	// Unregistered: nothing confirmed; no heartbeat, no synchronization.
	Unregistered RegistrationState = iota
	// RegisteredUnconfirmed: confirmed before, central's ectobase API is
	// unreachable now: the heartbeat only.
	RegisteredUnconfirmed
	// Registered: confirmed now: everything.
	Registered
)

func (s RegistrationState) String() string {
	switch s {
	case RegisteredUnconfirmed:
		return "RegisteredUnconfirmed"
	case Registered:
		return "Registered"
	}
	return "Unregistered"
}

var (
	// ErrIdentityConflict: central records another identity, principal,
	// ComputeCell or endpoint than this cell's. Synchronization stops; an
	// operator resolves it.
	ErrIdentityConflict = errors.New("identity conflict: this cell's identity is not the one central records")
	// ErrRegistrationBlocked: central records a registration and this cell
	// has no identity: no automatic adoption.
	ErrRegistrationBlocked = errors.New("central records a registration this cell has no identity for: an operator resets it")
)

// registrationConflicts counts the passes that found an identity conflict
// or a blocked registration.
var registrationConflicts = prometheus.NewCounter(prometheus.CounterOpts{
	Name: "ectobase_broker_registration_conflicts_total",
	Help: "Registration passes that found an identity conflict or a registration this cell has no identity for.",
})

func init() { metrics.Registry.MustRegister(registrationConflicts) }

// DefaultDenialGrace is how long a confirmed cell takes central's 401s and
// 403s, from a principal whose UID is the one it was confirmed for, for a
// moment's (RegisteredUnconfirmed): several times central's fence lag bound
// (10 s) plus a central restart's sync. Past it the cell is Unregistered.
const DefaultDenialGrace = time.Minute

// Registration is the broker's registration state machine (spec §3.5). It
// is not safe for concurrent use: one RegistrationLoop runs it.
type Registration struct {
	// Cell is the ComputeCell this cell is; Pool its designated pool, which
	// the ComputeCell must name.
	Cell, Pool string
	// Central reads and writes central's ectobase API as the cell's
	// principal; reads must be uncached.
	Central client.Client
	// Local reads and writes the cell's CellIdentity.
	Local client.Client
	// Endpoint is the central endpoint the broker is configured with
	// (CentralEndpointOf): the configured CA bundle's trust anchors.
	Endpoint runtimev1alpha1.CentralEndpoint
	// Principal returns the principal's UID (SelfSubjectReview).
	Principal func(ctx context.Context) (types.UID, error)
	// DenialGrace bounds how long central's 401s and 403s count as a
	// moment's once confirmed; zero means DefaultDenialGrace.
	DenialGrace time.Duration
	// Now returns the current time; nil means time.Now.
	Now func() time.Time

	// deniedSince is when central's current run of denials began.
	deniedSince time.Time
}

// Ensure runs the table once: Registered when central confirms this cell's
// identity now, RegisteredUnconfirmed (with the error that made it so)
// when central's ectobase API is unreachable or denies for a moment but
// the local identity was confirmed before, Unregistered otherwise;
// ErrIdentityConflict and ErrRegistrationBlocked stop synchronization (the
// caller reports, retries slowly, never adopts, and stops the broker if it
// was confirmed before). A conflict is recorded on the local identity
// (IdentityConflict) and counted.
func (r *Registration) Ensure(ctx context.Context) (RegistrationState, error) {
	local, err := r.localIdentity(ctx)
	if err != nil {
		return Unregistered, err
	}
	state, err := r.ensure(ctx, local)
	switch {
	case errors.Is(err, ErrIdentityConflict):
		registrationConflicts.Inc()
		if local != nil {
			if rerr := r.reportConflict(ctx, local, err); rerr != nil {
				ctrl.LoggerFrom(ctx).Error(rerr, "recording the identity conflict on the cell's identity")
			}
		}
	case errors.Is(err, ErrRegistrationBlocked):
		registrationConflicts.Inc()
	}
	return state, err
}

func (r *Registration) ensure(ctx context.Context, local *runtimev1alpha1.CellIdentity) (RegistrationState, error) {
	if local != nil {
		if err := r.checkEndpoint(local); err != nil {
			return Unregistered, err
		}
	}
	cc := &computev1alpha1.ComputeCell{}
	if err := r.Central.Get(ctx, client.ObjectKey{Name: r.Cell}, cc); err != nil {
		if apierrors.IsNotFound(err) {
			return Unregistered, fmt.Errorf("central has no ComputeCell %s: %w", r.Cell, err)
		}
		if !confirmed(local) {
			return Unregistered, fmt.Errorf("reading ComputeCell %s: %w", r.Cell, err)
		}
		if apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) {
			return r.denied(ctx, local, err)
		}
		// §3.5: central's ectobase API is unreachable; the heartbeat only.
		return RegisteredUnconfirmed, fmt.Errorf("central's ectobase API is unreachable, the heartbeat goes on: %w", err)
	}
	r.deniedSince = time.Time{}
	if r.Pool != "" && cc.Spec.Pool != r.Pool {
		return Unregistered, fmt.Errorf("%w: ComputeCell %s designates pool %q, this cell serves %q", ErrIdentityConflict, cc.Name, cc.Spec.Pool, r.Pool)
	}
	if local != nil && (local.Spec.ComputeCellRef.Name != cc.Name || local.Spec.ComputeCellRef.UID != cc.UID) {
		return Unregistered, fmt.Errorf("%w: the cell was created for ComputeCell %s (UID %s), central has %s (UID %s)", ErrIdentityConflict,
			local.Spec.ComputeCellRef.Name, local.Spec.ComputeCellRef.UID, cc.Name, cc.UID)
	}
	principal, err := r.Principal(ctx)
	if err != nil {
		if confirmed(local) {
			return RegisteredUnconfirmed, err
		}
		return Unregistered, err
	}
	if local != nil && local.Status.PrincipalUID != "" && local.Status.PrincipalUID != principal {
		return Unregistered, fmt.Errorf("%w: the cell was confirmed as principal %s, it authenticates as %s", ErrIdentityConflict, local.Status.PrincipalUID, principal)
	}
	reg := cc.Status.Registration
	switch {
	case local == nil && reg != nil:
		return Unregistered, ErrRegistrationBlocked
	case reg == nil && confirmed(local):
		// Central lost or reset the registration of a confirmed identity:
		// fail closed, never register again by itself. An operator who
		// wants this cell back deletes its CellIdentity and restarts the
		// broker ("Missing / Empty" then registers it afresh).
		return Unregistered, fmt.Errorf("%w: central records no registration for this confirmed cell (reset or lost); to register it again, delete its CellIdentity and restart the broker",
			ErrIdentityConflict)
	case local == nil:
		if local, err = r.createLocal(ctx, cc); err != nil {
			return Unregistered, err
		}
		fallthrough
	case reg == nil:
		// The compare-and-swap: the update carries the resourceVersion
		// read above, and central admits a registration only while none
		// is stored (D-A12).
		cc.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: local.UID, PrincipalUID: principal, RegisteredAt: metav1.NewTime(r.now())}
		if err := r.Central.Status().Update(ctx, cc); err != nil {
			return Unregistered, fmt.Errorf("registering with central: %w", err) // a conflict: the next pass re-reads
		}
	case reg.CellIdentityUID != local.UID || reg.PrincipalUID != principal:
		return Unregistered, fmt.Errorf("%w: central records identity %s and principal %s, this cell is %s as %s",
			ErrIdentityConflict, reg.CellIdentityUID, reg.PrincipalUID, local.UID, principal)
	}
	return Registered, r.confirmLocal(ctx, local, principal)
}

// checkEndpoint compares the configured endpoint with the one local was
// created for: the same normalized server, and a CA bundle that shares a
// trust anchor with the pinned set. Checked before central is read, so a
// cell configured for another central never talks to it as itself.
func (r *Registration) checkEndpoint(local *runtimev1alpha1.CellIdentity) error {
	if local.Spec.Central.Server != r.Endpoint.Server {
		return fmt.Errorf("%w: the configured central %s is not the one this cell was created for, %s", ErrIdentityConflict, r.Endpoint.Server, local.Spec.Central.Server)
	}
	if pinned := pinnedAnchors(local); !intersects(r.Endpoint.TrustAnchors, pinned) {
		return fmt.Errorf("%w: none of the configured CA bundle's trust anchors %v is pinned for this cell (%v); to pin central's new CA, delete the cell's CellIdentity and restart the broker",
			ErrIdentityConflict, shortAll(r.Endpoint.TrustAnchors), shortAll(pinned))
	}
	return nil
}

// denied handles central's 401 or 403 to a confirmed cell. The principal
// central sees is asked for (SelfSubjectReview, central's kube-apiserver):
// another UID than the one the cell was confirmed for is a conflict.
// Otherwise the denial is a moment's (central's authorizer decides on its
// fenced state without the barrier, so right after a lifecycle change or
// a central restart it can deny where the storage boundary would answer
// 503) for DenialGrace from the first of a run of denials: the heartbeat
// goes on. Past it the cell is Unregistered: the principal is revoked or
// its credential no longer works, and the error says which.
func (r *Registration) denied(ctx context.Context, local *runtimev1alpha1.CellIdentity, cause error) (RegistrationState, error) {
	if p, err := r.Principal(ctx); err == nil && local.Status.PrincipalUID != "" && p != local.Status.PrincipalUID {
		return Unregistered, fmt.Errorf("%w: central denies this cell (%v), and it authenticates as principal %s, not as %s it was confirmed for",
			ErrIdentityConflict, cause, p, local.Status.PrincipalUID)
	}
	now := r.now()
	if r.deniedSince.IsZero() {
		r.deniedSince = now
	}
	if denied := now.Sub(r.deniedSince); denied >= r.denialGrace() {
		return Unregistered, fmt.Errorf("central has denied this cell for %s, longer than a moment's %s: %w", denied.Round(time.Second), r.denialGrace(), cause)
	}
	return RegisteredUnconfirmed, fmt.Errorf("central denies this cell, for a moment until %s: %w", r.deniedSince.Add(r.denialGrace()).Format(time.RFC3339), cause)
}

// localIdentity returns the cell's CellIdentity, nil if it has none.
func (r *Registration) localIdentity(ctx context.Context) (*runtimev1alpha1.CellIdentity, error) {
	id := &runtimev1alpha1.CellIdentity{}
	if err := r.Local.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading the cell's identity: %w", err)
	}
	return id, nil
}

// createLocal creates the cell's identity, Pending, for cc and the
// configured endpoint, its trust anchors pinned. The cell-apiserver keeps
// the status of a create (validation requires its registration state); if
// one ever dropped it, the status is written explicitly.
func (r *Registration) createLocal(ctx context.Context, cc *computev1alpha1.ComputeCell) (*runtimev1alpha1.CellIdentity, error) {
	status := runtimev1alpha1.CellIdentityStatus{Registration: runtimev1alpha1.CellRegistrationPending, TrustAnchors: slices.Clone(r.Endpoint.TrustAnchors)}
	id := &runtimev1alpha1.CellIdentity{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName},
		Spec: runtimev1alpha1.CellIdentitySpec{
			ComputeCellRef: runtimev1alpha1.CellObjectReference{Name: cc.Name, UID: cc.UID},
			Central:        *r.Endpoint.DeepCopy(),
		},
		Status: *status.DeepCopy(),
	}
	if err := r.Local.Create(ctx, id); err != nil {
		return nil, fmt.Errorf("creating the cell's identity: %w", err)
	}
	if id.Status.Registration != status.Registration || !slices.Equal(id.Status.TrustAnchors, status.TrustAnchors) {
		id.Status = status
		if err := r.Local.Status().Update(ctx, id); err != nil {
			return nil, fmt.Errorf("writing the status of the cell's new identity: %w", err)
		}
	}
	return id, nil
}

// confirmLocal records central's confirmation on the local identity:
// Registered, the principal it was confirmed for (once), and the
// configured CA bundle's trust anchors as the pinned set. This roll
// forward happens only here: the bundle shares an anchor with the pinned
// set (checkEndpoint), and a connection verified with it has just
// confirmed the registered ComputeCell, so anchors are added and the ones
// the bundle no longer has are pruned. It clears a conflict it recorded.
func (r *Registration) confirmLocal(ctx context.Context, local *runtimev1alpha1.CellIdentity, principal types.UID) error {
	changed := false
	if !confirmed(local) {
		local.Status.Registration = runtimev1alpha1.CellRegistrationRegistered
		local.Status.ConfirmedAt = ptr.To(metav1.NewTime(r.now()))
		changed = true
	}
	if local.Status.PrincipalUID == "" {
		local.Status.PrincipalUID, changed = principal, true
	}
	if !slices.Equal(local.Status.TrustAnchors, r.Endpoint.TrustAnchors) {
		local.Status.TrustAnchors, changed = slices.Clone(r.Endpoint.TrustAnchors), true
	}
	if c := meta.FindStatusCondition(local.Status.Conditions, runtimev1alpha1.ConditionIdentityConflict); c == nil || c.Status != metav1.ConditionFalse {
		meta.SetStatusCondition(&local.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionIdentityConflict, Status: metav1.ConditionFalse,
			Reason: runtimev1alpha1.ReasonRegistered, Message: "central records this cell's identity and principal", ObservedGeneration: local.Generation})
		changed = true
	}
	if !changed {
		return nil
	}
	if err := r.Local.Status().Update(ctx, local); err != nil {
		return fmt.Errorf("confirming the cell's identity: %w", err)
	}
	return nil
}

// reportConflict sets IdentityConflict on the local identity.
func (r *Registration) reportConflict(ctx context.Context, local *runtimev1alpha1.CellIdentity, cause error) error {
	c := metav1.Condition{Type: runtimev1alpha1.ConditionIdentityConflict, Status: metav1.ConditionTrue,
		Reason: runtimev1alpha1.ReasonIdentityConflict, Message: cause.Error(), ObservedGeneration: local.Generation}
	if have := meta.FindStatusCondition(local.Status.Conditions, c.Type); have != nil && have.Status == c.Status && have.Message == c.Message {
		return nil
	}
	meta.SetStatusCondition(&local.Status.Conditions, c)
	return r.Local.Status().Update(ctx, local)
}

func (r *Registration) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *Registration) denialGrace() time.Duration {
	if r.DenialGrace > 0 {
		return r.DenialGrace
	}
	return DefaultDenialGrace
}

// confirmed reports whether local's registration was confirmed.
func confirmed(local *runtimev1alpha1.CellIdentity) bool {
	return local != nil && local.Status.Registration == runtimev1alpha1.CellRegistrationRegistered
}

// pinnedAnchors is local's pinned set of trust anchors: its status's, or,
// before the broker wrote one, its spec's initial set.
func pinnedAnchors(local *runtimev1alpha1.CellIdentity) []string {
	if len(local.Status.TrustAnchors) > 0 {
		return local.Status.TrustAnchors
	}
	return local.Spec.Central.TrustAnchors
}

// shortAll is each anchor's first eight digits, for messages.
func shortAll(anchors []string) []string {
	out := make([]string, len(anchors))
	for i, a := range anchors {
		out[i] = short(a)
	}
	return out
}

// short is a hash's first eight digits, for messages.
func short(sum string) string {
	if len(sum) > 8 {
		return sum[:8] + "…"
	}
	return sum
}
