// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	authenticationv1 "k8s.io/api/authentication/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// CentralEndpointOf is the central endpoint cfg reaches (spec §3.5; plan A
// D-A11): its server URL and the SHA-256 of the CA bundle it verifies
// central with, as configured (CAData, or CAFile read once). A central
// reached without TLS, without a CA, or without verifying its certificate
// is refused: the cell could not tell which central it belongs to.
func CentralEndpointOf(cfg *rest.Config) (runtimev1alpha1.CentralEndpoint, error) {
	u, err := url.Parse(cfg.Host)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return runtimev1alpha1.CentralEndpoint{}, fmt.Errorf("central %q is not an https URL: the cell verifies central through TLS", cfg.Host)
	}
	if cfg.Insecure {
		return runtimev1alpha1.CentralEndpoint{}, errors.New("central is configured with insecure-skip-tls-verify: the cell must verify central against its CA")
	}
	ca := cfg.CAData
	if len(ca) == 0 && cfg.CAFile != "" {
		if ca, err = os.ReadFile(cfg.CAFile); err != nil {
			return runtimev1alpha1.CentralEndpoint{}, fmt.Errorf("reading central's CA: %w", err)
		}
	}
	if len(ca) == 0 {
		return runtimev1alpha1.CentralEndpoint{}, errors.New("central is configured without a CA: the cell must verify central against its CA")
	}
	sum := sha256.Sum256(ca)
	return runtimev1alpha1.CentralEndpoint{Server: cfg.Host, CASHA256: hex.EncodeToString(sum[:])}, nil
}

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

// Registration is the broker's registration state machine (spec §3.5).
type Registration struct {
	// Cell is the ComputeCell this cell is.
	Cell string
	// Central reads and writes central's ectobase API as the cell's
	// principal; reads must be uncached.
	Central client.Client
	// Local reads and writes the cell's CellIdentity.
	Local client.Client
	// Endpoint is the central endpoint the broker is configured with.
	Endpoint runtimev1alpha1.CentralEndpoint
	// Principal returns the principal's UID (SelfSubjectReview).
	Principal func(ctx context.Context) (types.UID, error)
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
}

// Ensure runs the table once: Registered when central confirms this cell's
// identity now, RegisteredUnconfirmed when central's ectobase API is
// unreachable but the local identity was confirmed before, Unregistered
// otherwise; ErrIdentityConflict and ErrRegistrationBlocked stop
// synchronization (the caller reports and retries slowly, never adopts).
// A conflict is recorded on the local identity (IdentityConflict) and
// counted.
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
	if local != nil && local.Spec.Central != r.Endpoint {
		return Unregistered, fmt.Errorf("%w: the configured central %s (CA %s) is not the one this cell was created for, %s (CA %s)", ErrIdentityConflict,
			r.Endpoint.Server, short(r.Endpoint.CASHA256), local.Spec.Central.Server, short(local.Spec.Central.CASHA256))
	}
	cc := &computev1alpha1.ComputeCell{}
	if err := r.Central.Get(ctx, client.ObjectKey{Name: r.Cell}, cc); err != nil {
		if apierrors.IsNotFound(err) {
			return Unregistered, fmt.Errorf("central has no ComputeCell %s: %w", r.Cell, err)
		}
		// A 403 is retryable, never a permanent revocation: central's
		// authorizer decides on its fenced state without the barrier
		// (Peek), so right after a registration's compare-and-swap, a
		// lifecycle change or a central restart it can deny for a moment
		// where the storage boundary would answer 503. The caller retries
		// every pass; a revoked cell stays denied and so never syncs, and
		// central's CellReconciler reports it.
		if confirmed(local) {
			return RegisteredUnconfirmed, nil // §3.5: the heartbeat only
		}
		return Unregistered, fmt.Errorf("reading ComputeCell %s: %w", r.Cell, err)
	}
	if local != nil && (local.Spec.ComputeCellRef.Name != cc.Name || local.Spec.ComputeCellRef.UID != cc.UID) {
		return Unregistered, fmt.Errorf("%w: the cell was created for ComputeCell %s (UID %s), central has %s (UID %s)", ErrIdentityConflict,
			local.Spec.ComputeCellRef.Name, local.Spec.ComputeCellRef.UID, cc.Name, cc.UID)
	}
	principal, err := r.Principal(ctx)
	if err != nil {
		return Unregistered, err
	}
	reg := cc.Status.Registration
	switch {
	case local == nil && reg != nil:
		return Unregistered, ErrRegistrationBlocked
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
	return Registered, r.confirmLocal(ctx, local)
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
// configured endpoint.
func (r *Registration) createLocal(ctx context.Context, cc *computev1alpha1.ComputeCell) (*runtimev1alpha1.CellIdentity, error) {
	id := &runtimev1alpha1.CellIdentity{
		ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName},
		Spec: runtimev1alpha1.CellIdentitySpec{
			ComputeCellRef: runtimev1alpha1.CellObjectReference{Name: cc.Name, UID: cc.UID},
			Central:        r.Endpoint,
		},
		Status: runtimev1alpha1.CellIdentityStatus{Registration: runtimev1alpha1.CellRegistrationPending},
	}
	if err := r.Local.Create(ctx, id); err != nil {
		return nil, fmt.Errorf("creating the cell's identity: %w", err)
	}
	return id, nil
}

// confirmLocal marks the local identity Registered once central's
// registration is confirmed, and clears a conflict it recorded.
func (r *Registration) confirmLocal(ctx context.Context, local *runtimev1alpha1.CellIdentity) error {
	if confirmed(local) && !meta.IsStatusConditionTrue(local.Status.Conditions, runtimev1alpha1.ConditionIdentityConflict) {
		return nil
	}
	if !confirmed(local) {
		local.Status.Registration = runtimev1alpha1.CellRegistrationRegistered
		local.Status.ConfirmedAt = ptr.To(metav1.NewTime(r.now()))
	}
	meta.SetStatusCondition(&local.Status.Conditions, metav1.Condition{Type: runtimev1alpha1.ConditionIdentityConflict, Status: metav1.ConditionFalse,
		Reason: runtimev1alpha1.ReasonRegistered, Message: "central records this cell's identity and principal", ObservedGeneration: local.Generation})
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

// confirmed reports whether local's registration was confirmed.
func confirmed(local *runtimev1alpha1.CellIdentity) bool {
	return local != nil && local.Status.Registration == runtimev1alpha1.CellRegistrationRegistered
}

// short is a hash's first eight digits, for messages.
func short(sum string) string {
	if len(sum) > 8 {
		return sum[:8] + "…"
	}
	return sum
}
