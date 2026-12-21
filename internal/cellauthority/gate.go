// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cellauthority is the consumers' side of a cell's execution
// authority (M2): the check the cell's host scheduler (before every
// reservation and binding) and its computelets (before every gated
// operation) make against the CellIdentity's status.authority, which the
// broker writes. The authority is an absolute expiry on the broker's clock:
// a consumer trusts it only while it is ahead of its own clock by the
// assumed clock skew and a margin, so it expires on every consumer before
// central can declare the cell lost (see SafeTiming), and it survives every
// restart. Nothing here is cached.
package cellauthority

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

const (
	// DefaultMaxClockSkew is the clock skew assumed between any two clocks
	// of a cell and central, unless configured otherwise (--max-clock-skew).
	// It is an assumption, not measured (M2; clock evidence is M5).
	DefaultMaxClockSkew = 2 * time.Second
	// Margin is what a consumer leaves on top of the skew: the time between
	// its check and the operation it guards.
	Margin = time.Second
	// MaxDrift is the rate, in parts per million, at which a clock is
	// assumed to drift at most.
	MaxDrift = 100
)

// Gate checks the cell's execution authority.
type Gate struct {
	// Reader reads the CellIdentity past every cache.
	Reader client.Reader
	// MaxClockSkew is the assumed skew between the broker's clock and the
	// consumer's; zero means DefaultMaxClockSkew.
	MaxClockSkew time.Duration
	// Now returns the current time; nil means time.Now.
	Now func() time.Time
}

// Check reads the CellIdentity and returns "" while the cell holds valid
// execution authority, and why not otherwise. An error is a failed read;
// a cell without a CellIdentity holds none.
func (g Gate) Check(ctx context.Context) (string, error) {
	id := &runtimev1alpha1.CellIdentity{}
	if err := g.Reader.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id); err != nil {
		if apierrors.IsNotFound(err) {
			return "the cell has no identity, so no execution authority", nil
		}
		return "", fmt.Errorf("reading the cell's execution authority: %w", err)
	}
	return Valid(id.Status.Authority, g.now(), g.skew()), nil
}

// Valid returns "" when authority a is valid at now on a clock that may be
// skew apart from the broker's: nothing revoked it, and its validUntil,
// less skew and Margin, is still ahead of now. It returns why not
// otherwise.
func Valid(a *runtimev1alpha1.CellAuthority, now time.Time, skew time.Duration) string {
	switch {
	case a == nil:
		return "the cell holds no execution authority: its broker has not granted any"
	case a.RevokedLoss != "":
		return fmt.Sprintf("the cell's execution authority is revoked: central declared the cell lost (loss %s), and only its readmission restores it", a.RevokedLoss)
	case a.ValidUntil == nil:
		return "the cell holds no execution authority: " + a.Message
	}
	if end := a.ValidUntil.Add(-skew - Margin); !now.Before(end) {
		return fmt.Sprintf("the cell's execution authority expired: valid until %s, less %s of clock skew and %s of margin",
			a.ValidUntil.UTC().Format(time.RFC3339), skew, Margin)
	}
	return ""
}

func (g Gate) skew() time.Duration {
	if g.MaxClockSkew > 0 {
		return g.MaxClockSkew
	}
	return DefaultMaxClockSkew
}

func (g Gate) now() time.Time {
	if g.Now != nil {
		return g.Now()
	}
	return time.Now()
}

// SafeTiming checks the static timing condition of execution authority
// (M2): with W the longest heartbeat Lease duration central trusts (a
// broker grants authority for at most that long after it sent a renewal
// central accepted), grace the cell grace, skew the assumed clock skew and
// ρ = MaxDrift, the authority ends on every consumer before central can
// declare the cell lost:
//
//	W(1+ρ) + skew + Margin < (W + grace)(1−ρ)
//
// Central times the Lease from when it sees the renewal, no earlier than
// the broker sent it, and each side measures its interval on a clock that
// may drift by ρ. It returns an error naming the values otherwise.
func SafeTiming(w, grace, skew time.Duration) error {
	rho := float64(MaxDrift) / 1e6
	lhs := float64(w)*(1+rho) + float64(skew+Margin)
	rhs := float64(w+grace) * (1 - rho)
	if lhs < rhs {
		return nil
	}
	return fmt.Errorf("unsafe execution-authority timing: a heartbeat Lease of up to %s (+%d ppm drift), %s of clock skew and %s of margin "+
		"is %s, not less than the %s (−%d ppm) after which central declares a cell lost (Lease duration plus a cell grace of %s)",
		w, MaxDrift, skew, Margin, time.Duration(lhs), time.Duration(rhs), MaxDrift, grace)
}
