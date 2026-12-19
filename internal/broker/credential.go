// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/credagent"
)

var (
	centralTokenExpiry = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ectobase_broker_central_token_expiry_timestamp_seconds",
		Help: "When the broker's central token expires, in seconds since the epoch, as its credential agent reports it.",
	})
	credentialRenewal = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ectobase_broker_central_credential_renewal",
		Help: "The reason of the broker's CredentialRenewal condition: 1 for the current one, 0 for the others.",
	}, []string{"reason"})
	credentialReasons = []string{computev1alpha1.ReasonRenewing, computev1alpha1.ReasonRenewalFailing,
		computev1alpha1.ReasonCredentialExpiring, computev1alpha1.ReasonCredentialExpired, computev1alpha1.ReasonNoCredentialStatus}
)

func init() { metrics.Registry.MustRegister(centralTokenExpiry, credentialRenewal) }

// ReadCredentialStatus reads the credential agent's status of the central
// token file token (credagent.StatusPath); nil, nil if there is none. The
// token's own expiry (its unverified exp claim) cross-checks the status:
// an earlier one is the expiry reported.
func ReadCredentialStatus(token string) (*credagent.Status, error) {
	if token == "" {
		return nil, nil
	}
	path := credagent.StatusPath(token)
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	st := &credagent.Status{}
	if err := json.Unmarshal(b, st); err != nil {
		return nil, fmt.Errorf("the credential status %s: %w", path, err)
	}
	if exp, ok := TokenExpiry(token); ok && (st.ExpiresAt.IsZero() || exp.Before(st.ExpiresAt)) {
		st.ExpiresAt = exp
	}
	return st, nil
}

// TokenExpiry is the exp claim of the JWT in the file token, read without
// verifying it (central verifies it; the broker only cross-checks the
// credential agent's status); false if there is none.
func TokenExpiry(token string) (time.Time, bool) {
	b, err := os.ReadFile(token)
	if err != nil {
		return time.Time{}, false
	}
	parts := strings.Split(strings.TrimSpace(string(b)), ".")
	if len(parts) != 3 {
		return time.Time{}, false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}, false
	}
	var claims struct {
		Exp *int64 `json:"exp"`
	}
	if json.Unmarshal(payload, &claims) != nil || claims.Exp == nil {
		return time.Time{}, false
	}
	return time.Unix(*claims.Exp, 0), true
}

// CredentialCondition is the broker's CredentialRenewal condition from the
// credential agent's status st at now (spec §12): Unknown without a
// status; False/RenewalFailing when the last attempt failed after the last
// success; False/CredentialExpired once the token expired;
// False/CredentialExpiring with under a quarter of its lifetime left;
// True/Renewing otherwise.
func CredentialCondition(st *credagent.Status, now time.Time) metav1.Condition {
	c := metav1.Condition{Type: computev1alpha1.ConditionCredentialRenewal}
	expiry := func() string {
		if st.ExpiresAt.IsZero() {
			return "no token was written yet"
		}
		if !now.Before(st.ExpiresAt) {
			return "the token expired at " + st.ExpiresAt.UTC().Format(time.RFC3339)
		}
		return "the token expires at " + st.ExpiresAt.UTC().Format(time.RFC3339)
	}
	switch {
	case st == nil:
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, computev1alpha1.ReasonNoCredentialStatus,
			"the broker reads no status from its credential agent"
	case st.LastError != "" && st.LastAttempt.After(st.LastSuccess):
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, computev1alpha1.ReasonRenewalFailing,
			fmt.Sprintf("renewing the central token fails: %s; %s", sanitize(st.LastError), expiry())
	case !now.Before(st.ExpiresAt):
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, computev1alpha1.ReasonCredentialExpired, expiry()
	case st.ExpiresAt.Sub(now) < lifetime(st)/4:
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, computev1alpha1.ReasonCredentialExpiring,
			expiry()+": under a quarter of its lifetime is left"
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, computev1alpha1.ReasonRenewing, expiry()
	}
	return c
}

// lifetime is the token's actual lifetime: from the request that wrote it
// to its expiry. Central may cap a token below the lifetime requested.
func lifetime(st *credagent.Status) time.Duration {
	return st.ExpiresAt.Sub(st.LastSuccess)
}

// maxErrorMessage bounds the agent's error in the condition's message.
const maxErrorMessage = 256

// sanitize is the agent's error s as a condition message may carry it:
// control characters (a line break, say) as spaces, and at most
// maxErrorMessage characters.
func sanitize(s string) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || r == utf8.RuneError {
			return ' '
		}
		return r
	}, s)
	if r := []rune(s); len(r) > maxErrorMessage {
		return string(r[:maxErrorMessage]) + "…"
	}
	return s
}

// observeCredential exports st and c as the broker's credential metrics.
func observeCredential(st *credagent.Status, c metav1.Condition) {
	if st != nil && !st.ExpiresAt.IsZero() {
		centralTokenExpiry.Set(float64(st.ExpiresAt.Unix()))
	}
	for _, r := range credentialReasons {
		v := 0.0
		if r == c.Reason {
			v = 1
		}
		credentialRenewal.WithLabelValues(r).Set(v)
	}
}
