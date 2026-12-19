// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/credagent"
)

func TestCredentialCondition(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	ok := credagent.Status{ExpiresAt: now.Add(8 * time.Minute), Lifetime: "10m", LastSuccess: now.Add(-2 * time.Minute), LastAttempt: now.Add(-2 * time.Minute)}
	for _, tc := range []struct {
		name   string
		st     *credagent.Status // nil: no status file
		status metav1.ConditionStatus
		reason string
	}{
		{"renewing", &ok, metav1.ConditionTrue, computev1alpha1.ReasonRenewing},
		{"no status", nil, metav1.ConditionUnknown, computev1alpha1.ReasonNoCredentialStatus},
		{"last attempt failed", func() *credagent.Status {
			s := ok
			s.LastAttempt, s.LastError = now, "bootstrap token expired"
			return &s
		}(), metav1.ConditionFalse, computev1alpha1.ReasonRenewalFailing},
		{"an old error, renewed since", func() *credagent.Status { s := ok; s.LastError = "earlier"; return &s }(), metav1.ConditionTrue, computev1alpha1.ReasonRenewing},
		{"under a quarter of its lifetime left", func() *credagent.Status {
			s := ok
			s.LastSuccess, s.ExpiresAt = now.Add(-8*time.Minute), now.Add(2*time.Minute)
			return &s
		}(), metav1.ConditionFalse, computev1alpha1.ReasonCredentialExpiring},
		// Central capped a token requested for an hour to ten minutes: its
		// lifetime is its own, from the request to its expiry.
		{"a capped token, early in its own lifetime", func() *credagent.Status { s := ok; s.Lifetime = "1h0m0s"; return &s }(), metav1.ConditionTrue, computev1alpha1.ReasonRenewing},
		{"expired", func() *credagent.Status { s := ok; s.ExpiresAt = now.Add(-time.Second); return &s }(), metav1.ConditionFalse, computev1alpha1.ReasonCredentialExpired},
		{"never renewed", &credagent.Status{Lifetime: "10m", LastAttempt: now, LastError: "forbidden"}, metav1.ConditionFalse, computev1alpha1.ReasonRenewalFailing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := broker.CredentialCondition(tc.st, now)
			if c.Type != computev1alpha1.ConditionCredentialRenewal || c.Status != tc.status || c.Reason != tc.reason || c.Message == "" {
				t.Fatalf("%s/%s: %s", c.Status, c.Reason, c.Message)
			}
		})
	}
}

// The agent's error reaches the condition's message on one line and
// bounded.
func TestCredentialConditionSanitizesTheError(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	st := &credagent.Status{ExpiresAt: now.Add(time.Minute), LastSuccess: now.Add(-9 * time.Minute), LastAttempt: now,
		LastError: "line one\nline two\x1b[31m" + strings.Repeat("x", 4096) + "\xff"}
	c := broker.CredentialCondition(st, now)
	if strings.ContainsAny(c.Message, "\n\x1b") || !utf8.ValidString(c.Message) {
		t.Fatalf("control characters or invalid UTF-8 in %q", c.Message[:80])
	}
	if !strings.Contains(c.Message, "line one line two") || utf8.RuneCountInString(c.Message) > 400 {
		t.Fatalf("message of %d characters: %.80q", utf8.RuneCountInString(c.Message), c.Message)
	}
}

// The condition is the broker's alone: it is a cell-owned condition, and
// a status change is a meaningful change of the health report.
func TestCredentialRenewalIsReported(t *testing.T) {
	found := false
	for _, c := range computev1alpha1.CellOwnedConditions {
		found = found || c == computev1alpha1.ConditionCredentialRenewal
	}
	if !found {
		t.Fatal("CredentialRenewal is not a cell-owned condition: central's admission refuses the broker's write")
	}
	now := time.Now()
	rep := broker.Report(nil, nil, now, time.Hour, true)
	if rep.Credential.Type != computev1alpha1.ConditionCredentialRenewal || rep.Credential.Reason != computev1alpha1.ReasonNoCredentialStatus {
		t.Fatalf("a report without a status file: %+v", rep.Credential)
	}
	failing := rep
	failing.Credential = broker.CredentialCondition(&credagent.Status{LastAttempt: now, LastError: "x"}, now)
	if !(broker.Cadence{Interval: time.Hour}).Due(rep, failing, broker.DefaultHealthMinSpacing) {
		t.Fatal("a credential change is written at once")
	}

	token := filepath.Join(t.TempDir(), "token")
	st, err := broker.ReadCredentialStatus(token)
	if err != nil || st != nil {
		t.Fatalf("no status file: %+v, %v", st, err)
	}
	if err := os.WriteFile(credagent.StatusPath(token), []byte(`{"expiresAt":"2026-12-18T10:10:00Z","lifetime":"10m0s"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if st, err = broker.ReadCredentialStatus(token); err != nil || st == nil || st.Lifetime != "10m0s" {
		t.Fatalf("status file: %+v, %v", st, err)
	}
}

// The token's own exp claim cross-checks the agent's status: a status
// left behind by an older token never reports more time than the token
// in the file has.
func TestCredentialStatusCrossChecksTheToken(t *testing.T) {
	token := filepath.Join(t.TempDir(), "token")
	statusExpiry := time.Date(2026, 12, 18, 10, 10, 0, 0, time.UTC)
	if err := os.WriteFile(credagent.StatusPath(token), []byte(`{"expiresAt":"`+statusExpiry.Format(time.RFC3339)+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	jwt := func(exp time.Time) string {
		enc := base64.RawURLEncoding.EncodeToString
		return enc([]byte(`{"alg":"RS256"}`)) + "." + enc([]byte(fmt.Sprintf(`{"exp":%d,"sub":"x"}`, exp.Unix()))) + ".c2ln"
	}
	for name, tc := range map[string]struct {
		token string
		want  time.Time
	}{
		"an earlier token expiry wins":    {jwt(statusExpiry.Add(-5 * time.Minute)), statusExpiry.Add(-5 * time.Minute)},
		"a later token expiry is ignored": {jwt(statusExpiry.Add(5 * time.Minute)), statusExpiry},
		"a token that is no JWT":          {"opaque", statusExpiry},
	} {
		if err := os.WriteFile(token, []byte(tc.token+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		st, err := broker.ReadCredentialStatus(token)
		if err != nil || st == nil || !st.ExpiresAt.Equal(tc.want) {
			t.Errorf("%s: %+v, %v", name, st, err)
		}
	}
}
