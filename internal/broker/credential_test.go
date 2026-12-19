// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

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
		{"under a quarter of its lifetime left", func() *credagent.Status { s := ok; s.ExpiresAt = now.Add(2 * time.Minute); return &s }(), metav1.ConditionFalse, computev1alpha1.ReasonCredentialExpiring},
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
	if !(broker.Cadence{Interval: time.Hour}).Due(rep, failing, time.Second) {
		t.Fatal("a credential change is written at once")
	}

	path := filepath.Join(t.TempDir(), "token")
	st, err := broker.ReadCredentialStatus(path + credagent.StatusSuffix)
	if err != nil || st != nil {
		t.Fatalf("no status file: %+v, %v", st, err)
	}
	if err := os.WriteFile(path+credagent.StatusSuffix, []byte(`{"expiresAt":"2026-12-18T10:10:00Z","lifetime":"10m0s"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if st, err = broker.ReadCredentialStatus(path + credagent.StatusSuffix); err != nil || st == nil || st.Lifetime != "10m0s" {
		t.Fatalf("status file: %+v, %v", st, err)
	}
}
