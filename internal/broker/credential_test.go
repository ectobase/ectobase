// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/broker"
	"github.com/ectobase/ectobase/internal/celljoin"
)

// The condition says until when the cell can reach central, and warns when a
// certificate that should have been renewed long ago was not.
func TestCredentialCondition(t *testing.T) {
	issued := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	const lifetime = 100 * time.Hour
	cert := celljoin.Status{NotBefore: issued, NotAfter: issued.Add(lifetime)}
	failing := cert
	failing.Failing = issued.Add(80 * time.Hour)
	for _, tc := range []struct {
		name    string
		st      celljoin.Status
		age     time.Duration
		status  metav1.ConditionStatus
		reason  string
		message string
	}{
		{"new", cert, time.Hour, metav1.ConditionTrue, computev1alpha1.ReasonRenewing, "until 2026-12-22T14:00:00Z"},
		{"about to be renewed", cert, 89 * time.Hour, metav1.ConditionTrue, computev1alpha1.ReasonRenewing, "until 2026-12-22T14:00:00Z"},
		{"under a tenth of its lifetime left", cert, 91 * time.Hour, metav1.ConditionFalse, computev1alpha1.ReasonCredentialExpiring, "until 2026-12-22T14:00:00Z"},
		{"renewals fail", failing, 81 * time.Hour, metav1.ConditionFalse, computev1alpha1.ReasonRenewalFailing, "since 2026-12-21T18:00:00Z"},
		{"expired", failing, lifetime, metav1.ConditionFalse, computev1alpha1.ReasonCredentialExpired, "join again"},
		{"none", celljoin.Status{}, 0, metav1.ConditionFalse, computev1alpha1.ReasonCredentialExpired, "join again"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := broker.CredentialCondition(tc.st, issued.Add(tc.age))
			if c.Type != computev1alpha1.ConditionCredentialRenewal || c.Status != tc.status || c.Reason != tc.reason || !strings.Contains(c.Message, tc.message) {
				t.Fatalf("%s/%s: %s", c.Status, c.Reason, c.Message)
			}
		})
	}
}

// The condition is the broker's alone: central's admission lets a cell
// write it, and a status change is a meaningful change of the health report.
func TestCredentialRenewalIsReported(t *testing.T) {
	if !slices.Contains(computev1alpha1.CellOwnedConditions, computev1alpha1.ConditionCredentialRenewal) {
		t.Fatal("CredentialRenewal is not a cell-owned condition: central's admission refuses the broker's write")
	}
	now := time.Now()
	cert := celljoin.Status{NotBefore: now, NotAfter: now.Add(time.Hour)}
	rep := report(nil, nil, now, true)
	failing := rep
	cert.Failing = now
	failing.Credential = broker.CredentialCondition(cert, now)
	if !(broker.Cadence{Interval: time.Hour}).Due(rep, failing, broker.DefaultHealthMinSpacing) {
		t.Fatal("a credential change is written at once")
	}
}
