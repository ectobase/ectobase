// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/celljoin"
)

var (
	centralCertificateExpiry = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "ectobase_broker_central_certificate_expiry_timestamp_seconds",
		Help: "When the broker's certificate for central expires, in seconds since the epoch.",
	})
	credentialRenewal = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ectobase_broker_central_credential_renewal",
		Help: "The reason of the broker's CredentialRenewal condition: 1 for the current one, 0 for the others.",
	}, []string{"reason"})
	credentialReasons = []string{computev1alpha1.ReasonRenewing, computev1alpha1.ReasonRenewalFailing,
		computev1alpha1.ReasonCredentialExpiring, computev1alpha1.ReasonCredentialExpired}
)

func init() { metrics.Registry.MustRegister(centralCertificateExpiry, credentialRenewal) }

// CredentialCondition is the broker's CredentialRenewal condition from the
// status of its certificate for central at now (spec §12): until when the
// cell can reach central, whatever happens. False/RenewalFailing when the
// last attempts at a new one failed; False/CredentialExpired once it expired;
// False/CredentialExpiring with under a tenth of its lifetime left, after
// the time at which it is renewed (celljoin.Credential); True/Renewing
// otherwise.
func CredentialCondition(st celljoin.Status, now time.Time) metav1.Condition {
	c := metav1.Condition{Type: computev1alpha1.ConditionCredentialRenewal, Status: metav1.ConditionFalse}
	expiry := "the cell never had a certificate for central"
	if !st.NotAfter.IsZero() {
		expiry = "the cell's certificate for central is valid until " + st.NotAfter.UTC().Format(time.RFC3339)
	}
	switch {
	case !now.Before(st.NotAfter):
		c.Reason, c.Message = computev1alpha1.ReasonCredentialExpired, expiry+": the cell has to join again"
	case !st.Failing.IsZero():
		c.Reason, c.Message = computev1alpha1.ReasonRenewalFailing, expiry+", and getting a new one has failed since "+
			st.Failing.UTC().Format(time.RFC3339)+": see the broker's log and the CertificateSigningRequests in central"
	case st.NotAfter.Sub(now) < st.NotAfter.Sub(st.NotBefore)/10:
		c.Reason, c.Message = computev1alpha1.ReasonCredentialExpiring, expiry+": under a tenth of its lifetime is left"
	default:
		c.Status, c.Reason, c.Message = metav1.ConditionTrue, computev1alpha1.ReasonRenewing, expiry
	}
	return c
}

// observeCredential exports st and c as the broker's credential metrics.
func observeCredential(st celljoin.Status, c metav1.Condition) {
	if !st.NotAfter.IsZero() {
		centralCertificateExpiry.Set(float64(st.NotAfter.Unix()))
	}
	for _, r := range credentialReasons {
		v := 0.0
		if r == c.Reason {
			v = 1
		}
		credentialRenewal.WithLabelValues(r).Set(v)
	}
}
