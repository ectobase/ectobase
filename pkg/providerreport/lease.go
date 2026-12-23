// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providerreport

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

const (
	// LeaseDuration is a provider Lease's duration; it is renewed every
	// quarter of it.
	LeaseDuration = 40 * time.Second
	// MaxResync and MaxCallTimeout bound a Reporter's rounds, whatever its
	// provider configures for its other work, so that central can tell a
	// slow provider from a stalled one (AssessmentDeadline).
	MaxResync      = 10 * time.Second
	MaxCallTimeout = 30 * time.Second
	// AssessmentDeadline is how long a provider's assessment sequence may
	// stand still before central takes its reports for stale: two rounds at
	// their slowest, so one lost round or a change of leader is no stall,
	// and 10 s for the writes.
	AssessmentDeadline = 2*(MaxResync+MaxCallTimeout) + 10*time.Second
)

// The field managers of a provider Lease: one for its renewal, one for its
// assessment sequence, so neither write touches the other's fact.
const (
	leaseFieldManager    = "ectobase-provider-lease"
	sequenceFieldManager = "ectobase-provider-assessment"
)

// Lease is a central provider's Lease
// (runtimev1alpha1.VolumeProviderLeaseName, ProviderLeaseName). It carries
// two facts, written apart: its renewal says that a process of the provider
// leads and runs, its assessment sequence
// (runtimev1alpha1.AnnotationAssessmentSequence) that the provider's
// assessments of the hosts progress.
type Lease struct {
	Client client.Client
	// Reader reads past the cache.
	Reader          client.Reader
	Namespace, Name string

	// renewed is when the last renewal that succeeded began.
	renewed atomic.Pointer[time.Time]
}

// Held reports whether this process renewed the Lease so recently that nobody
// takes it for expired yet: a quarter of its duration before that. In a cell
// the broker writes the reports of a provider whose Lease it saw expire, so a
// provider writes them only while Held (M5 contracts, section 5).
func (l *Lease) Held() bool {
	at := l.renewed.Load()
	return at != nil && time.Since(*at) < LeaseDuration*3/4
}

// Start renews the Lease until ctx is done. A failed renewal is logged and
// tried again at the next tick.
func (l *Lease) Start(ctx context.Context) error {
	holder := holderIdentity()
	ticker := time.NewTicker(LeaseDuration / 4)
	defer ticker.Stop()
	for {
		if err := l.renew(ctx, holder); err != nil && ctx.Err() == nil {
			ctrl.LoggerFrom(ctx).Error(err, "renewing the provider Lease", "namespace", l.Namespace, "name", l.Name)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// NeedLeaderElection is true: only the leading replica serves.
func (l *Lease) NeedLeaderElection() bool { return true }

func (l *Lease) renew(ctx context.Context, holder string) error {
	ctx, cancel := context.WithTimeout(ctx, LeaseDuration/4)
	defer cancel()
	now := time.Now()
	if err := l.Client.Apply(ctx, coordinationv1ac.Lease(l.Name, l.Namespace).
		WithSpec(coordinationv1ac.LeaseSpec().
			WithHolderIdentity(holder).
			WithLeaseDurationSeconds(int32(LeaseDuration/time.Second)).
			WithRenewTime(metav1.NewMicroTime(now))),
		client.FieldOwner(leaseFieldManager), client.ForceOwnership); err != nil {
		return err
	}
	l.renewed.Store(&now)
	return nil
}

// Advance raises the assessment sequence by one from the stored value,
// whoever wrote it: it goes on across leaders and processes. The write is
// conditional on the Lease as read, so of two that race each counts.
func (l *Lease) Advance(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, MaxResync)
	defer cancel()
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		lease := &coordinationv1.Lease{}
		if err := l.Reader.Get(ctx, client.ObjectKey{Namespace: l.Namespace, Name: l.Name}, lease); client.IgnoreNotFound(err) != nil {
			return err
		}
		obj := coordinationv1ac.Lease(l.Name, l.Namespace).
			WithAnnotations(map[string]string{runtimev1alpha1.AnnotationAssessmentSequence: strconv.FormatInt(Sequence(lease)+1, 10)})
		if lease.ResourceVersion != "" {
			obj.WithUID(lease.UID).WithResourceVersion(lease.ResourceVersion)
		}
		return l.Client.Apply(ctx, obj, client.FieldOwner(sequenceFieldManager), client.ForceOwnership)
	})
	if err != nil {
		return fmt.Errorf("advancing the assessment sequence of Lease %s/%s: %w", l.Namespace, l.Name, err)
	}
	return nil
}

// Sequence is lease's assessment sequence, 0 when it has none.
func Sequence(lease *coordinationv1.Lease) int64 {
	n, err := strconv.ParseInt(lease.Annotations[runtimev1alpha1.AnnotationAssessmentSequence], 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// holderIdentity names this replica as the provider Lease's holder: its pod
// (POD_NAME, from the downward API) when set, else its hostname, which is
// the pod's name too unless the pod sets another. The provider is named by
// the Lease itself.
func holderIdentity() string {
	if pod := os.Getenv("POD_NAME"); pod != "" {
		return pod
	}
	if host, err := os.Hostname(); err == nil {
		return host
	}
	return "unknown"
}
