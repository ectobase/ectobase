// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/internal/binding"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/pkg/computelet"
)

// authorization is what a VolumeAttachment's status says of its provider's
// permission for its hostBinding: the authorization, and the Authorized
// condition, nil before the first answer. The two are written together.
type authorization struct {
	granted   *runtimev1alpha1.VolumeAuthorization
	condition *metav1.Condition
}

// authorizationOf returns what va shows.
func authorizationOf(va *runtimev1alpha1.VolumeAttachment) authorization {
	return authorization{granted: va.Status.Authorization, condition: meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionAuthorized)}
}

// keptAuthorization is what a pass that gets no answer for va leaves: what
// va shows, but an authorization of another binding than the current one
// goes, with its condition.
func keptAuthorization(va *runtimev1alpha1.VolumeAttachment) authorization {
	a, b := authorizationOf(va), va.Status.HostBinding
	if a.granted != nil && (b == nil || a.granted.BindingRevision != b.Revision || a.granted.HostRef != b.HostRef) {
		return authorization{}
	}
	return a
}

func (a authorization) equal(b authorization) bool {
	return equality.Semantic.DeepEqual(a.granted, b.granted) && equality.Semantic.DeepEqual(a.condition, b.condition)
}

// authorized is va's Authorized condition with status, reason and message,
// stamped as Ready is (see stamp).
func authorized(va *runtimev1alpha1.VolumeAttachment, status metav1.ConditionStatus, reason, message string) *metav1.Condition {
	c := metav1.Condition{Type: runtimev1alpha1.ConditionAuthorized, Status: status, Reason: reason, Message: message}
	stamp(&c, meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionAuthorized), va.Generation, metav1.Now())
	return &c
}

// refusal is the authorization of a va whose current binding is refused for
// reason: none.
func refusal(va *runtimev1alpha1.VolumeAttachment, reason, message string) authorization {
	return authorization{condition: authorized(va, metav1.ConditionFalse, reason, bindingText(va.Status.HostBinding)+message)}
}

// bindingText starts the message of every refusal: which binding it is of.
func bindingText(b *runtimev1alpha1.HostBinding) string {
	return fmt.Sprintf("binding revision %d on host %s (%s): ", b.Revision, b.HostRef.Name, b.HostRef.UID)
}

// RefusalReason is the Authorized=False reason of a failed AuthorizeHost, ""
// when err is no answer to the request: it is retried with backoff, and
// changes nothing.
func RefusalReason(err error) string {
	switch eristatus.Reason(err) {
	case eristatus.ReasonHostNotAuthorized:
		return runtimev1alpha1.ReasonHostNotAuthorized
	case eristatus.ReasonStaleHostIncarnation:
		return runtimev1alpha1.ReasonStaleHostIncarnation
	case eristatus.ReasonProviderNotReady:
		return runtimev1alpha1.ReasonProviderNotReady
	case eristatus.ReasonIntegrityIncident:
		return runtimev1alpha1.ReasonIntegrityIncident
	case eristatus.ReasonStaleBindingRevision:
		return runtimev1alpha1.ReasonStaleBindingRevision
	case eristatus.ReasonBindingRevisionConflict:
		return runtimev1alpha1.ReasonBindingRevisionConflict
	case eristatus.ReasonPreviousBindingNotRevoked:
		return runtimev1alpha1.ReasonPreviousBindingNotRevoked
	case eristatus.ReasonReleaseRequired:
		return runtimev1alpha1.ReasonReleaseRequired
	case eristatus.ReasonReleaseUnsure:
		return runtimev1alpha1.ReasonReleaseUnsure
	case eristatus.ReasonGenerationEnded:
		return runtimev1alpha1.ReasonGenerationEnded
	}
	switch o := computelet.Classify(err); o {
	case computelet.Superseded, computelet.Conflict, computelet.Invalid:
		return o.Reason()
	default:
		return ""
	}
}

// refusedForGood reports whether va's current binding was refused for a
// reason no repetition of the request changes: only another binding does.
func refusedForGood(va *runtimev1alpha1.VolumeAttachment) bool {
	c := meta.FindStatusCondition(va.Status.Conditions, runtimev1alpha1.ConditionAuthorized)
	if c == nil || c.Status != metav1.ConditionFalse || !strings.HasPrefix(c.Message, bindingText(va.Status.HostBinding)) {
		return false
	}
	switch c.Reason {
	case runtimev1alpha1.ReasonStaleHostIncarnation, runtimev1alpha1.ReasonStaleBindingRevision, runtimev1alpha1.ReasonBindingRevisionConflict,
		runtimev1alpha1.ReasonGenerationEnded:
		return true
	default:
		return false
	}
}

// authorize asks the backend to permit va, just published, on the host its
// hostBinding names, and returns the authorization va is to show. Like
// Publish it is repeated on every pass: the same binding gets the same
// credential, a provider that restarted included, and a refusal is lifted
// once its cause is gone. Without a definitive answer va keeps what it
// shows for that binding, and the error is retried.
//
// In a cell the host has to hold the grant first, as only then it says that it
// let go. In central the binding is recorded no earlier (the broker's volumeBinding).
func (r *grantReconciler) authorize(ctx context.Context, va *runtimev1alpha1.VolumeAttachment) (authorization, error) {
	kept := keptAuthorization(va)
	if va.Status.HostBinding == nil || refusedForGood(va) {
		return kept, nil
	}
	if r.inCell && !binding.HeldFor(va, va.Status.HostBinding.HostRef) {
		return kept, nil // the label enqueues the grant
	}
	addresses, err := r.hostAddresses(ctx, va)
	switch {
	case apierrors.IsNotFound(err) && kept.granted != nil:
		// The permission stands: a report that went is no answer to it.
		return kept, nil
	case apierrors.IsNotFound(err):
		return refusal(va, runtimev1alpha1.ReasonProviderNotReady, "the pool has no report of the host yet"), nil
	case err != nil:
		return kept, err
	}
	req, err := AuthorizeHostRequest(va, addresses)
	if err != nil {
		return refusal(va, runtimev1alpha1.ReasonInvalid, err.Error()), nil
	}
	resp, err := eriCall(ctx, r.callTimeout, r.volumes.AuthorizeHost, req)
	if err != nil {
		if refused, ok := cellconn.RefusalOf(err); ok && r.inCell {
			return refusal(va, refused.Reason, err.Error()), nil
		}
		if reason := RefusalReason(err); reason != "" {
			return refusal(va, reason, err.Error()), nil
		}
		return kept, fmt.Errorf("authorizing the host: %w", err)
	}
	b := va.Status.HostBinding
	return authorization{
		granted: &runtimev1alpha1.VolumeAuthorization{BindingRevision: b.Revision, HostRef: b.HostRef, Credential: resp.GetCredential()},
		condition: authorized(va, metav1.ConditionTrue, runtimev1alpha1.ReasonAuthorized,
			fmt.Sprintf("the provider permits host %s (%s) at binding revision %d", b.HostRef.Name, b.HostRef.UID, b.Revision)),
	}, nil
}

// hostAddresses are the storage-network addresses of the host incarnation va
// is bound to, from the pool's report for it, or NotFound without one. A cell
// has no VolumePool: there the grant names the pool's UID.
func (r *grantReconciler) hostAddresses(ctx context.Context, va *runtimev1alpha1.VolumeAttachment) ([]string, error) {
	pool := &storagev1alpha1.VolumePool{}
	if ref := va.Spec.StorageProviderRef; r.inCell && ref != nil {
		pool.UID = ref.UID
	} else if err := r.Get(ctx, client.ObjectKey{Name: r.pool}, pool); err != nil {
		return nil, err
	}
	cell := va.Spec.CellRef
	if cell == nil {
		// Reports are named after the cell: there is none for this grant yet.
		return nil, apierrors.NewNotFound(runtimev1alpha1.Resource("hostproviderstatuses"), va.Status.HostBinding.HostRef.Name)
	}
	report := &runtimev1alpha1.HostProviderStatus{}
	name := runtimev1alpha1.HostProviderStatusName(cell.UID, va.Status.HostBinding.HostRef.UID, runtimev1alpha1.ProviderVolumePool, pool.UID)
	if err := r.Get(ctx, client.ObjectKey{Name: name}, report); err != nil {
		return nil, err
	}
	return report.Spec.Addresses, nil
}
