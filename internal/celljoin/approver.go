// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package celljoin

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"slices"
	"strings"

	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
)

// ConditionReason is the reason of the Approved or Denied condition that the
// Approver writes.
const ConditionReason = "EctobaseCell"

// Approver approves the requests of cells for their certificate for central, and
// denies whatever else a cell asks for. RBAC cannot look into a request. Everybody
// else's requests it leaves alone, and also those with a join token that names no
// cell (cell-join.sh --approve-by-hand): an administrator decides them.
type Approver struct {
	client.Client
	// APIReader reads the ComputeCell past the cache: a denial is final, and the
	// cache may not have a cell that was made a moment ago.
	APIReader client.Reader
}

// Reconcile answers one request.
func (r *Approver) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	csr := &certificatesv1.CertificateSigningRequest{}
	if err := r.Get(ctx, req.NamespacedName, csr); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !pending(csr) {
		return ctrl.Result{}, nil
	}
	cell, denied := requested(csr)
	if denied == nil {
		cc := &computev1alpha1.ComputeCell{}
		switch err := r.APIReader.Get(ctx, client.ObjectKey{Name: cell}, cc); {
		case apierrors.IsNotFound(err):
			denied = fmt.Errorf("central has no cell %s", cell)
		case err != nil:
			return ctrl.Result{}, fmt.Errorf("reading cell %s: %w", cell, err)
		default:
			denied = check(csr, cc)
		}
	}
	c := certificatesv1.CertificateSigningRequestCondition{Type: certificatesv1.CertificateApproved, Status: corev1.ConditionTrue,
		Reason: ConditionReason, Message: "the certificate of cell " + cell + " for central"}
	if denied != nil {
		c.Type, c.Message = certificatesv1.CertificateDenied, denied.Error()
	}
	csr.Status.Conditions = append(csr.Status.Conditions, c)
	if err := r.SubResource("approval").Update(ctx, csr); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ctrl.LoggerFrom(ctx).Info("answered a cell's request for its certificate", "answer", c.Type, "requester", csr.Spec.Username, "message", c.Message)
	return ctrl.Result{}, nil
}

// SetupWithManager registers the Approver.
func (r *Approver) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("cell-certificates").
		For(&certificatesv1.CertificateSigningRequest{}, builder.WithPredicates(predicate.NewPredicateFuncs(func(o client.Object) bool {
			csr, ok := o.(*certificatesv1.CertificateSigningRequest)
			return ok && pending(csr)
		}))).
		Complete(r)
}

// pending reports whether csr is the Approver's to answer, and not answered yet.
func pending(csr *certificatesv1.CertificateSigningRequest) bool {
	return csr.Spec.SignerName == certificatesv1.KubeAPIServerClientSignerName && len(csr.Status.Conditions) == 0 &&
		(strings.HasPrefix(csr.Spec.Username, computev1alpha1.CellUserPrefix) ||
			slices.ContainsFunc(csr.Spec.Groups, func(g string) bool { return strings.HasPrefix(g, computev1alpha1.CellJoinGroupPrefix) }))
}

// requested is the cell whose certificate csr asks for, or why it asks for none.
func requested(csr *certificatesv1.CertificateSigningRequest) (string, error) {
	req, err := parse(csr)
	if err != nil {
		return "", err
	}
	cell, ok := computev1alpha1.CellOfUser(req.Subject.CommonName)
	if !ok || cell == "" {
		return "", fmt.Errorf("a cell gets no certificate for %q", req.Subject.CommonName)
	}
	return cell, nil
}

// check returns why csr is not a request of cell cc for its own certificate, nil if it
// is one: made with that very certificate, or with a join token of the cell.
func check(csr *certificatesv1.CertificateSigningRequest, cc *computev1alpha1.ComputeCell) error {
	want := computev1alpha1.CellUserName(cc)
	req, err := parse(csr)
	if err != nil {
		return err
	}
	switch {
	case csr.Spec.Username != want && !slices.Contains(csr.Spec.Groups, computev1alpha1.CellJoinGroupPrefix+cc.Name):
		return fmt.Errorf("%s may not ask for the certificate of cell %s", csr.Spec.Username, cc.Name)
	case cc.Spec.Revoked:
		return fmt.Errorf("cell %s is revoked", cc.Name)
	case req.Subject.CommonName != want:
		return fmt.Errorf("the present name of cell %s is %s, not %s: join it again", cc.Name, want, req.Subject.CommonName)
	// Names has every attribute of the subject: the name, the group, nothing more.
	case len(req.Subject.Names) != 2 || !slices.Equal(req.Subject.Organization, []string{computev1alpha1.CellsGroup}):
		return fmt.Errorf("the subject is %s, not the name of the cell in the group %s alone", req.Subject, computev1alpha1.CellsGroup)
	// Further names (DNS, IP, URI, e-mail) are an extension too.
	case len(req.Extensions) != 0:
		return errors.New("the request has extensions or further names")
	}
	for _, u := range csr.Spec.Usages {
		if u != certificatesv1.UsageDigitalSignature && u != certificatesv1.UsageClientAuth {
			return fmt.Errorf("the usage %q is not one of a cell's certificate", u)
		}
	}
	return nil
}

func parse(csr *certificatesv1.CertificateSigningRequest) (*x509.CertificateRequest, error) {
	block, rest := pem.Decode(csr.Spec.Request)
	if block == nil || len(rest) != 0 {
		return nil, errors.New("the request is not one PEM block")
	}
	req, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return nil, err
	}
	return req, req.CheckSignature()
}
