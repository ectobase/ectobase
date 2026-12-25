// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"os"
	"strings"

	"github.com/onsi/gomega"
	authenticationv1 "k8s.io/api/authentication/v1"
	certificatesv1 "k8s.io/api/certificates/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/internal/centralcell"
	ginkgo "github.com/ectobase/ectobase/internal/harness"
)

// CentralOption configures Start.
type CentralOption func()

// WithCentralFaults builds central (and the replicas CentralReplica starts)
// as the cellfaults variant, whose fault hooks a replica takes from its
// environment (ECTOBASE_CENTRAL_*): GOFLAGS=-tags=cellfaults stays set in
// the suite's process until it ends. Without fault variables the variant
// behaves as the production build.
func WithCentralFaults() CentralOption {
	return func() {
		prev, had := os.LookupEnv("GOFLAGS")
		gomega.Expect(os.Setenv("GOFLAGS", strings.TrimSpace(prev+" -tags=cellfaults"))).To(gomega.Succeed())
		ginkgo.DeferCleanup(func() {
			if had {
				_ = os.Setenv("GOFLAGS", prev)
			} else {
				_ = os.Unsetenv("GOFLAGS")
			}
		})
	}
}

// CentralEtcdURL is the URL of the etcd central and its replicas share.
func CentralEtcdURL() string {
	gomega.Expect(centralEnv).NotTo(gomega.BeNil(), "testenv.Start has not run")
	return centralEnv.EtcdURL()
}

// CellClusterRoleName is the cells' shared ClusterRole in the suites.
const CellClusterRoleName = "ectobase-cell"

// cellCertificates is the ClusterRole with which cells and join tokens ask for
// certificates.
const cellCertificates = "ectobase-cell-certificates"

// CellClusterRole creates the cells' shared ClusterRole
// (centralcell.ClusterRoleRules) and binds it to every ServiceAccount of
// the cells' namespace (the group system:serviceaccounts:ectobase-cells),
// as the chart does: kube-apiserver then lets a cell principal's requests
// through to central, which isolates the cells. Idempotent.
func CellClusterRole(ctx context.Context, c client.Client) {
	for _, obj := range []client.Object{
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: CellClusterRoleName}, Rules: centralcell.ClusterRoleRules()},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: CellClusterRoleName},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: CellClusterRoleName},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: centralcell.PrincipalGroup}}},
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: cellCertificates}, Rules: []rbacv1.PolicyRule{{APIGroups: []string{certificatesv1.GroupName},
			Resources: []string{"certificatesigningrequests"}, Verbs: []string{"create", "get", "list", "watch"}}}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: cellCertificates},
			RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: cellCertificates},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: computev1alpha1.CellsGroup},
				{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: computev1alpha1.CellJoinersGroup}}},
	} {
		if err := c.Create(ctx, obj); err != nil && !apierrors.IsAlreadyExists(err) {
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		}
	}
}

// CellPrincipal returns a config that authenticates to central's
// kube-apiserver as cell's principal (a TokenRequest token of the
// ServiceAccount ectobase-cells/<cell>, created if missing), and the
// ServiceAccount's UID. The cells' namespace must exist.
func CellPrincipal(ctx context.Context, cell string) (*rest.Config, types.UID) {
	cs := kubernetes.NewForConfigOrDie(CentralConfig())
	sa, err := cs.CoreV1().ServiceAccounts(computev1alpha1.CellNamespace).Get(ctx, cell, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		sa, err = cs.CoreV1().ServiceAccounts(computev1alpha1.CellNamespace).Create(ctx,
			&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: cell}}, metav1.CreateOptions{})
	}
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	tr, err := cs.CoreV1().ServiceAccounts(computev1alpha1.CellNamespace).CreateToken(ctx, cell,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: ptr.To[int64](3600)}}, metav1.CreateOptions{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	cfg := rest.AnonymousClientConfig(CentralConfig())
	cfg.BearerToken = tr.Status.Token
	return cfg, sa.UID
}

// PrincipalGroups are the groups kube-apiserver gives a cell principal.
var PrincipalGroups = []string{"system:serviceaccounts", centralcell.PrincipalGroup, "system:authenticated"}
