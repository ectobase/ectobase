// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"os"
	"strings"

	"github.com/onsi/gomega"
	certificatesv1 "k8s.io/api/certificates/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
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
// (centralcell.ClusterRoleRules) and binds it to their group, as the chart
// does: kube-apiserver then lets a cell principal's requests through to
// central, which isolates the cells. And it lets cells and join tokens ask for
// certificates. Idempotent.
func CellClusterRole(ctx context.Context, c client.Client) {
	for _, obj := range []client.Object{
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: CellClusterRoleName}, Rules: centralcell.ClusterRoleRules()},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: CellClusterRoleName},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: CellClusterRoleName},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.GroupKind, APIGroup: rbacv1.GroupName, Name: computev1alpha1.CellsGroup}}},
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

// AsCell returns a config of central for a cell's certificate with the name
// user (computev1alpha1.CellUserName): the administrator impersonates it, so
// central decides as for the certificate, without a signer
// (internal/celljoin's suite and the simulator have real ones).
func AsCell(user string) *rest.Config {
	cfg := rest.CopyConfig(CentralConfig())
	cfg.Impersonate = rest.ImpersonationConfig{UserName: user, Groups: []string{computev1alpha1.CellsGroup}}
	return cfg
}

// CellPrincipal is AsCell for the ComputeCell cell as it is now.
func CellPrincipal(ctx context.Context, cell string) *rest.Config {
	c, err := client.New(CentralConfig(), client.Options{Scheme: Scheme()})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	cc := &computev1alpha1.ComputeCell{}
	gomega.Expect(c.Get(ctx, client.ObjectKey{Name: cell}, cc)).To(gomega.Succeed())
	return AsCell(computev1alpha1.CellUserName(cc))
}

// PrincipalGroups are the groups kube-apiserver gives a cell principal.
var PrincipalGroups = []string{computev1alpha1.CellsGroup, "system:authenticated"}
