// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package centralcell_test runs central's ectobase-apiserver under envtest
// for the specs of the cells' rights (cell-controllers spec §3.2–§3.5, §12):
// isolation through kube-apiserver, and central's fence on one replica and
// on two, the second started with fault hooks (the cellfaults build).
package centralcell_test

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var (
	central    client.Client
	centralCfg *rest.Config
)

// ns holds the suite's instances and grants.
const ns = "t"

func TestCentralCell(t *testing.T) {
	SetDefaultEventuallyTimeout(10 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	RegisterFailHandler(Fail)
	RunSpecs(t, "central cell-principal suite")
}

// The registration specs start cells.
var _ = AfterSuite(testenv.CleanupCellBinaries)

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	central, centralCfg = testenv.Start(testenv.Scheme(), testenv.WithCentralFaults())
	for _, n := range []string{"ectobase-cells", ns} {
		Expect(central.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: n}})).To(Succeed())
	}
	testenv.CellClusterRole(ctx, central)
})
