// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package progress_test

import (
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var (
	cell  *testenv.Cell
	admin client.Client
)

func TestProgress(t *testing.T) {
	SetDefaultEventuallyTimeout(20 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	RegisterFailHandler(Fail)
	RunSpecs(t, "progress suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	cell = testenv.StartCell()
	var err error
	admin, err = client.New(cell.AdminConfig(), client.Options{Scheme: testenv.CellScheme()})
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(testenv.CleanupCellBinaries)

// specWait bounds a wait given the spec's context, which Gomega's default
// timeout does not bound.
const specWait = 20 * time.Second
