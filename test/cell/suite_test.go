// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cell_test is the standalone cell-apiserver suite: ectobase-apiserver
// --mode=cell on an etcd only (cell-apiserver spec §8.2).
package cell_test

import (
	"context"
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

func TestCell(t *testing.T) {
	SetDefaultEventuallyTimeout(10 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	RegisterFailHandler(Fail)
	RunSpecs(t, "cell-apiserver suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	cell = testenv.StartCell()
	// The suite runs no broker: the cell holds execution authority
	// throughout (M2).
	cell.GrantAuthority(context.Background())
	var err error
	// Unthrottled (client-go's default is 5 requests per second): the
	// latency specs measure the server, not the client's rate limiter.
	cfg := cell.AdminConfig()
	cfg.QPS = -1
	admin, err = client.New(cfg, client.Options{Scheme: testenv.CellScheme()})
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(testenv.CleanupCellBinaries)
