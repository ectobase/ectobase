// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cellprovider_test runs the volume and the network provider library
// against a central API server and two cells, each a real one, with fake
// backends (M5 contracts: delegation, a cell's grants and Fences, and what
// stays separate while an API server is unreachable).
package cellprovider_test

import (
	"context"
	"testing"
	"time"

	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var (
	ctx        = context.Background()
	central    client.Client
	centralCfg *rest.Config
	// siteA and siteB are two cells with hosts in ranges of their own.
	siteA, siteB *site
)

func TestCellProvider(t *testing.T) {
	SetDefaultEventuallyTimeout(40 * time.Second)
	SetDefaultEventuallyPollingInterval(50 * time.Millisecond)
	RegisterFailHandler(Fail)
	RunSpecs(t, "cell provider suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	central, centralCfg = testenv.Start(testenv.Scheme())
	siteA, siteB = newSite("a", "10.1."), newSite("b", "10.2.")
})

var _ = AfterSuite(testenv.CleanupCellBinaries)
