// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package alive_test runs core's programs while a server that they need is away. The
// kubelet restarts a program that does not say that it is alive: that must depend on
// nothing outside of the program, as a restart brings no server back.
package alive_test

import (
	"testing"
	"time"

	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var (
	central *testenv.Central
	cell    *testenv.Cell
)

func TestAlive(t *testing.T) {
	SetDefaultEventuallyTimeout(30 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	SetDefaultConsistentlyPollingInterval(250 * time.Millisecond)
	RegisterFailHandler(Fail)
	RunSpecs(t, "liveness suite")
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	central = testenv.StartCentral(testenv.Scheme())
	cell = testenv.StartCell()
})
