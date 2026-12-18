// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package centralcell_test runs central's ectobase-apiserver under envtest
// for the cell-principal specs (cell-controllers spec §3.2–§3.5, §12).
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

func TestCentralCell(t *testing.T) {
	SetDefaultEventuallyTimeout(10 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)
	RegisterFailHandler(Fail)
	RunSpecs(t, "central cell-principal suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	central, centralCfg = testenv.Start(testenv.Scheme())
	Expect(central.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ectobase-cells"}})).To(Succeed())
})
