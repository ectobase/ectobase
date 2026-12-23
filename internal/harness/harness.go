// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package harness is what internal/testenv, internal/testnetwork and
// internal/teststorage need of Ginkgo, so that a program without a Ginkgo
// suite (the simulator, internal/sim) can use them too. Its names are
// Ginkgo's, and by default they are Ginkgo's functions: a suite notices no
// difference. A program calls Install first.
package harness

import (
	"io"

	"github.com/onsi/ginkgo/v2"

	"github.com/ectobase/ectobase/eri/fake"
)

// These are variables of Ginkgo's functions, not functions that call them:
// Ginkgo takes the caller's location from the call stack.
var (
	DeferCleanup            = ginkgo.DeferCleanup
	Fail                    = ginkgo.Fail
	GinkgoHelper            = ginkgo.GinkgoHelper
	GinkgoRecover           = ginkgo.GinkgoRecover
	GinkgoT                 = func() fake.TB { return ginkgo.GinkgoT() }
	GinkgoWriter  io.Writer = ginkgo.GinkgoWriter
)
