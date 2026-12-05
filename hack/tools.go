// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

//go:build tools
// +build tools

package hack

import (
	_ "k8s.io/code-generator"
	_ "sigs.k8s.io/controller-runtime/tools/setup-envtest"
)
