// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package apiservice holds central's APIServices, for the programs that
// install them without a source tree (internal/testenv).
package apiservice

import "embed"

// FS holds the APIService manifests.
//
//go:embed *.yaml
var FS embed.FS
