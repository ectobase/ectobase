// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package golden holds the rendered chart of central, for the simulator, which takes the
// providers' rights from it without a source tree.
package golden

import _ "embed"

// Central is what the chart installs at central with its default values.
//
//go:embed ectobase-central.golden.yaml
var Central []byte
