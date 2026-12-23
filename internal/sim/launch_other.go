//go:build !linux

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

// dieWithParent exists on Linux only: elsewhere the children of a killed
// simulator stay.
func dieWithParent() error { return nil }
