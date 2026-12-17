// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import "fmt"

// Live reports how many resources fake f still holds: machines, volumes,
// publications, stagings, attachments, commits and unwrapped keys. It is a
// test-only hook (this file compiles only under `go test`, so it adds no
// public API) for checking that the conformance suites clean up after
// themselves.
func Live(f any) int {
	switch f := f.(type) {
	case *MachineRuntime:
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.machines)
	case *VolumeRuntime:
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.volumes) + len(f.publications)
	case *VolumePlugin:
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.staged)
	case *NetworkPlugin:
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.attachments)
	case *NetworkRuntime:
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.commits) + len(f.preferred)
	case *KeyManagement:
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.unwraps)
	default:
		panic(fmt.Sprintf("fake.Live: unsupported fake %T", f))
	}
}
