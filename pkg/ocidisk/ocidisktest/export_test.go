// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ocidisktest

// Pid is that of the shell around the registry, which ends after it; Dir its storage.
func (r *Registry) Pid() int    { return r.cmd.Process.Pid }
func (r *Registry) Dir() string { return r.dir }
