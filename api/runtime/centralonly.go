// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

// CentralOnlyKinds are the runtime.ectobase.dev kinds that only central
// serves (--groups=all): a pool cluster (--groups=runtime) serves the rest of
// the group. A Fence is central only: the lifecycle controller and the
// enforcers work against central, and the broker never copies it. The
// apiserver registers the runtime group from this list, and tests derive
// what a pool cluster serves from it.
var CentralOnlyKinds = []string{"Fence"}
