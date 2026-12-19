// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package broker

import "github.com/ectobase/ectobase/internal/cellserver/policy"

// LeaderElectionID is the name of the broker's leader-election Lease, in
// the cell's election namespace (election.Lock).
const LeaderElectionID = policy.LeaseBroker
