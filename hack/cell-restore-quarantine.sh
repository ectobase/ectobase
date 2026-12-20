#!/usr/bin/env bash
# Copyright ectobase contributors
# SPDX-License-Identifier: Apache-2.0
#
# hack/cell-restore-quarantine.sh REASON: step 1 of the mandatory restore
# procedure after any restore of a cell's etcd (cell allocation and fencing
# design §4.17; docs/operations.md, "Restoring a cell's etcd"). Run it with
# only the cell-apiserver up, before the cell scheduler, the cell controller
# manager, the broker and the computelets run again. It:
#
#   1. sets CellConfiguration spec.restore.phase=Establishing (the broker
#      then neither delivers nor reflects);
#   2. sets restorePending on every HostAllocation record, with an
#      InventoryPending quarantine under a fresh nonce where it has none;
#   3. creates a quarantined, restorePending record for every Host without
#      one;
#   4. lists Hosts and records again until every Host is covered;
#   5. sets spec.restore.phase=Established.
#
# Every step is idempotent and lowers no barrier: if it is interrupted, run
# it again. KUBECONFIG names the cell-apiserver and a cell admin's
# credentials.
#
# Environment:
#   CELL_SCHEDULER  the ectobase-cell-scheduler binary (default: from PATH)
set -euo pipefail

if [ $# -ne 1 ] || [ -z "$1" ]; then
	echo "usage: $0 REASON" >&2
	exit 2
fi
: "${KUBECONFIG:?KUBECONFIG must name the cell-apiserver and a cell admin}"
exec "${CELL_SCHEDULER:-ectobase-cell-scheduler}" restore-quarantine --cell-kubeconfig="$KUBECONFIG" --reason="$1"
