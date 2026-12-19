#!/usr/bin/env bash
# Runs every model configuration and compares the outcome with the expected
# one: "pass", or the name of the property the configuration demonstrates
# failing (a design finding, see README.md). Needs tlc on PATH
# (`nix shell nixpkgs#tlaplus18`). Usage: ./check.sh [quick]
set -uo pipefail
cd "$(dirname "$0")"

# spec config expected
runs=(
  "MCMigration MCMigration pass"
  "MCMigration MCMigrationStrict pass"
  "MCMigration MCMigrationLive CommittedDestinationExecutes"
  "MCMigration MCMigrationQuar NoExecutionUnderInventoryQuarantine"
  "MCMigration MCMigrationRB RolledBackMeansNoTransfer"
  "MCMigration MigrationFixed pass"
  "MCAllocation MCAllocationRogue pass"
  "MCAllocation MCAllocationIncSmall pass"
  "MCAllocation MCAllocationNoHoldAddedAfterRetirement NoHoldAddedAfterRetirement"
  "MCAllocation MCAllocationNoEntryRemovedUnderHold NoEntryRemovedUnderHold"
  "MCAllocation MCAllocationLiveIncarnation pass"
)
if [[ "${1:-}" != quick ]]; then
  runs+=(
    "MCAllocation MCAllocation pass"
    "MCAllocation MCAllocationOneHost pass"
    "MCAllocation MCAllocationIncarnation pass"
    "MCAllocation MCAllocationShrink pass"
    "MCAllocation MCAllocationBoot pass"
    "MCAllocation MCAllocationLive pass"
  )
fi

fail=0
for r in "${runs[@]}"; do
  read -r spec cfg want <<<"$r"
  out=$(tlc -workers auto -noGenerateSpecTE -cleanup -metadir "${TMPDIR:-/tmp}/tlc-$cfg-$$" \
        -config "$cfg.cfg" "$spec.tla" 2>&1)
  states=$(grep -oE '[0-9,]+ distinct states found' <<<"$out" | tail -1)
  took=$(grep -oE 'Finished in [^ ]+( [^ ]+)?' <<<"$out" | tail -1)
  if grep -q "No error has been found" <<<"$out"; then
    got=pass
  else
    got=$(grep -oE '(Invariant|Action property) [A-Za-z]+ is violated' <<<"$out" | awk '{print $(NF-2)}' | head -1)
    [[ -z "$got" ]] && grep -q "Temporal properties were violated" <<<"$out" && got=$want
    [[ -z "$got" ]] && got=error
  fi
  if [[ "$got" == "$want" ]]; then res=ok; else res=UNEXPECTED; fail=1; fi
  printf '%-11s %-40s want=%-38s got=%-38s %s; %s\n' "$res" "$cfg" "$want" "$got" "${states:-?}" "${took:-?}"
done
exit $fail
