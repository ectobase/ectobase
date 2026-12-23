#!/usr/bin/env bash
# Runs model configurations and compares each outcome with the expected one:
# "pass", or the name of the property the configuration demonstrates failing
# (a design finding or a counterexample scenario, see README.md). Needs tlc on
# PATH (the dev shell: `nix develop`).
#
#   ./check.sh            the full set (nightly, before a cutover)
#   ./check.sh quick      the quick set (PRs that touch a modelled protocol)
#   ./check.sh mutations  the mutation checks (a change to a safety mechanism):
#                         each drops one check and must make its property fail
set -uo pipefail
cd "$(dirname "$0")"
mode=${1:-full}

# TLC's memory, explicit so that a run fits a memory cap (CI, a systemd
# scope): the Java heap, plus the off-heap fingerprint set, which defaults to
# the heap's size. TLC_HEAP and TLC_OFFHEAP override them.
export JDK_JAVA_OPTIONS="${JDK_JAVA_OPTIONS:-} -Xmx${TLC_HEAP:-3g} -XX:MaxDirectMemorySize=${TLC_OFFHEAP:-2g}"

# spec config expected
quick=(
  "MCMigration MCMigration pass"
  "MCMigration MCMigrationStrict pass"
  "MCMigration MCMigrationLive CommittedDestinationExecutes"
  "MCMigration MCMigrationQuar StartsOnlyViaIssuedPromote"
  "MCMigration MCMigrationRB pass"
  "MCMigration MCMigrationRBPreFix NoTransferAfterRollback"
  "MCMigration MigrationFixed pass"
  "MCMigration MigrationFixedStrict pass"
  "MCMigration ScnCancelRespLost ScnCancelRespLost"
  "MCMigration ScnCancelRespLostFixed pass"
  "MCMigration ScnRestartAfterCancel ScnRestartAfterCancel"
  "MCMigration ScnRestartAfterCancelFixed pass"
  "MCMigration ScnLateOldRequest ScnLateOldRequest"
  "MCMigration ScnPromoteWindow ScnPromoteWindow"
  "MCMigration ScnPromoteWindowFixed pass"
  "MCMigration ScnPromoteWindowEnvelope pass"
  "MCMigration ScnResumeRespLost ScnResumeRespLost"
  "MCMigration ScnResumeRespLostFixed pass"
  "MCMigration ScnUidReplaced ScnUidReplaced"
  "MCMigration ScnUidReplacedFixed pass"
  "MCMigration ScnUidReplacedEnvelope pass"
  "MCMigration ScnDeathBeforeCommit ScnDeathBeforeCommit"
  "MCMigration ScnDeathBeforeCommitFixed pass"
  "MCMigration ScnDeathBeforePromote ScnDeathBeforePromote"
  "MCMigration ScnDeathBeforePromoteFixed pass"
  "MCMigration ScnDeathAfterResume ScnDeathAfterResume"
  "MCMigration ScnDeathAfterResumeFixed pass"
  "MCWriterHandoff WriterHandoff pass"
  "MCWriterHandoff WriterHandoffTwoVolumes pass"
  "MCWriterHandoff WriterHandoffOob pass"
  "MCWriterHandoff WriterHandoffOobBreach WriterAuthority"
  "MCWriterHandoff WriterHandoffExpiry WriterAuthority"
  "MCWriterHandoff WriterHandoffRenew WriterAuthority"
  "MCAllocation MCAllocationRogue pass"
  "MCAllocation MCAllocationIncSmall pass"
  "MCAllocation MCAllocationNoHoldAddedAfterRetirement NoHoldAddedAfterRetirement"
  "MCAllocation MCAllocationNoEntryRemovedUnderHold NoEntryRemovedUnderHold"
  "MCAllocation MCAllocationLiveIncarnation pass"
  "MCHostLost HostLost pass"
  "MCHostLost HostLostSkew pass"
  "JournalResolution MCJournalResolution pass"
  "JournalResolution MCJournalResolutionNoPromise pass"
  "MCDelegation Delegation pass"
  "MCDelegation DelegationCell pass"
  "MCDelegation DelegationVolume pass"
  "MCDelegation DelegationVolumeTwo pass"
  "MCDelegation DelegationCellForgets OneHolder"
  "MCDelegation DelegationCellForgetsLive pass"
  "MCDelegation DelegationCentralForgets pass"
  "MCDelegation DelegationCentralForgetsVolume ReplacementAfterRevocation"
  "MCDelegation DelegationReturns pass"
  "MCDelegation DelegationRogue pass"
  "MCDelegation DelegationRestoreSmall pass"
  "MCDelegation DelegationLocalLive pass"
  "MCDelegation DelegationRevokeLive pass"
  "MCDelegation DelegationUnfenceKeepsOnly pass"
  "MCDelegation DelegationFenceRecordsOnly pass"
  "MCDelegation DelegationAsWritten RevokedNoAccess"
  "MCDelegation DelegationAsWrittenRestore OneHolder"
  "MCDelegation DelegationReissue IssuedDisjoint"
  "MCDelegation DelegationReachLocal NeverMovedWithoutCentral"
  "MCDelegation DelegationReachRevoke NeverCrashedHalfRevoked"
  "MCDelegation DelegationReachReplace NeverReplacementRuns"
  "MCDelegation DelegationReachRestore NeverRecoveredFromRestore"
  "MCDelegation DelegationReachVolume NeverMovedWithVolume"
  "CellAnswers CellAnswers pass"
  "CellAnswers CellAnswersEarly DoneIsExcluded"
  "CellAnswers CellAnswersNotDelegated DoneIsExcluded"
  "SubjectRecord SubjectRecordCentral pass"
  "SubjectRecord SubjectRecordCell pass"
  "SubjectRecord SubjectRecordCentralLive pass"
  "SubjectRecord SubjectRecordCellLive pass"
  "SubjectRecord SubjectRecordNoSweep OrphanGoes"
  "SubjectRecord SubjectRecordFrozenEntry RecordEmpties"
)
full=(
  "MCMigration MigrationFixedPaused pass"
  "MCMigration MigrationFixedTwo pass"
  "MCMigration ScnLateOldRequestFixed pass"
  "MCAllocation MCAllocation pass"
  "MCAllocation MCAllocationOneHost pass"
  "MCAllocation MCAllocationIncarnation pass"
  "MCAllocation MCAllocationShrink pass"
  "MCAllocation MCAllocationBoot pass"
  "MCAllocation MCAllocationLive pass"
  "MCDelegation DelegationOffsets pass"
  "MCDelegation DelegationLateWrite pass"
  "MCDelegation DelegationVolumeRecordOnly pass"
  "MCDelegation DelegationCellForgetsFixed pass"
  "MCDelegation DelegationCellForgetsLiveHosts pass"
  "MCDelegation DelegationRestore pass"
  "MCDelegation DelegationRogueRestore pass"
  "MCDelegation DelegationThree pass"
)
# spec config expected mutation: the configuration is run with
# Mutation = <mutation>. Temporal (liveness) failures are reported as the
# expected name, because TLC does not name the violated temporal property.
mutations=(
  "MCAllocation MCAllocationRogue NoPrematureRelease removeIgnoresRv"
  "MCAllocation MCAllocationRogue NoPrematureRelease bindIgnoresEntry"
  "MCAllocation MCAllocationRogue CapacityHolds reserveIgnoresCapacity"
  "MCAllocation MCAllocationIncSmall StrictNoUnaccountedExecution clearIgnoresUnresolved"
  "MCAllocation MCAllocationIncSmall StrictNoUnaccountedExecution noQuiescence"
  "MCAllocation MCAllocationIncSmall StrictNoUnaccountedExecution createUnquarantined"
  "MCMigration MigrationFixed StartsOnlyViaIssuedPromote powerOnBypasses"
  "MCMigration MigrationFixed StartsOnlyViaIssuedPromote relayFallback"
  "MCMigration MigrationFixed IssuesOnlyWithPermission gateIgnoresQuarantine"
  "MCMigration MigrationFixedPaused StartsOnlyViaIssuedPromote restartResumes"
  "MCMigration ScnDeathBeforePromoteFixed PromotedOnlyIfResumed absentIsSuccess"
  "MCMigration ScnDeathAfterResumeFixed CommittedDestinationExecutes resumeNotIdempotent"
  "MCMigration ScnCancelRespLostFixed NoTransferAfterRollback noTombstone"
  "MCMigration ScnRestartAfterCancelFixed ScnRestartAfterCancel cancelNotPersisted"
  "MCWriterHandoff WriterHandoff WriterAuthority stageReadWrite"
  "MCWriterHandoff WriterHandoff OnlyAuthorizedWriter skipVerify"
  "MCWriterHandoff WriterHandoff OnlyAuthorizedWriter noRevoke"
  "MCWriterHandoff WriterHandoff OnlyAuthorizedWriter incarnationIsEvidence"
  "MCWriterHandoff WriterHandoff ExecutionAuthorized hostWideBlocklist"
  "MCWriterHandoff WriterHandoffTwoVolumes ExecutionAuthorized partialResume"
  "MCHostLost HostLostSkew LostSerialized lostWithoutMarker"
  "MCHostLost HostLostSkew LostSerialized renewMarked"
  "MCHostLost HostLost DeadHostDeclaredLost restartRemarks"
  "JournalResolution MCJournalResolutionNoPromise NoUnaccountedDevice resolveWithoutGuarantee"
  "JournalResolution MCJournalResolutionNoPromise NoUnaccountedDevice releaseWithoutGuarantee"
  "JournalResolution MCJournalResolution NoUnaccountedDevice noTombstone"
  "JournalResolution MCJournalResolution NoActivationWithoutAllocation exceptionIgnoresAllocation"
  "JournalResolution MCJournalResolution NoBypassWithForeign exceptionIgnoresForeign"
  "JournalResolution MCJournalResolution ReasonsLeaveOnFreshEvidence dropIgnoresNonce"
  "JournalResolution MCJournalResolution ReasonsLeaveOnFreshEvidence dropAll"
  "MCDelegation Delegation RevokedNoAccess unfenceLowers"
  "MCDelegation Delegation RevokedNoAccess neverRecorded"
  "MCDelegation Delegation IssuedDisjoint nextEpochIgnoresRange"
  "MCDelegation Delegation StartNeedsAll startBeforeAll"
  "MCDelegation Delegation ReplacementAfterRevocation replaceBeforeAll"
  "MCDelegation Delegation ReplacementAfterRevocation fenceOnlyAcked"
  "MCDelegation Delegation RevokedNoAccess releaseNoWatermark"
  "MCDelegation Delegation RevokedNoAccess delayedDelegate"
  "MCDelegation Delegation RevokedNoAccess recordCollected"
  "MCDelegation Delegation RevokedNoAccess notFoundIsDone"
  "MCDelegation Delegation PastIsFenced localMoveBeforeAll"
  "MCDelegation DelegationLateWrite CellEpochRises lateWriteUnconditional"
  "MCDelegation DelegationLateWrite RevokingNeverReopens lateActivate"
  "MCDelegation DelegationLocalLive LocalRecoveryCompletes machineEpochForVolume"
  "MCDelegation DelegationRestoreSmall HolderIsDelegate fenceBelowEnd"
  "MCDelegation DelegationRestoreSmall AcceptedDisjoint secondDelegate"
  "MCDelegation DelegationRestoreSmall ActiveAlone delegateBesideHolder"
  "MCDelegation DelegationRestoreSmall ActiveAlone centralPastDelegation"
  "MCDelegation DelegationRestoreSmall HolderIsDelegate releaseIgnoresIdentity"
  "MCDelegation DelegationRogueRestore RevokedNoAccess releaseAnswersBlindly"
  "MCDelegation DelegationRogue HolderIsDelegate noRecordAccepted"
  "MCDelegation DelegationRogue HolderIsDelegate cellIgnored"
  "MCDelegation DelegationRogue HolderIsDelegate rangeIgnored"
  "MCDelegation DelegationVolume PastIsFenced noFreeze"
  "MCDelegation DelegationVolume PastIsFenced grantBeforeRecord"
  "MCDelegation DelegationVolume PastIsFenced addAfterFreeze"
  "MCDelegation DelegationVolume PastIsFenced unrecordBeforeRelease"
  "MCDelegation DelegationVolume PastIsFenced fenceOwnGrants"
  "MCDelegation DelegationVolume PastIsFenced fenceBaseGrants"
  "MCDelegation DelegationVolumeRecordOnly OneHolder fenceOwnGrants"
  "MCDelegation DelegationVolumeRecordOnly OneHolder fenceBaseGrants"
  "MCDelegation DelegationCellForgetsLive RestoredCellRecovers inUseIgnored"
  "MCDelegation DelegationVolumeTwo ReplacementAfterRevocation addUnrecorded"
  "MCDelegation DelegationVolumeTwo ReplacementAfterRevocation addAfterRevoking"
  "MCDelegation DelegationVolumeTwo ReplacementAfterRevocation unrecordBeforeCentralRelease"
  "CellAnswers CellAnswers NewerRangeStands releaseEndsNewerRange"
  "CellAnswers CellAnswers AnswerEndsIt oldRangeIsStale"
  "SubjectRecord SubjectRecordCentral HolderRecorded noTombstone"
  "SubjectRecord SubjectRecordCentral HolderRecorded dropWhenAbsent"
  "SubjectRecord SubjectRecordCentral HolderRecorded dropByName"
  "SubjectRecord SubjectRecordCentral HolderRecorded finalizerLate"
  "SubjectRecord SubjectRecordCentral HolderRecorded dropUnconditional"
  "SubjectRecord SubjectRecordCell HolderRecorded noTombstone"
  "SubjectRecord SubjectRecordCell HolderRecorded dropWhenAbsent"
  "SubjectRecord SubjectRecordCell HolderRecorded dropByName"
  "SubjectRecord SubjectRecordCell HolderRecorded finalizerLate"
  "SubjectRecord SubjectRecordCell HolderRecorded dropUnconditional"
  "SubjectRecord SubjectRecordCell HolderRecorded brokerOverwrites"
)

case $mode in
  quick) runs=("${quick[@]}") ;;
  full) runs=("${quick[@]}" "${full[@]}") ;;
  mutations) runs=("${mutations[@]}") ;;
  *) echo "usage: $0 [quick|full|mutations]" >&2; exit 2 ;;
esac

fail=0
start=$SECONDS
for r in "${runs[@]}"; do
  read -r spec cfg want mut <<<"$r"
  name=$cfg
  if [[ -n "${mut:-}" ]]; then
    name="$cfg/$mut"
    sed "s/Mutation = \"none\"/Mutation = \"$mut\"/" "$cfg.cfg" > "Mut_$cfg.cfg"
    cfg="Mut_$cfg"
  fi
  out=$(tlc -workers auto -noGenerateSpecTE -cleanup -metadir "${TMPDIR:-/tmp}/tlc-$cfg-$$" \
        -config "$cfg.cfg" "$spec.tla" 2>&1)
  [[ -n "${mut:-}" ]] && rm -f "$cfg.cfg"
  states=$(grep -oE '[0-9,]+ distinct states found' <<<"$out" | tail -1)
  took=$(grep -oE 'Finished in ([0-9]+min )?[0-9]+s' <<<"$out" | tail -1)
  if grep -q "No error has been found" <<<"$out"; then
    got=pass
  else
    got=$(grep -oE '(Invariant|Action property) [A-Za-z]+ is violated' <<<"$out" | awk '{print $(NF-2)}' | head -1)
    [[ -z "$got" ]] && grep -q "Temporal properties were violated" <<<"$out" && got=$want
    [[ -z "$got" ]] && got=error
  fi
  if [[ "$got" == "$want" ]]; then res=ok; else res=UNEXPECTED; fail=1; fi
  printf '%-11s %-46s want=%-30s got=%-30s %s; %s\n' "$res" "$name" "$want" "$got" "${states:-?}" "${took:-?}"
  [[ "$got" == error ]] && grep -iE 'error|exception' <<<"$out" | head -5
done
printf "%s: %d configurations in %dm%02ds\n" "$mode" "${#runs[@]}" $(( (SECONDS - start) / 60 )) $(( (SECONDS - start) % 60 ))
exit $fail
