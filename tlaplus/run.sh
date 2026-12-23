#!/usr/bin/env bash
# Run TLC on every config and compare with the expected outcome.
#   ./run.sh                 # all configs
#   ./run.sh fixed bug_gen   # selected configs
set -uo pipefail
cd "$(dirname "$0")" || exit 2
JAR="${TLA2TOOLS_JAR:-tools/tla2tools.jar}"
if [[ ! -f "$JAR" ]]; then
  echo "tla2tools.jar not found at $JAR" >&2
  echo "Download it from https://github.com/tlaplus/tlaplus/releases into tools/," >&2
  echo "or set TLA2TOOLS_JAR=/path/to/tla2tools.jar." >&2
  exit 2
fi
# config -> expected result (pass | fail)
declare -A EXPECT=(
  [current]=pass [current_harm]=pass [bug_record]=fail [bug_record_harm]=fail [fixed]=pass [fixed_2pages]=pass
  [bug_stale]=fail [bug_gen]=fail [bug_forget]=fail [bug_nowait]=fail
  [s3wal_design]=pass [s3wal_design_nofsync]=pass [s3wal_design_w3]=pass
  [s3wal_bug_noncontig]=fail [s3wal_bug_same_epoch]=fail [s3wal_bug_noseal]=fail
  [s3wal_bug_trust412]=fail [s3wal_bug_reuse]=fail [s3wal_bug_ckpt]=fail [s3wal_bug_chase]=fail
  [s3wal_bug_t2race]=fail [s3wal_bug_sealgc]=fail [s3wal_bug_tail]=fail
  [barrier_version]=fail [barrier_version_heap]=pass [barrier_version_gc]=fail [barrier_tree]=pass
  [barrier_tree_late]=fail [barrier_snapshot]=pass [barrier_buffered]=pass
  [objgc_design]=pass [objgc_bug_timebased]=fail [objgc_bug_tail]=fail [objgc_bug_late_seal]=fail
  [objgc_bug_dedupe]=fail [objgc_bug_settle_early]=fail
  [gcreg_design]=pass [gcreg_bug_norecord]=fail [gcreg_bug_stalemark]=fail
  [branchgc_design]=pass [branchgc_bug_ownerroots]=fail [branchgc_bug_stalemark]=fail [branchgc_bug_noverify]=fail
  [handover_design]=pass [handover_bug_norootrev]=fail [handover_bug_laterev]=fail [handover_bug_breakbeforemake]=fail
  [cutover_design]=pass [cutover_bug_noreservation]=fail [cutover_bug_cancelafterclose]=fail
  [evict_design]=pass [evict_design_evictearly]=pass [evict_bug_resetearly]=fail [evict_bug_omitevicted]=fail [evict_bug_trustlocal]=fail [evict_bug_nogate]=fail [evict_bug_ckptpending]=fail
  [brtxn_design]=pass [brtxn_bug_txnfrombase]=fail [brtxn_bug_exactforparent]=fail
  [manifestgc_design]=pass [manifestgc_bug_headfirst]=fail [manifestgc_bug_sibling]=fail
  [mvccgc_design]=pass [mvccgc_bug_empty_snap]=fail [mvccgc_bug_undurable]=fail
  [oolgc_design]=pass [oolgc_bug_pre_scan_only]=fail [oolgc_bug_no_cutoff_epoch]=fail [oolgc_bug_unlink_before_ckpt]=fail [oolgc_bug_ignore_pins]=fail
  [walv9_design]=pass [walv9_bug_no_seal]=fail [walv9_bug_seal_mismatch]=fail [walv9_bug_recycle_early]=fail
  [hashbuild_design_success]=pass [hashbuild_bug_worker_error]=fail
  [hashbuild_bug_publish_failed]=fail [hashbuild_bug_probe_build]=fail
  [hashbuild_design]=pass [hashbuild_bug_early_done]=fail [hashbuild_bug_failed_worker]=fail
  [hashbuild_bug_lost_spill]=fail [hashbuild_bug_cancel]=fail [hashbuild_bug_early_publish]=fail
  [hashbuild_bug_duplicate]=fail [hashbuild_bug_early_read]=fail [hashbuild_bug_stale]=fail
  [flock_design]=pass [flock_bug_no_attempt_fence]=fail [flock_bug_stale_topology]=fail [flock_bug_partial_ack]=fail
  [jittierup_design]=pass [jittierup_bug_publish_before_handle]=fail [jittierup_bug_duplicate_submit]=fail
  [jittierup_bug_reenter_before_clear]=fail [jittierup_bug_stale_failure_latch]=fail [jittierup_bug_shutdown_race]=fail
)
# Each negative must violate the specified invariant or temporal property.
declare -A EXPECT_INV=(
  [bug_stale]=LiveStateCorrect [bug_nowait]=WalBeforeData
  [hashbuild_bug_worker_error]=FinalRead [hashbuild_bug_publish_failed]=NoFailedPublication [hashbuild_bug_probe_build]=ReadyBeforeProbe
  [bug_record]=WalBeforeData [bug_record_harm]=CommittedStateCorrect
  [bug_gen]=EvictedPageReadable [bug_forget]=CommittedStateCorrect
  [s3wal_bug_noncontig]=DurableIsOfficial [s3wal_bug_same_epoch]=ActiveWriterAgrees
  [s3wal_bug_noseal]=HistoryMonotone [s3wal_bug_trust412]=DurableIsOfficial
  [s3wal_bug_reuse]=RestoredIsOfficial [s3wal_bug_ckpt]=CkptConsistent
  [s3wal_bug_chase]=ActiveEpochUnsealed [s3wal_bug_t2race]=ActiveEpochUnsealed
  [s3wal_bug_sealgc]=NoLostAck [s3wal_bug_tail]=RestoredIsOfficial
  [barrier_version]=ObservedDurable [barrier_version_gc]=ObservedDurable
  [barrier_tree_late]=ObservedDurable
  [objgc_bug_timebased]=RefsResolve [objgc_bug_tail]=RefsResolve [objgc_bug_late_seal]=RefsResolve
  [objgc_bug_dedupe]=RefsResolve [objgc_bug_settle_early]=RefsResolve
  [gcreg_bug_norecord]=HeldExists [gcreg_bug_stalemark]=HeldExists
  [branchgc_bug_ownerroots]=OpenResolves [branchgc_bug_stalemark]=OpenResolves [branchgc_bug_noverify]=OpenResolves
  [handover_bug_norootrev]=ChildSafe [handover_bug_laterev]=ChildSafe [handover_bug_breakbeforemake]=ChildSafe
  [cutover_bug_noreservation]=ClosesExpected [cutover_bug_cancelafterclose]=QuiescentOpen
  [evict_bug_resetearly]=MemCorrect [evict_bug_omitevicted]=CkptCorrect [evict_bug_trustlocal]=MemCorrect [evict_bug_nogate]=MemCorrect [evict_bug_ckptpending]=CkptCorrect
  [brtxn_bug_txnfrombase]=ChildCorrect [brtxn_bug_exactforparent]=ParentCorrect
  [manifestgc_bug_headfirst]=HeadResolves [manifestgc_bug_sibling]=PublishedChain
  [mvccgc_bug_empty_snap]=SnapshotConsistent [mvccgc_bug_undurable]=UndurableChainRetained
  [oolgc_bug_pre_scan_only]=LiveBlobsExist [oolgc_bug_no_cutoff_epoch]=LiveBlobsExist [oolgc_bug_unlink_before_ckpt]=CkptBlobsExist [oolgc_bug_ignore_pins]=PinnedSegsExist
  [walv9_bug_no_seal]=CommittedBlobsIntact [walv9_bug_seal_mismatch]=CommittedBlobsIntact [walv9_bug_recycle_early]=CommittedBlobsIntact
  [hashbuild_bug_early_done]=DoneAfterSuccess [hashbuild_bug_failed_worker]=DoneAfterSuccess [hashbuild_bug_lost_spill]=CompleteImage
  [hashbuild_bug_cancel]=NoFailedPublication [hashbuild_bug_early_publish]=FinalizedBeforeReady [hashbuild_bug_duplicate]=PublishedOnce
  [hashbuild_bug_early_read]=ReadyBeforeProbe [hashbuild_bug_stale]=SameGeneration
  [flock_bug_no_attempt_fence]=NoAttemptContamination [flock_bug_stale_topology]=TopologyReadyBeforeQuery [flock_bug_partial_ack]=ShuffleConservation
  [jittierup_bug_publish_before_handle]=HandleBeforeFn [jittierup_bug_duplicate_submit]=SingleFlightQueue
  [jittierup_bug_reenter_before_clear]=InFlightCoversWork [jittierup_bug_stale_failure_latch]=NoStaleFailureLatch
  [jittierup_bug_shutdown_race]=QuiescentShutdown
)
# config name prefix -> module
module_for() {
  case "$1" in
    s3wal_*) echo S3Wal.tla ;;
    barrier_*) echo ReplyBarrier.tla ;;
    objgc_*) echo ObjectGc.tla ;;
    gcreg_*) echo GcRegistry.tla ;;
    branchgc_*) echo BranchGc.tla ;;
    handover_*) echo GcHandover.tla ;;
    cutover_*) echo RestoreCutover.tla ;;
    evict_*) echo PageEvict.tla ;;
    brtxn_*) echo BranchTxn.tla ;;
    manifestgc_*) echo ManifestGc.tla ;;
    mvccgc_*) echo MvccGc.tla ;;
    oolgc_*) echo OolBlobGc.tla ;;
    walv9_*) echo WalV9.tla ;;
    hashbuild_*) echo LambHashBuild.tla ;;
    flock_*) echo FlockExchange.tla ;;
    jittierup_*) echo JitAsyncTierUp.tla ;;
    *) echo TxSpill.tla ;;
  esac
}
ORDER=(current current_harm bug_record bug_record_harm fixed bug_stale bug_gen bug_forget bug_nowait fixed_2pages
  s3wal_design s3wal_design_nofsync s3wal_design_w3
  s3wal_bug_noncontig s3wal_bug_same_epoch s3wal_bug_noseal s3wal_bug_trust412 s3wal_bug_reuse
  s3wal_bug_ckpt s3wal_bug_chase s3wal_bug_t2race s3wal_bug_sealgc s3wal_bug_tail
  barrier_version barrier_version_heap barrier_version_gc barrier_tree barrier_tree_late
  barrier_snapshot barrier_buffered
  objgc_design objgc_bug_timebased objgc_bug_tail objgc_bug_late_seal objgc_bug_dedupe objgc_bug_settle_early
  gcreg_design gcreg_bug_norecord gcreg_bug_stalemark
  branchgc_design branchgc_bug_ownerroots branchgc_bug_stalemark branchgc_bug_noverify
  handover_design handover_bug_norootrev handover_bug_laterev handover_bug_breakbeforemake
  cutover_design cutover_bug_noreservation cutover_bug_cancelafterclose
  evict_design evict_design_evictearly evict_bug_resetearly evict_bug_omitevicted evict_bug_trustlocal evict_bug_nogate evict_bug_ckptpending
  brtxn_design brtxn_bug_txnfrombase brtxn_bug_exactforparent
  manifestgc_design manifestgc_bug_headfirst manifestgc_bug_sibling
  mvccgc_design mvccgc_bug_empty_snap mvccgc_bug_undurable
  oolgc_design oolgc_bug_pre_scan_only oolgc_bug_no_cutoff_epoch oolgc_bug_unlink_before_ckpt oolgc_bug_ignore_pins
  walv9_design walv9_bug_no_seal walv9_bug_seal_mismatch walv9_bug_recycle_early
  hashbuild_design_success hashbuild_bug_worker_error hashbuild_bug_publish_failed hashbuild_bug_probe_build
  hashbuild_design hashbuild_bug_early_done hashbuild_bug_failed_worker
  hashbuild_bug_lost_spill hashbuild_bug_cancel hashbuild_bug_early_publish
  hashbuild_bug_duplicate hashbuild_bug_early_read hashbuild_bug_stale
  flock_design flock_bug_no_attempt_fence flock_bug_stale_topology flock_bug_partial_ack
  jittierup_design jittierup_bug_publish_before_handle jittierup_bug_duplicate_submit
  jittierup_bug_reenter_before_clear jittierup_bug_stale_failure_latch jittierup_bug_shutdown_race)
TARGETS=("${@:-${ORDER[@]}}")
mkdir -p out || { echo "cannot create output directory: out" >&2; exit 2; }
run_dir=$(mktemp -d "out/run.XXXXXX") || { echo "cannot create run directory in out" >&2; exit 2; }
preserve_run_dir=0
cleanup() {
  if [[ "$preserve_run_dir" -eq 0 ]]; then
    rm -rf "$run_dir"
  else
    rm -rf "$run_dir"/states-*
  fi
}
trap cleanup EXIT
status=0
for name in "${TARGETS[@]}"; do
  exp="${EXPECT[$name]:-}"
  if [[ -z "$exp" ]]; then echo "unknown config: $name" >&2; status=1; continue; fi
  log="$run_dir/$name.log"
  metadir="$run_dir/states-$name"
  # -noGenerateSpecTE: keep counterexample traces in the log only, so no
  # <Module>_TTrace_*.tla/.bin files are left next to the models.
  timeout "${TLC_TIMEOUT:-45m}" java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -workers auto -cleanup -noGenerateSpecTE \
       -metadir "$metadir" -config "cfg/$name.cfg" "$(module_for "$name")" >"$log" 2>&1
  rc=$?
  states=$(grep -oE '[0-9,]+ distinct states found' "$log" | tail -1)
  violated=""
  # TLC process exit codes distinguish violations from parser/runtime errors.
  # Match the first diagnostic and require a real counterexample, even if
  # the process emitted a plausible-looking message before being killed.
  diagnostic=$(grep -m1 '^Error:' "$log")
  got=error
  case "$rc" in
    0) if [[ -z "$diagnostic" && "$states" =~ [1-9] ]] &&
          grep -q 'Model checking completed. No error has been found.' "$log"; then
         got=pass
       fi ;;
    11) got=deadlock ;;
    12) got=safety
        if [[ "$diagnostic" =~ ^Error:\ (Invariant|Action\ property)\ ([A-Za-z0-9_]+)\ is\ violated\. ]]; then
          violated=${BASH_REMATCH[2]}
        fi ;;
    13) got=temporal
        # TLC reports violations of two-state action properties as rc=13.
        if [[ "$diagnostic" =~ ^Error:\ Action\ property\ ([A-Za-z0-9_]+)\ is\ violated\. ]]; then
          violated=${BASH_REMATCH[1]}
        elif [[ "$diagnostic" =~ ^Error:\ Temporal\ property\ ([A-Za-z0-9_]+)\ was\ violated\. ]]; then
          violated=${BASH_REMATCH[1]}
        elif [[ "$diagnostic" == "Error: Temporal properties were violated." ]]; then
          # Older TLC releases omit the name. Only accept a single property.
          violated=$(python3 ../scripts/check_tlaplus.py --sole-property "cfg/$name.cfg")
        fi ;;
    124) got=timeout ;;
    150) got=syntax ;;
    151) got=config ;;
  esac
  if [[ -n "$violated" && "$violated" == "${EXPECT_INV[$name]:-}" ]] &&
     grep -q '^State 1:' "$log"; then
    got=fail
  fi
  # Keep the checked constants and properties with the TLC version and trace.
  printf "\n--- %s.cfg (TLC rc=%s) ---\n" "$name" "$rc" >>"$log" || got=error
  cat "cfg/$name.cfg" >>"$log" || got=error
  dest="out/$name.log"
  log_ok=1
  if [[ -d "$dest" ]] || ! mv -fT "$log" "$dest"; then
    echo "failed to publish TLC log to $dest (preserved at $log)" >&2
    log_ok=0
    preserve_run_dir=1
  fi
  if [[ $log_ok -eq 1 && "$got" == "$exp" ]]; then mark=OK
  else mark=UNEXPECTED; status=1; fi
  printf '%-11s %-21s expected=%-4s got=%-4s rc=%-3s %s %s\n' \
    "$mark" "$name" "$exp" "$got" "$rc" "${violated:-}" "${states:-}"
done
exit $status
