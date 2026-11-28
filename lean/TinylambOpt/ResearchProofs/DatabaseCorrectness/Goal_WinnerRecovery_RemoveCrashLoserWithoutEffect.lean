import TinylambOpt.ResearchProofs.SharedPairs.Pair_7f5b1d9498
import TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery

/-! A pre-commit loser contributes no recovered edit.

An owner absent from the winner summary has no commit record, so removing all of its tentative writes cannot change which edits are eligible. SQL recovery may discard incomplete transactions, even when their writes straddle segment cuts, without altering a reader of any key. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_RemoveCrashLoserWithoutEffect
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7f5b1d9498.V1 (edits_congr_of_owners edits_filter_owner edits_flatten getD_append getLast_cons_getD mem_lt_max_getD_add_one replay_fold_eq_last replay_segments)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.WinnerRecovery
open TinylambOpt.ResearchGoals.RestartRaces.Recovery.DestroySummary (Rec Op owners)

private theorem winners_append (a b : List Entry) : winners (a ++ b) = winners a ++ winners b := by
  simp [winners, owners, List.map_append, List.filterMap_append]






private theorem winners_flatten (segs : List (List Entry)) :
    winners segs.flatten = segs.flatMap winners := by
  induction segs with
  | nil => simp [winners, owners]
  | cons seg segs ih =>
      simp [winners_append, ih]


example : SegmentedWinnerReplayAgreement.Goal := by
  intro segs k base
  let W := segs.flatMap winners
  unfold replay
  rw [winners_flatten]
  rw [replay_fold_eq_last W k segs.flatten base]
  rw [replay_segments W k segs base]
  rw [edits_flatten]

private theorem winners_filter_owner (log : List Entry) (owner : Nat) (h : owner ∉ winners log) :
    winners (log.filter (fun r => r.owner != owner)) = winners log := by
  induction log with
  | nil => simp [winners, owners]
  | cons r rs ih =>
      by_cases hro : r.owner == owner
      · have heq : r.owner = owner := beq_iff_eq.mp hro
        have hncommit : r.action ≠ .commit := by
          intro hac
          apply h
          simp [winners, owners, header, hac, heq]
        have htail : owner ∉ winners rs := by
          have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hncommit]
          simpa [hw] using h
        have hdrop : (r.owner != owner) = false := by simp [heq]
        rw [List.filter_cons]
        simp only [hdrop, Bool.false_eq_true, ↓reduceIte]
        rw [show winners (r :: rs) = winners rs by simp [winners, owners, header, hncommit]]
        exact ih htail
      · have hroP : r.owner ≠ owner := by intro heq; exact hro (by simp [heq])
        have hkeep : (r.owner != owner) = true := by simp [hroP]
        have htail : owner ∉ winners rs := by
          intro ht
          apply h
          cases hr : r.action with
          | commit =>
              have hw : winners (r :: rs) = r.owner :: winners rs := by simp [winners, owners, header, hr]
              rw [hw]
              exact List.mem_cons_of_mem _ ht
          | put =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | abort =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
          | marker =>
              have hw : winners (r :: rs) = winners rs := by simp [winners, owners, header, hr]
              rwa [hw]
        rw [List.filter_cons]
        simp only [hkeep, ↓reduceIte]
        cases hr : r.action with
        | commit =>
            simpa [winners, owners, header, hr] using congrArg (fun l => r.owner :: l) (ih htail)
        | put => simpa [winners, owners, header, hr] using ih htail
        | abort => simpa [winners, owners, header, hr] using ih htail
        | marker => simpa [winners, owners, header, hr] using ih htail



theorem sound : RemoveCrashLoserWithoutEffect.Goal := by
  intro log k base owner hnot
  unfold replay
  rw [winners_filter_owner log owner hnot]
  rw [replay_fold_eq_last]
  rw [replay_fold_eq_last]
  rw [edits_filter_owner (winners log) k owner log hnot]
end TinylambOpt.ResearchProofs.DatabaseCorrectness.WinnerRecovery_RemoveCrashLoserWithoutEffect
