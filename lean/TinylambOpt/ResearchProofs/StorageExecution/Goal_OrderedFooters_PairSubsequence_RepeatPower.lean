import TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `PairSubsequence.RepeatPower` — Evaluate grammar repetition by binary powers of the
  summary.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_PairSubsequence_RepeatPower
open TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09.V1 (gen repeatPower_of_stitch)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence

/-! ## Small-input truth checks -/


private def probe (n k : Nat) : Bool :=
  (gen n).all (fun xs =>
    repeatState agg (agg.reference xs) k == agg.reference (List.replicate k xs).flatten)

#eval probe 3 5
#eval probe 4 7
#eval probe 4 11

/-! ## `agg.reference` in a structurally recursive form -/

private def pairs (xs : List Nat) : Nat :=
  (xs.zipIdx.map (fun (v, i) => if v == 1 then (xs.drop (i + 1)).count 2 else 0)).sum

private theorem zipIdx_shift (xs : List Nat) : ∀ k, xs.zipIdx k = (xs.zipIdx).map (fun p => (p.1, p.2 + k)) := by
  induction xs with
  | nil => intro k; simp
  | cons x xs ih =>
      intro k
      simp only [List.zipIdx_cons]
      rw [ih (k + 1), ih 1]
      simp [Nat.add_comm, Nat.add_left_comm]

private theorem pairs_cons (x : Nat) (xs : List Nat) :
    pairs (x :: xs) = (if x == 1 then xs.count 2 else 0) + pairs xs := by
  unfold pairs
  rw [List.zipIdx_cons]
  rw [zipIdx_shift xs 1]
  simp [List.drop_succ_cons, Function.comp_def]

private theorem pairs_append : ∀ (a b : List Nat),
    pairs (a ++ b) = pairs a + pairs b + a.count 1 * b.count 2 := by
  intro a
  induction a with
  | nil => intro b; simp [pairs]
  | cons x xs ih =>
      intro b
      rw [List.cons_append, pairs_cons, ih, pairs_cons]
      by_cases hx : x == 1
      · simp [hx, List.count_cons, Nat.succ_mul]
        omega
      · simp [hx, List.count_cons]

/-! ## `agg` stitches arbitrary lists -/

private theorem stitch_agg : stitch agg := by
  intro a b
  change (a.count 1 + b.count 1, a.count 2 + b.count 2, pairs a + pairs b + a.count 1 * b.count 2) =
    ((a ++ b).count 1, (a ++ b).count 2, pairs (a ++ b))
  rw [pairs_append]
  simp [List.count_append]

/-! ## Generic binary-power derivation from a stitching fold -/


/-! ## Goal -/

theorem sound_RepeatPower : PairSubsequence.RepeatPower.Goal :=
  repeatPower_of_stitch agg stitch_agg

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_PairSubsequence_RepeatPower
