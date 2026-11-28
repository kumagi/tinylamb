import TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `IndexWeighted.RepeatPower` — Evaluate grammar repetition by binary powers of the
  summary.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_IndexWeighted_RepeatPower
open TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09.V1 (gen repeatPower_of_stitch)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.IndexWeighted

/-! ## Small-input truth checks -/


private def probe (n k : Nat) : Bool :=
  (gen n).all (fun xs =>
    repeatState agg (agg.reference xs) k == agg.reference (List.replicate k xs).flatten)

#eval probe 3 5
#eval probe 4 7
#eval probe 4 11

/-! ## `agg.reference` in a structurally recursive form -/

/-- Weighted index sum, with an optional starting ordinal. -/
private def mom (xs : List Nat) (k : Nat) : Nat :=
  ((xs.zipIdx k).map (fun p => p.2 * p.1)).sum

private theorem mom_shift (xs : List Nat) (k : Nat) : mom xs k = mom xs 0 + k * xs.sum := by
  induction xs generalizing k with
  | nil => simp [mom]
  | cons x xs ih =>
      change k * x + mom xs (k + 1) = (0 * x + mom xs 1) + k * (x + xs.sum)
      rw [ih (k + 1), ih 1]
      rw [Nat.succ_mul, Nat.one_mul, Nat.mul_add]
      omega

private theorem mom_append (a b : List Nat) :
    mom (a ++ b) 0 = mom a 0 + mom b 0 + a.length * b.sum := by
  change (((a ++ b).zipIdx 0).map (fun p => p.2 * p.1)).sum =
    ((a.zipIdx 0).map (fun p => p.2 * p.1)).sum +
      ((b.zipIdx 0).map (fun p => p.2 * p.1)).sum + a.length * b.sum
  rw [List.zipIdx_append]
  simp only [List.map_append, List.sum_append]
  change mom a 0 + mom b (0 + a.length) = mom a 0 + mom b 0 + a.length * b.sum
  rw [show 0 + a.length = a.length by omega]
  rw [mom_shift b a.length]
  omega

/-! ## `agg` stitches arbitrary lists -/

private theorem stitch_agg : stitch agg := by
  intro a b
  change (a.length + b.length, a.sum + b.sum, mom a 0 + mom b 0 + a.length * b.sum) =
    ((a ++ b).length, (a ++ b).sum, mom (a ++ b) 0)
  simp [List.length_append, List.sum_append, mom_append]

/-! ## Generic binary-power derivation from a stitching fold -/


/-! ## Goal -/

theorem sound_RepeatPower : IndexWeighted.RepeatPower.Goal :=
  repeatPower_of_stitch agg stitch_agg

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_IndexWeighted_RepeatPower
