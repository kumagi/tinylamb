import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_c74c34b78f
open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.BatchWatermarks

namespace V1
theorem beq_eq_decide (a b : Nat) : (a == b) = decide (a = b) := by
  by_cases h : a == b
  · have hab : a = b := beq_iff_eq.mp h
    simp [hab]
  · have hab : a ≠ b := by intro he; exact h (by simp [he])
    simp [hab]

theorem score_append (t : Nat) (xs ys : List Row) :
    score t (xs ++ ys) = score t xs + score t ys := by
  simp [score, visible, List.filter_append]

theorem score_cons (t : Nat) (a : Nat) (w : Int) (rs : List Row) :
    score t ((a, w) :: rs) = (if a ≤ t then w else 0) + score t rs := by
  by_cases h : a ≤ t <;> simp [score, visible, h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_c74c34b78f
