import TinylambOpt.ResearchProofs.SharedPairs.Pair_c74c34b78f
import TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_214b029ca5
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c74c34b78f.V1 (beq_eq_decide score_cons)
open TinylambOpt.ResearchGoals.Atlas.SnapshotMaintenance.BatchWatermarks

namespace V1
theorem score_zero (xs : List Row) :
    score 0 xs = ((xs.filter (fun r => r.1 == 0)).map Prod.snd).sum := by
  induction xs with
  | nil => simp [score, visible]
  | cons r rs ih =>
      rcases r with ⟨a, w⟩
      rw [score_cons]
      have ih' : score 0 rs = ((rs.filter (fun r => r.1 = 0)).map Prod.snd).sum := by
        simpa [beq_eq_decide] using ih
      rw [ih']
      by_cases ha : a = 0 <;> simp [ha, beq_eq_decide] <;> omega

theorem score_succ (xs : List Row) (n : Nat) :
    score (n + 1) xs = score n xs + ((xs.filter (fun r => r.1 == n + 1)).map Prod.snd).sum := by
  induction xs with
  | nil => simp [score, visible]
  | cons r rs ih =>
      rcases r with ⟨a, w⟩
      rw [score_cons, score_cons]
      have ih' : score (n + 1) rs =
          score n rs + ((rs.filter (fun r => r.1 = n + 1)).map Prod.snd).sum := by
        simpa [beq_eq_decide] using ih
      rw [ih']
      by_cases h1 : a ≤ n + 1 <;> by_cases h0 : a ≤ n <;>
        by_cases ha : a = n + 1 <;> simp [h1, h0, ha, beq_eq_decide] <;> omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_214b029ca5
