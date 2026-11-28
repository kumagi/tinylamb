import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_5857b4e227
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (member_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut SpansOrdered SpansSpec getD_eq_getElem member_append member_optional)
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Annulus
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem spec : SpansSpec search := by
  intro u t x y hyu
  change member (optional (x - (2 * t + 1)) (min u (x - t)) ++
      optional (x + t + 1) (min u (x + 2 * t + 2))) y ↔
    (t < x - y + (y - x) && x - y + (y - x) ≤ 2 * t + 1)
  rw [member_append]
  simp only [Bool.or_eq_true]
  rw [member_optional, member_optional]
  simp only [Nat.lt_min, hyu, true_and]
  constructor
  · intro h
    simp only [Bool.and_eq_true, decide_eq_true_eq]
    rcases h with ⟨hlo, hhi⟩ | ⟨hlo, hhi⟩ <;> omega
  · intro h
    simp only [Bool.and_eq_true, decide_eq_true_eq] at h
    by_cases hxy : x ≤ y
    · right
      constructor <;> omega
    · left
      constructor <;> omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_5857b4e227
