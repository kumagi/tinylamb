import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_695e78d5b4
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut getD_eq_getElem getD_toArray valid_lt valid_pairwise)
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ModuloClass
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem mem_mod_spans {u t x y : Nat} (hyu : y < u) :
    member (search.spans u t x) y ↔ (x % (t + 1) == y % (t + 1)) = true := by
  unfold search
  simp only [member]
  constructor
  · intro h
    rw [List.any_eq_true] at h
    rcases h with ⟨p, hp, hpred⟩
    simp only [List.mem_map, List.mem_range] at hp
    rcases hp with ⟨i, hi, rfl⟩
    simp only [decide_eq_true_eq, Bool.and_eq_true] at hpred
    have hy : y = x % (t + 1) + i * (t + 1) := by omega
    subst hy
    simp [Nat.add_mul_mod_self_right]
  · intro h
    simp only [beq_iff_eq] at h
    have hw : 0 < t + 1 := by omega
    have hmul : (t + 1) * (y / (t + 1)) = (y / (t + 1)) * (t + 1) := Nat.mul_comm _ _
    have hdm := Nat.div_add_mod y (t + 1)
    rw [← h, hmul] at hdm
    have hy_eq : y = x % (t + 1) + (y / (t + 1)) * (t + 1) := by omega
    rw [List.any_eq_true]
    refine ⟨(x % (t + 1) + (y / (t + 1)) * (t + 1),
             x % (t + 1) + (y / (t + 1)) * (t + 1) + 1), ?_, ?_⟩
    · simp only [List.mem_map, List.mem_range]
      refine ⟨y / (t + 1), ?_, rfl⟩
      apply (Nat.lt_div_iff_mul_lt hw).mpr
      omega
    · simp only [decide_eq_true_eq, Bool.and_eq_true]
      constructor <;> omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_695e78d5b4
