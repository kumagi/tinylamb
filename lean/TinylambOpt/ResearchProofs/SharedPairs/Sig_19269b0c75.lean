import TinylambOpt.ResearchProofs.SharedPairs.Pair_487cfe2916
import TinylambOpt.ResearchGoals.Frontiers.RankedJoins

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_19269b0c75
open TinylambOpt.ResearchProofs.SharedPairs.Pair_487cfe2916.V1 (countLE_take countP_le_eq_sum_do countP_lt_eq_pred count_eq_of_countLE sortedInt)
open TinylambOpt.ResearchGoals.Frontiers.RankedJoins

namespace V1
theorem mem_drop_index {l : List Int} {n : Nat} {y : Int} :
    y ∈ l.drop n → ∃ j, n + j < l.length ∧ l[n+j]? = some y := by
  induction n generalizing l with
  | zero =>
      intro hy
      rcases List.mem_iff_getElem?.mp hy with ⟨j, hj⟩
      rcases List.getElem?_eq_some_iff.mp hj with ⟨hjlt, _⟩
      exact ⟨j, by simpa using hjlt, by simpa using hj⟩
  | succ n ih =>
      intro hy
      cases l with
      | nil => simp at hy
      | cons a l =>
          change y ∈ List.drop n l at hy
          rcases ih hy with ⟨j, hjlt, hjval⟩
          refine ⟨j, ?_, ?_⟩
          · simpa [Nat.succ_add] using hjlt
          · simpa [Nat.succ_add] using hjval

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_19269b0c75
