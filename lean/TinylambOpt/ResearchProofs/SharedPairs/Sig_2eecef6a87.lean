import TinylambOpt.ResearchProofs.SharedPairs.Pair_74fa5f602a
import TinylambOpt.ResearchProofs.CloudBI.Common
import TinylambOpt.ResearchGoals.CloudBI.DeleteFiles

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_2eecef6a87
open TinylambOpt.ResearchProofs.SharedPairs.Pair_74fa5f602a.V1 (any_filter band beq_comm_bool)
open TinylambOpt.ResearchGoals.CloudBI.DeleteFiles

namespace V1
theorem countP_le_length (l : List α) (p : α → Bool) : l.countP p ≤ l.length := by
  induction l with
  | nil => simp
  | cons a as ih =>
      rw [List.countP_cons, List.length_cons]
      cases h : p a <;> simp <;> omega

theorem nodup_filter {α : Type} [BEq α] [LawfulBEq α] (l : List α) (h : l.Nodup)
    (p : α → Bool) : (l.filter p).Nodup := by
  induction l with
  | nil => exact List.Pairwise.nil
  | cons a as ih =>
      by_cases hp : p a = true
      · rw [List.filter_cons_of_pos hp]
        rw [List.nodup_cons] at h ⊢
        exact ⟨fun hm => h.1 (List.mem_filter.mp hm).1, ih h.2⟩
      · rw [List.filter_cons_of_neg hp]
        exact ih (List.nodup_cons.mp h).2

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_2eecef6a87
