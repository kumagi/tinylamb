import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_da82055179
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

namespace V1
theorem foldl_max (a : Nat) (l : List Nat) :
    l.foldl max a = max a (l.foldl max 0) := by
  induction l generalizing a with
  | nil => simp
  | cons y as ih =>
      show as.foldl max (max a y) = max a (as.foldl max y)
      rw [ih (max a y), ih y]
      omega

theorem nodup_perm {d e : List Symbol} (hp : d.Perm e) : d.Nodup → e.Nodup := by
  intro hnd
  induction hp with
  | nil => exact hnd
  | @cons a l₁ l₂ h ih =>
      obtain ⟨h1, h2⟩ := List.nodup_cons.mp hnd
      exact List.nodup_cons.mpr ⟨fun hm => h1 (h.symm.mem_iff.mp hm), ih h2⟩
  | @swap a b l =>
      simp only [List.nodup_cons] at hnd ⊢
      obtain ⟨h1, h2, h3⟩ := hnd
      refine ⟨?_, fun hb => h1 (List.mem_cons_of_mem a hb), h3⟩
      intro hb
      rcases List.mem_cons.mp hb with hab | hl
      · exact h1 (by rw [← hab]; exact List.mem_cons_self)
      · exact h2 hl
  | @trans l₁ l₂ l₃ t₁ t₂ ih₁ ih₂ => exact ih₂ (ih₁ hnd)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_da82055179
