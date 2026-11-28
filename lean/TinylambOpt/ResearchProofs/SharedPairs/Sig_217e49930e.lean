import TinylambOpt.ResearchProofs.SharedPairs.Pair_b39ace16e7

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_217e49930e
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b39ace16e7.V1 (perm_cons_erase)

namespace V1
theorem not_mem_erase_self {α : Type} [DecidableEq α] {a : α} {l : List α}
    (h : l.Nodup) : a ∉ l.erase a := by
  induction l with
  | nil => simp
  | cons b bs ih =>
      by_cases hba : b = a
      · subst b
        rw [List.erase_cons_head]
        exact (List.nodup_cons.mp h).1
      · have hbeq : ¬(b == a) = true := by
          intro hb
          have : b = a := by simpa using hb
          exact hba this
        rw [List.erase_cons_tail hbeq]
        intro hmem
        have hab : a ≠ b := by
          intro heq
          exact hba heq.symm
        have hmem' : a ∈ bs.erase a := by simpa [hab] using hmem
        exact ih (List.nodup_cons.mp h).2 hmem'

theorem perm_of_nodup_same_mem {α : Type} [DecidableEq α] {l₁ l₂ : List α}
    (h1 : l₁.Nodup) (h2 : l₂.Nodup) (hm : ∀ x, x ∈ l₁ ↔ x ∈ l₂) : l₁.Perm l₂ := by
  induction l₁ generalizing l₂ with
  | nil =>
      cases l₂ with
      | nil => exact List.Perm.nil
      | cons b bs =>
          have : b ∈ ([] : List α) := (hm b).mpr (by simp)
          simp at this
  | cons a as ih =>
      have ha2 : a ∈ l₂ := (hm a).mp (by simp)
      have hperm2 : l₂.Perm (a :: l₂.erase a) := (perm_cons_erase a l₂ ha2).symm
      apply (List.Perm.cons a ?_).trans hperm2.symm
      apply ih (List.nodup_cons.mp h1).2 (h2.erase a)
      intro x
      constructor
      · intro hxas
        have hxl2 : x ∈ l₂ := (hm x).mp (by simp [hxas])
        have hxne : x ≠ a := by
          intro heq
          exact (List.nodup_cons.mp h1).1 (by simpa [heq] using hxas)
        simpa [hxne] using hxl2
      · intro hxerase
        have hxne : x ≠ a := by
          intro heq
          subst x
          exact (not_mem_erase_self h2) hxerase
        have hxl2 : x ∈ l₂ := by simpa [hxne] using hxerase
        have hxcons : x ∈ a :: as := (hm x).mpr hxl2
        simpa [hxne] using hxcons

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_217e49930e
