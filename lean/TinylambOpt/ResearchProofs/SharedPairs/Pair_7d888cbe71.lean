import TinylambOpt.ResearchGoals.EngineDecisions.Executor

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7d888cbe71

namespace V1
theorem nodup_filter {α : Type} (p : α → Bool) {l : List α} (h : l.Nodup) :
    (l.filter p).Nodup := by
  induction l with
  | nil => simp
  | cons a as ih =>
      by_cases hp : p a = true
      · have h' := List.nodup_cons.mp h
        have hnot : ¬ a ∈ List.filter p as := by
          intro hm
          exact h'.1 (List.mem_filter.mp hm).1
        simpa [List.filter_cons_of_pos hp, List.nodup_cons] using And.intro hnot (ih h'.2)
      · simpa [List.filter_cons_of_neg hp] using ih (List.nodup_cons.mp h).2

theorem not_mem_erase_self_of_nodup {α : Type} [BEq α] [LawfulBEq α] {a : α} {l : List α}
    (hn : l.Nodup) : a ∉ l.erase a := by
  induction l with
  | nil => simp
  | cons b bs ih =>
      by_cases hba : b == a
      · have hb : b = a := beq_iff_eq.mp hba
        subst b
        have hn' := List.nodup_cons.mp hn
        simpa [List.erase_cons_head] using hn'.1
      · have hne : a ≠ b := by
          intro h
          subst b
          simp at hba
        have hn' := List.nodup_cons.mp hn
        rw [List.erase_cons_tail hba]
        intro hmem
        rcases List.mem_cons.mp hmem with hab | hmem
        · exact hne hab
        · exact ih hn'.2 hmem

theorem nodup_erase {α : Type} [BEq α] [LawfulBEq α] {a : α} {l : List α}
    (hn : l.Nodup) : (l.erase a).Nodup := by
  induction l with
  | nil => simp
  | cons b bs ih =>
      by_cases hba : b == a
      · have hb : b = a := beq_iff_eq.mp hba
        subst b
        have hn' := List.nodup_cons.mp hn
        simpa [List.erase_cons_head] using hn'.2
      · have hn' := List.nodup_cons.mp hn
        rw [List.erase_cons_tail hba, List.nodup_cons]
        constructor
        · intro hbmem
          exact hn'.1 (List.mem_of_mem_erase hbmem)
        · exact ih hn'.2

theorem nodup_perm_ext {α : Type} [BEq α] [LawfulBEq α] (l₁ l₂ : List α)
    (hnd₁ : l₁.Nodup) (hnd₂ : l₂.Nodup) (hmem : ∀ x, x ∈ l₁ ↔ x ∈ l₂) : l₁.Perm l₂ := by
  induction l₁ generalizing l₂ with
  | nil =>
      have hl2 : l₂ = [] := by
        cases l₂ with
        | nil => rfl
        | cons b bs =>
            have : b ∈ b :: bs := by simp
            have : b ∈ ([] : List α) := (hmem b).mpr this
            simp at this
      subst l₂
      exact List.Perm.nil
  | cons a as ih =>
      rw [List.cons_perm_iff_perm_erase]
      constructor
      · exact (hmem a).mp (by simp)
      · have hnd' := List.nodup_cons.mp hnd₁
        apply ih (l₂.erase a) hnd'.2
        · exact nodup_erase hnd₂
        · intro x
          constructor
          · intro hx
            have hxa : x ≠ a := by
              intro h; subst x; exact hnd'.1 hx
            have hx2 : x ∈ l₂ := (hmem x).mp (by simp [hx])
            simpa [List.mem_erase_of_ne hxa] using hx2
          · intro hx
            have hxa : x ≠ a := by
              intro h; subst x
              exact not_mem_erase_self_of_nodup hnd₂ hx
            have hx2 : x ∈ l₂ := List.mem_of_mem_erase hx
            have hx1 : x ∈ a :: as := (hmem x).mpr hx2
            rcases List.mem_cons.mp hx1 with rfl | hxas
            · contradiction
            · exact hxas

theorem filter_and {α : Type} (p q : α → Bool) (l : List α) :
    l.filter (fun x => p x && q x) = (l.filter p).filter q := by
  rw [show (fun x => p x && q x) = (fun x => q x && p x) by
    funext x
    cases p x <;> cases q x <;> rfl]
  exact (List.filter_filter (p := q) (q := p) (l := l)).symm

theorem zipIdx_add_eq_map_add (ks : List Nat) (i : Nat) :
    ks.zipIdx (i+1) = (ks.zipIdx i).map (fun p : Nat × Nat => (p.1, p.2 + 1)) := by
  induction ks generalizing i with
  | nil => simp
  | cons a as ih =>
      simp [List.zipIdx_cons, ih (i+1)]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7d888cbe71
