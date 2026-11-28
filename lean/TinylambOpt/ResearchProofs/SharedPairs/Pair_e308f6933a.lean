
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_e308f6933a

namespace V1
theorem nodup_eraseDups {α : Type} [BEq α] [LawfulBEq α] (l : List α) :
    l.eraseDups.Nodup := by
  induction h : l.length using Nat.strongRecOn generalizing l with
  | ind n ih =>
      cases l with
      | nil => simp
      | cons a l =>
          rw [List.eraseDups_cons]
          refine List.nodup_cons.mpr ⟨?_, ?_⟩
          · simp
          · apply ih ((l.filter (fun b => !b == a)).length)
            · have hle := List.length_filter_le (l := l) (p := fun b => !b == a)
              have hn : n = l.length + 1 := by simpa using h.symm
              omega
            · rfl

theorem nodup_decomp {l : List Nat} (hnd : l.Nodup) {a : Nat} (ha : a ∈ l) :
    ∃ l', List.Perm l (a :: l') ∧ a ∉ l' ∧ l'.Nodup := by
  induction l with
  | nil => cases ha
  | cons b bs ih =>
      by_cases hba : b = a
      · subst b
        exact ⟨bs, List.Perm.refl _, (List.nodup_cons.mp hnd).1, (List.nodup_cons.mp hnd).2⟩
      · have habs : a ∈ bs := by
          rcases List.mem_cons.mp ha with h | h
          · exact False.elim (hba h.symm)
          · exact h
        rcases ih (List.nodup_cons.mp hnd).2 habs with ⟨l', hp, hnot, hnd'⟩
        refine ⟨b :: l', ?_, ?_, ?_⟩
        · exact (List.Perm.cons b hp).trans (List.Perm.swap a b l')
        · have hba' : a ≠ b := by intro h; exact hba h.symm
          simp [hba', hnot]
        · refine List.nodup_cons.mpr ⟨?_, hnd'⟩
          intro hbin
          exact (List.nodup_cons.mp hnd).1 ((hp.mem_iff).mpr (by simp [hbin]))

theorem sum_eraseDups_eq_of_mem (f : Nat → Nat) (l₁ l₂ : List Nat)
    (hnd₁ : l₁.Nodup) (hnd₂ : l₂.Nodup)
    (hmem : ∀ d, d ∈ l₁ ↔ d ∈ l₂) : (l₁.map f).sum = (l₂.map f).sum := by
  induction l₁ generalizing l₂ with
  | nil =>
      have hnil : l₂ = [] := by
        apply List.eq_nil_iff_forall_not_mem.mpr
        intro d hd
        cases ((hmem d).mpr (by simpa using hd))
      subst l₂
      simp
  | cons a l₁ ih =>
      have ha2 : a ∈ l₂ := (hmem a).mp (by simp)
      rcases nodup_decomp hnd₂ ha2 with ⟨l₂', hp, hnot, hnd₂'⟩
      have hmem' : ∀ d, d ∈ l₁ ↔ d ∈ l₂' := by
        intro d
        constructor
        · intro hd
          have hd2 : d ∈ l₂ := (hmem d).mp (by simp [hd])
          have hda : d ∈ a :: l₂' := hp.mem_iff.mp hd2
          rcases List.mem_cons.mp hda with h | h
          · subst h
            exact False.elim ((List.nodup_cons.mp hnd₁).1 hd)
          · exact h
        · intro hd
          have hd2 : d ∈ a :: l₂' := by simp [hd]
          have hd1 : d ∈ a :: l₁ := (hmem d).mpr (hp.mem_iff.mpr hd2)
          rcases List.mem_cons.mp hd1 with h | h
          · subst h
            exact False.elim (hnot hd)
          · exact h
      have ihres := ih l₂' (List.nodup_cons.mp hnd₁).2 hnd₂' hmem'
      have hperm2 : (l₂.map f).sum = ((a :: l₂').map f).sum :=
        List.Perm.sum_nat (hp.map f)
      simp only [List.map_cons, List.sum_cons]
      rw [hperm2]
      simp only [List.map_cons, List.sum_cons]
      rw [ihres]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_e308f6933a
