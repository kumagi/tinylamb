
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7dd513ad41

namespace V1
theorem count_partition {α : Type} [BEq α] [LawfulBEq α]
    (L : List Nat) (f : Nat → α) (s : List Nat) (k : α) :
    (L.map f).count k =
      ((L.filter (fun i => i ∈ s)).map f).count k +
        ((L.filter (fun i => i ∉ s)).map f).count k := by
  induction L with
  | nil => simp
  | cons i L ih =>
      by_cases hi : i ∈ s
      · simp only [List.map_cons, List.count_cons]
        simp [hi] at ih ⊢
        simp only [List.count_cons]
        omega
      · simp only [List.map_cons, List.count_cons]
        simp [hi] at ih ⊢
        simp only [List.count_cons]
        omega

theorem filter_mem_perm (s : List Nat) (hs : s.Nodup) : ∀ n,
    (∀ i ∈ s, i < n) → ((List.range n).filter (fun i => i ∈ s)).Perm s := by
  intro n
  induction n generalizing s with
  | zero =>
      intro hlt
      have hsnil : s = [] := by
        apply List.eq_nil_of_length_eq_zero
        induction s with
        | nil => rfl
        | cons a t iht =>
            have ha : a < 0 := hlt a (by simp)
            omega
      subst s
      simp
  | succ n ih =>
      intro hlt
      by_cases hn : n ∈ s
      · let s' := s.erase n
        have hs' : s'.Nodup := hs.erase n
        have hnnot : n ∉ s' := by
          have hnd : (n :: s.erase n).Nodup := (List.perm_cons_erase hn).nodup hs
          dsimp [s']
          exact (List.nodup_cons.mp hnd).1
        have hlt' : ∀ i ∈ s', i < n := by
          intro i hi
          have his : i ∈ s := by
            dsimp [s'] at hi
            exact List.mem_of_mem_erase hi
          have hine : i ≠ n := by
            intro heq
            subst heq
            exact hnnot hi
          have h := hlt i his
          omega
        have hperm := ih s' hs' hlt'
        have hfilter : (List.range n).filter (fun i => i ∈ s) =
            (List.range n).filter (fun i => i ∈ s') := by
          apply List.filter_congr
          intro i hi
          simp only [List.mem_range] at hi
          by_cases his : i ∈ s
          · have hine : i ≠ n := by omega
            have his' : i ∈ s' := by
              dsimp [s']
              exact (List.mem_erase_of_ne hine).mpr his
            simp [his, his']
          · have his' : i ∉ s' := by
              intro hm
              apply his
              dsimp [s'] at hm
              exact List.mem_of_mem_erase hm
            simp [his, his']
        have hfilterSucc : (List.range (n + 1)).filter (fun i => i ∈ s) =
            (List.range n).filter (fun i => i ∈ s) ++ [n] := by
          rw [show n + 1 = n.succ by rfl, List.range_succ, List.filter_append]
          simp [hn]
        rw [hfilterSucc, hfilter]
        exact (List.Perm.append_right [n] hperm).trans
          ((List.perm_append_singleton n s').trans (List.perm_cons_erase hn).symm)
      · have hlt' : ∀ i ∈ s, i < n := by
          intro i hi
          have h := hlt i hi
          have hine : i ≠ n := by
            intro heq
            subst heq
            exact hn hi
          omega
        have hperm := ih s hs hlt'
        have hfilterSucc : (List.range (n + 1)).filter (fun i => i ∈ s) =
            (List.range n).filter (fun i => i ∈ s) := by
          rw [show n + 1 = n.succ by rfl, List.range_succ, List.filter_append]
          simp [hn]
        rw [hfilterSucc]
        exact hperm

theorem length_filter_not_mem (L s : List Nat) :
    (L.filter (fun i => i ∈ s)).length + (L.filter (fun i => i ∉ s)).length = L.length := by
  induction L with
  | nil => simp
  | cons a L ih =>
      by_cases h : a ∈ s
      · simp [h] at ih ⊢
        omega
      · simp [h] at ih ⊢
        omega

theorem count_const {α β : Type} [BEq β] [LawfulBEq β]
    (L : List α) (g : α → β) (d k : β) (h : ∀ i ∈ L, g i = d) :
    (L.map g).count k = if k == d then L.length else 0 := by
  induction L with
  | nil => simp
  | cons a L ih =>
      have ha := h a (by simp)
      have hrest : ∀ i ∈ L, g i = d := by
        intro i hi
        exact h i (by simp [hi])
      rw [List.map_cons, List.count_cons, ih hrest, ha]
      by_cases hk : (k == d) = true
      · have hkd : k = d := (beq_iff_eq.mp hk)
        simp [hk, beq_iff_eq, hkd]
      · have hk' : (k == d) = false := by simpa using hk
        have hkd : k ≠ d := (beq_eq_false_iff_ne.mp hk')
        have hdk : d ≠ k := fun h' => hkd h'.symm
        simp [hk, hk', beq_iff_eq, hdk]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7dd513ad41
