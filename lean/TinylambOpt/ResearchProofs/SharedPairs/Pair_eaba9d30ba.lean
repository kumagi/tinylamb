
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_eaba9d30ba

namespace V1
theorem filter_eq_nil_of_all_false {α : Type} (p : α → Bool) {xs : List α}
    (h : ∀ x ∈ xs, p x = false) : xs.filter p = [] := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
      have hx := h x (by simp)
      have ht : ∀ z ∈ xs, p z = false := by intro z hz; exact h z (by simp [hz])
      simp [hx, ih ht]

theorem filter_eq_singleton_of_pairwise {α β : Type} [BEq α] [LawfulBEq α]
    (L : List (α × β)) (k : α) (v : β)
    (hmem : (k, v) ∈ L)
    (hdist : L.Pairwise (fun a b => (a.1 == b.1) = false)) :
    L.filter (fun p => k == p.1) = [(k, v)] := by
  induction L with
  | nil => simp at hmem
  | cons p ps ih =>
      by_cases hpk : p.1 = k
      · have hkp : (k == p.1) = true := by simp [hpk]
        have hno : ∀ q ∈ ps, (k == q.1) = false := by
          have hpair := (List.pairwise_cons.mp hdist).1
          intro q hq
          have hfalse := hpair q hq
          simpa [hpk] using hfalse
        have hfilterps : ps.filter (fun q => k == q.1) = [] := by
          apply filter_eq_nil_of_all_false
          intro q hq
          exact hno q hq
        have hmemhead : p = (k, v) := by
          rw [List.mem_cons] at hmem
          rcases hmem with hp | hq
          · cases hp
            rfl
          · have hn : (k == (k, v).fst) = false := hno (k, v) hq
            simp at hn
        simp [hkp, hfilterps, hmemhead]
      · have hkp : (k == p.1) = false := by simpa [show k ≠ p.1 by intro h; exact hpk h.symm]
        simp [hkp]
        apply ih
        · rw [List.mem_cons] at hmem
          rcases hmem with hp | hq
          · exfalso
            have hp' : p.1 = k := by rw [← hp]
            exact hpk hp'
          · exact hq
        · exact (List.pairwise_cons.mp hdist).2

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_eaba9d30ba
