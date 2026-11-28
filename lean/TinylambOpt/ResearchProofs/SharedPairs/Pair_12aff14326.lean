import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_12aff14326
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem not_mem_erase_self_of_nodup : ∀ (l : List Nat), l.Nodup → ∀ a, a ∉ l.erase a := by
  intro l
  induction l with
  | nil => simp [List.erase]
  | cons b bs ih =>
      intro hn a
      rw [List.nodup_cons] at hn
      by_cases hba : b = a
      · subst b
        simp [List.erase_cons_head, hn.1]
      · have hne : ¬(b == a) = true := by simp [hba]
        rw [List.erase_cons_tail hne]
        have hab' : ¬a = b := fun h => hba h.symm
        simp [List.mem_cons, hab', ih hn.2]

theorem sum_perm {l₁ l₂ : List Nat} (p : l₁.Perm l₂) : l₁.sum = l₂.sum := by
  induction p with
  | nil => rfl
  | cons x p ih => simp [ih]
  | swap x y l => simp [Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]
  | trans p₁ p₂ ih₁ ih₂ => exact ih₁.trans ih₂

theorem perm_erase_of_mem {l : List Nat} {x : Nat} (hx : x ∈ l) :
    l.Perm (x :: l.erase x) := by
  induction l with
  | nil => cases hx
  | cons a as ih =>
      by_cases hax : a == x
      · have hax' : a = x := eq_of_beq hax
        subst x
        simp [List.erase_cons_head]
      · rw [List.erase_cons_tail hax]
        have hxas : x ∈ as := by
          rw [List.mem_cons] at hx
          rcases hx with h | h
          · have : (a == x) = true := by rw [h]; simp
            exact False.elim (hax this)
          · exact h
        exact (List.Perm.cons a (ih hxas)).trans (List.Perm.swap x a (as.erase x))

theorem perm_of_nodup_mem_iff : ∀ n (l₁ l₂ : List Nat), l₁.length ≤ n →
    l₁.Nodup → l₂.Nodup → (∀ k, k ∈ l₁ ↔ k ∈ l₂) → l₁.Perm l₂ := by
  intro n
  induction n with
  | zero =>
      intro l₁ l₂ hle h1 h2 hmem
      have : l₁ = [] := by cases l₁ <;> simp at hle ⊢
      subst l₁
      cases l₂ with
      | nil => exact .nil
      | cons b bs =>
          have : b ∈ ([] : List Nat) := (hmem b).2 (by simp)
          simp at this
  | succ n ih =>
      intro l₁ l₂ hle h1 h2 hmem
      cases l₁ with
      | nil =>
          cases l₂ with
          | nil => exact .nil
          | cons b bs =>
              have : b ∈ ([] : List Nat) := (hmem b).2 (by simp)
              simp at this
      | cons a as =>
          cases l₂ with
          | nil =>
              have : a ∈ ([] : List Nat) := (hmem a).1 (by simp)
              simp at this
          | cons b bs =>
              rw [List.nodup_cons] at h1 h2
              by_cases hab : a = b
              · subst b
                apply List.Perm.cons a
                have hle' : as.length ≤ n := by
                  have hle'' : as.length + 1 ≤ n + 1 := by simpa using hle
                  omega
                apply ih as bs hle' h1.2 h2.2
                intro k
                have hk := hmem k
                simp only [List.mem_cons] at hk
                constructor
                · intro hk_as
                  rcases hk.1 (Or.inr hk_as) with hka | hkbs
                  · subst k
                    exact False.elim (h1.1 hk_as)
                  · exact hkbs
                · intro hk_bs
                  rcases hk.2 (Or.inr hk_bs) with hkb | hkas
                  · subst k
                    exact False.elim (h2.1 hk_bs)
                  · exact hkas
              · have ha_in_bs : a ∈ bs := by
                  have ha_mem : a ∈ a :: as := by simp
                  have ha_or := (hmem a).1 ha_mem
                  simp only [List.mem_cons] at ha_or
                  rcases ha_or with h | h
                  · exact False.elim (hab h)
                  · exact h
                have hb_in_as : b ∈ as := by
                  have hb_mem : b ∈ b :: bs := by simp
                  have hb_or := (hmem b).2 hb_mem
                  simp only [List.mem_cons] at hb_or
                  rcases hb_or with h | h
                  · exact False.elim (hab h.symm)
                  · exact h
                have p₁ : (a :: as).Perm (a :: b :: as.erase b) :=
                  List.Perm.cons a (perm_erase_of_mem hb_in_as)
                have p₂ : (b :: bs).Perm (b :: a :: bs.erase a) :=
                  List.Perm.cons b (perm_erase_of_mem ha_in_bs)
                have hp_rest : (as.erase b).Perm (bs.erase a) := by
                  apply ih (as.erase b) (bs.erase a)
                  · have hlen : (as.erase b).length ≤ as.length := List.length_erase_le
                    have hle_as : as.length ≤ n := by
                      have hle'' : as.length + 1 ≤ n + 1 := by simpa using hle
                      omega
                    omega
                  · exact h1.2.erase b
                  · exact h2.2.erase a
                  · intro k
                    by_cases hka : k = a
                    · subst k
                      constructor
                      · intro hk
                        exact False.elim (h1.1 (List.mem_of_mem_erase hk))
                      · intro hk
                        exact False.elim (not_mem_erase_self_of_nodup bs h2.2 a hk)
                    · by_cases hkb : k = b
                      · subst k
                        constructor
                        · intro hk
                          exact False.elim (not_mem_erase_self_of_nodup as h1.2 b hk)
                        · intro hk
                          exact False.elim (h2.1 (List.mem_of_mem_erase hk))
                      · rw [List.mem_erase_of_ne hkb, List.mem_erase_of_ne hka]
                        have hk := hmem k
                        simp only [List.mem_cons] at hk
                        constructor
                        · intro hk_as
                          rcases hk.1 (Or.inr hk_as) with hkb' | hkbs
                          · exact False.elim (hkb hkb')
                          · exact hkbs
                        · intro hk_bs
                          rcases hk.2 (Or.inr hk_bs) with hka' | hkas
                          · exact False.elim (hka hka')
                          · exact hkas
                exact (p₁.trans (List.Perm.swap a b (as.erase b)).symm).trans
                  ((List.Perm.cons b (List.Perm.cons a hp_rest)).trans p₂.symm)

theorem bool_sum_filter (ys : List Nat) (P : Nat → Bool) :
    ((ys.filter P).map (fun y => (P y).toNat)).sum = (ys.filter P).length := by
  induction ys with
  | nil => simp
  | cons y ys ih =>
      by_cases h : P y
      · simp [h, ih, Nat.add_comm]
      · simp [h, ih]

theorem sum_bool_toNat_filter (ys : List Nat) (P : Nat → Bool) :
    (ys.map (fun y => (P y).toNat)).sum = ((ys.filter P).map (fun y => (P y).toNat)).sum := by
  induction ys with
  | nil => simp
  | cons y ys ih =>
      by_cases h : P y
      · simp [h, ih]
      · simp [h, ih]

theorem length_pairs (xs ys : List Nat) (P : Nat → Nat → Bool) :
    (pairs xs ys P).length =
      (xs.map (fun x => ((ys.filter (P x)).map (fun y => (P x y).toNat)).sum)).sum := by
  induction xs with
  | nil => simp [pairs]
  | cons x xs ih =>
      simp [pairs, ih, bool_sum_filter, List.length_map]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_12aff14326
