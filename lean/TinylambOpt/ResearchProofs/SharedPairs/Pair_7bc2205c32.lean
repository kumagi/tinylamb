import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7bc2205c32
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

namespace V1
theorem sum_eq_of_perm {l₁ l₂ : List Nat} (p : List.Perm l₁ l₂) : l₁.sum = l₂.sum := by
  induction p with
  | nil => rfl
  | @cons a l₁ l₂ h ih => show a + l₁.sum = a + l₂.sum; rw [ih]
  | @swap a b l => show b + (a + l.sum) = a + (b + l.sum); omega
  | @trans l₁ l₂ l₃ t₁ t₂ ih₁ ih₂ => omega

theorem sum_map_le (f : Symbol → Nat) :
    ∀ (n : List Symbol), ∀ (m : List Symbol), m.Nodup →
      (∀ s ∈ m, s ∈ n) → (m.map f).sum ≤ (n.map f).sum := by
  intro n
  induction n with
  | nil =>
      intro m _ hsub
      have hm : m = [] :=
        List.eq_nil_iff_forall_not_mem.mpr
          (by intro s hs; exact absurd (hsub s hs) (by simp))
      rw [hm]
      simp
  | cons y ns ih =>
      intro m hm hsub
      by_cases hy : y ∈ m
      · have hperm : List.Perm (m.map f) ((y :: m.erase y).map f) :=
          (List.perm_cons_erase hy).map f
        have hsum : (m.map f).sum = f y + ((m.erase y).map f).sum := by
          rw [sum_eq_of_perm hperm, List.map_cons, List.sum_cons]
        have hsub' : ∀ s ∈ m.erase y, s ∈ ns := by
          intro s hs
          have hmem : s ∈ m := List.mem_of_mem_erase hs
          rcases List.mem_cons.mp (hsub s hmem) with heq | hns
          · subst heq
            exact absurd hs hm.not_mem_erase
          · exact hns
        calc (m.map f).sum
            = f y + ((m.erase y).map f).sum := hsum
          _ ≤ f y + (ns.map f).sum := Nat.add_le_add_left (ih (m.erase y) (hm.erase y) hsub') _
          _ = ((y :: ns).map f).sum := by simp [List.map_cons, List.sum_cons]
      · have hsub' : ∀ s ∈ m, s ∈ ns := by
          intro s hs
          rcases List.mem_cons.mp (hsub s hs) with heq | hns
          · subst heq
            exact absurd hs hy
          · exact hns
        calc (m.map f).sum
            ≤ (ns.map f).sum := ih m hm hsub'
          _ ≤ f y + (ns.map f).sum := Nat.le_add_left _ _
          _ = ((y :: ns).map f).sum := by simp [List.map_cons, List.sum_cons]

theorem dictEq {d e : List Symbol} (f : Symbol → Nat)
    (hd : d.Nodup) (he : e.Nodup) (h : ∀ s, s ∈ d ↔ s ∈ e) :
    (d.map f).sum = (e.map f).sum :=
  Nat.le_antisymm
    (sum_map_le f e d hd fun s hs => (h s).mp hs)
    (sum_map_le f d e he fun s hs => (h s).mpr hs)

theorem length_le_of_subset :
    ∀ (n : List Symbol), ∀ (m : List Symbol), m.Nodup →
      (∀ s ∈ m, s ∈ n) → m.length ≤ n.length := by
  intro n
  induction n with
  | nil =>
      intro m _ hsub
      have hm : m = [] :=
        List.eq_nil_iff_forall_not_mem.mpr
          (by intro s hs; exact absurd (hsub s hs) (by simp))
      rw [hm]
      simp
  | cons y ns ih =>
      intro m hm hsub
      by_cases hy : y ∈ m
      · have hlen : (m.erase y).length + 1 = m.length := by
          have hp : 0 < m.length := List.length_pos_of_mem hy
          rw [List.length_erase_of_mem hy]
          omega
        have hind := ih (m.erase y) (hm.erase y) (by
          intro s hs
          have hmem : s ∈ m := List.mem_of_mem_erase hs
          rcases List.mem_cons.mp (hsub s hmem) with heq | hns
          · subst heq
            exact absurd hs hm.not_mem_erase
          · exact hns)
        have hln : (y :: ns).length = ns.length + 1 := by simp
        omega
      · have hsub' : ∀ s ∈ m, s ∈ ns := by
          intro s hs
          rcases List.mem_cons.mp (hsub s hs) with heq | hns
          · subst heq
            exact absurd hs hy
          · exact hns
        have hind := ih m hm hsub'
        have hln : (y :: ns).length = ns.length + 1 := by simp
        omega

theorem mem_removeAll_iff (xs ys : List Symbol) (s : Symbol) :
    s ∈ xs.removeAll ys ↔ s ∈ xs ∧ s ∉ ys := by
  show s ∈ xs.filter (fun x => !(ys.elem x)) ↔ s ∈ xs ∧ s ∉ ys
  rw [List.mem_filter]
  simp

theorem nodup_eraseDups_filter : ∀ (p : Symbol → Bool) (l : List Symbol),
    (l.filter p).eraseDups.Nodup := by
  intro p l
  induction l generalizing p with
  | nil => simp
  | cons a as ih =>
      by_cases hpa : p a
      · rw [List.filter_cons_of_pos hpa, List.eraseDups_cons, List.filter_filter]
        refine List.nodup_cons.mpr ⟨?_, ih (fun b => !(b == a) && p b)⟩
        intro hmem
        rw [List.mem_eraseDups, List.mem_filter] at hmem
        simp at hmem
      · rw [List.filter_cons_of_neg hpa]
        exact ih p

theorem nodup_eraseDups (l : List Symbol) : l.eraseDups.Nodup := by
  have h := nodup_eraseDups_filter (fun _ => true) l
  have hfl : l.filter (fun _ => true) = l := List.filter_eq_self.mpr (by simp)
  rwa [hfl] at h

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7bc2205c32
