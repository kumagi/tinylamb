import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_bd593aaec3
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (comb_succ comb_zero count_eq_one_of_mem_nodup eraseDups_nodup pairCount pairCount_cons sum_eq_of_nodup_mem sum_map_congr sum_map_filter_eq zipIdx_offset)
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels

namespace V1
theorem sum_eq_of_mem_or_zero (l₁ l₂ : List Nat) (f : Nat → Nat)
    (hnd₁ : l₁.Nodup) (hnd₂ : l₂.Nodup)
    (h₁ : ∀ d ∈ l₁, d ∉ l₂ → f d = 0)
    (h₂ : ∀ d ∈ l₂, d ∉ l₁ → f d = 0) :
    (l₁.map f).sum = (l₂.map f).sum := by
  let p : Nat → Bool := fun d => f d ≠ 0
  have hz₁ : ∀ d ∈ l₁, p d = false → f d = 0 := by
    intro d hd hp
    by_cases hne : f d = 0
    · exact hne
    · have ht : p d = true := by simp [p, hne]
      rw [ht] at hp
      cases hp
  have hz₂ : ∀ d ∈ l₂, p d = false → f d = 0 := by
    intro d hd hp
    by_cases hne : f d = 0
    · exact hne
    · have ht : p d = true := by simp [p, hne]
      rw [ht] at hp
      cases hp
  have e₁ : (l₁.map f).sum = ((l₁.filter p).map f).sum := sum_map_filter_eq l₁ f p hz₁
  have e₂ : (l₂.map f).sum = ((l₂.filter p).map f).sum := sum_map_filter_eq l₂ f p hz₂
  have hmem : ∀ d, d ∈ l₁.filter p ↔ d ∈ l₂.filter p := by
    intro d
    simp only [List.mem_filter]
    constructor
    · rintro ⟨hd1, hp1⟩
      by_cases hd2 : d ∈ l₂
      · exact ⟨hd2, hp1⟩
      · have hf0 := h₁ d hd1 hd2
        simp [p, hf0] at hp1
    · rintro ⟨hd2, hp2⟩
      by_cases hd1 : d ∈ l₁
      · exact ⟨hd1, hp2⟩
      · have hf0 := h₂ d hd2 hd1
        simp [p, hf0] at hp2
  have hnd₁' : (l₁.filter p).Nodup := List.Sublist.nodup List.filter_sublist hnd₁
  have hnd₂' : (l₂.filter p).Nodup := List.Sublist.nodup List.filter_sublist hnd₂
  have heq : ((l₁.filter p).map f).sum = ((l₂.filter p).map f).sum :=
    sum_eq_of_nodup_mem _ _ f hnd₁' hnd₂' hmem
  omega

theorem sum_map_eq_update {l : List Nat} (hnd : l.Nodup) (a c : Nat)
    (f g : Nat → Nat) (ha : a ∈ l)
    (hf : ∀ k, k ∈ l → k ≠ a → f k = g k) (hfa : f a = g a + c) :
    (l.map f).sum = (l.map g).sum + c := by
  induction l with
  | nil => simp at ha
  | cons b t ih =>
      rw [List.nodup_cons] at hnd
      rcases hnd with ⟨hbnot, htnd⟩
      simp at ha
      rcases ha with rfl | hat
      · have hcong : ∀ k ∈ t, f k = g k := by
          intro k hk
          apply hf k (by simp [hk])
          intro hka
          apply hbnot
          simpa [hka] using hk
        rw [List.map_cons, List.map_cons, List.sum_cons, List.sum_cons, hfa,
          sum_map_congr hcong]
        omega
      · have hbne : b ≠ a := by
          intro h
          subst b
          exact hbnot hat
        have hhead : f b = g b := hf b (by simp) hbne
        have htail := ih htnd hat (fun k hk hka => hf k (by simp [hk]) (by
          intro h; exact hka (by simpa [h])))
        simp [hhead, htail, Nat.add_assoc]

theorem left_cons (x : Nat) (xs : List Nat) :
    (((x :: xs).eraseDups.map fun k => comb ((x :: xs).count k)).sum) =
      ((xs.eraseDups.map fun k => comb (xs.count k)).sum) + xs.count x := by
  have hnd : (x :: xs).eraseDups.Nodup := eraseDups_nodup _
  have hmemx : x ∈ (x :: xs).eraseDups := by simp
  have h1 := sum_map_eq_update hnd x (xs.count x)
      (fun k => comb ((x :: xs).count k)) (fun k => comb (xs.count k)) hmemx
      (by
        intro k hk hkx
        congr 1
        have hxbeq : (x == k) = false := by
          apply Bool.eq_false_of_ne_true
          intro heq
          exact hkx (beq_iff_eq.mp heq).symm
        simp [List.count_cons, hxbeq])
      (by
        simp [comb_succ])
  have h2 : (((x :: xs).eraseDups.map fun k => comb (xs.count k)).sum) =
      ((xs.eraseDups.map fun k => comb (xs.count k)).sum) := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d hd hdnot
      have hdmem : d ∈ x :: xs := by
        rw [← List.mem_eraseDups]
        exact hd
      simp only [List.mem_cons] at hdmem
      rcases hdmem with rfl | hdxs
      · have hnotmem : d ∉ xs := by
          intro h
          exact hdnot (by rw [List.mem_eraseDups]; exact h)
        have hc : xs.count d = 0 := List.count_eq_zero.mpr hnotmem
        simp [hc, comb_zero]
      · exfalso
        exact hdnot (by rw [List.mem_eraseDups]; exact hdxs)
    · intro d hd hdnot
      exfalso
      apply hdnot
      rw [List.mem_eraseDups]
      rw [List.mem_eraseDups] at hd
      exact List.mem_cons_of_mem x hd
  omega

theorem pairs_generic (l : List Nat) :
    (l.eraseDups.map (fun k => comb (l.count k))).sum = pairCount l := by
  induction l with
  | nil => simp [pairCount]
  | cons x xs ih =>
      rw [left_cons, ih, pairCount_cons]
      omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_bd593aaec3
