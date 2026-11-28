import TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_105f89a2b9
open TinylambOpt.ResearchGoals.StorageExecution.GatherPlans

namespace V1
theorem points_mem (xs : List Nat) (x : Nat) : x ∈ points xs ↔ x ∈ xs := by
  simp [points]

theorem pairwise_lt_of_le_nodup {xs : List Nat}
    (hle : xs.Pairwise (fun a b => a ≤ b)) (hnd : xs.Nodup) :
    xs.Pairwise (fun a b => a < b) := by
  induction xs with
  | nil => exact .nil
  | cons x xs ih =>
    rw [List.pairwise_cons] at hle ⊢
    constructor
    · intro b hb
      have hne : x ≠ b := by
        intro heq
        subst b
        exact (List.nodup_cons.mp hnd).1 hb
      have hle' := hle.1 b hb
      omega
    · exact ih hle.2 (List.nodup_cons.mp hnd).2

theorem eq_of_perm_of_pairwise_lt {l₁ l₂ : List Nat}
    (p : l₁.Perm l₂) (h₁ : l₁.Pairwise (fun a b => a < b))
    (h₂ : l₂.Pairwise (fun a b => a < b)) : l₁ = l₂ := by
  induction l₁ generalizing l₂ with
  | nil =>
    have hlen := p.length_eq
    cases l₂ with
    | nil => rfl
    | cons b bs => simp at hlen
  | cons a t ih =>
    have ha_mem : a ∈ l₂ := p.mem_iff.mp (by simp)
    obtain ⟨s, u, hlu⟩ := (List.mem_iff_append).mp ha_mem
    subst l₂
    have hs_nil : s = [] := by
      cases s with
      | nil => rfl
      | cons b s' =>
        have hb_l₁ : b ∈ a :: t := p.mem_iff.mpr (by simp)
        have hpair := (List.pairwise_append.mp h₂).2.2
        have hba : b < a := hpair b (by simp) a (by simp)
        rw [List.mem_cons] at hb_l₁
        rcases hb_l₁ with rfl | hbt
        · omega
        · have hab : a < b := (List.pairwise_cons.mp h₁).1 b hbt
          omega
    subst s
    simp only [List.nil_append] at p h₂
    have ht : t.Perm u := List.Perm.cons_inv p
    have ht_sorted : t.Pairwise (fun a b => a < b) := (List.pairwise_cons.mp h₁).2
    have hu_sorted : u.Pairwise (fun a b => a < b) := (List.pairwise_cons.mp h₂).2
    simpa using ih ht ht_sorted hu_sorted

theorem removeAll_eq_self_of_disjoint (xs ys : List Nat)
    (hxy : ∀ x ∈ xs, ∀ y ∈ ys, x < y) : ys.removeAll xs = ys := by
  unfold List.removeAll
  apply List.filter_eq_self.mpr
  intro y hy
  by_cases hyx : y ∈ xs
  · have hlt := hxy y hyx y hy
    simp [List.elem_eq_mem, hyx] at hlt
  · simp [List.elem_eq_mem, hyx]

theorem covers_nonempty (xs : List Nat) : ∃ ps, ps ∈ covers xs := by
  induction xs with
  | nil => exact ⟨[], by simp [covers]⟩
  | cons x xs ih =>
    obtain ⟨q, hq⟩ := ih
    cases q with
    | nil =>
      exact ⟨[(x, x)], by
        rw [covers]
        exact List.mem_flatMap.mpr ⟨[], hq, by simp⟩⟩
    | cons e rest =>
      exact ⟨(x, x) :: e :: rest, by
        rw [covers]
        exact List.mem_flatMap.mpr ⟨e :: rest, hq, by simp⟩⟩

theorem choose_mem {f : Price} {xs : List Nat} :
    choose f xs ∈ covers (points xs) := by
  let leRel : List Extent → List Extent → Bool := fun a b => cost f a ≤ cost f b
  unfold choose
  change ((covers (points xs)).mergeSort leRel).head?.getD [] ∈ covers (points xs)
  have hperm : ((covers (points xs)).mergeSort leRel).Perm (covers (points xs)) :=
    List.mergeSort_perm _ _
  obtain ⟨q, hq⟩ := covers_nonempty (points xs)
  have hqS : q ∈ (covers (points xs)).mergeSort leRel := hperm.mem_iff.mpr hq
  cases hS : (covers (points xs)).mergeSort leRel with
  | nil => simp [hS] at hqS
  | cons hd tl =>
    simp only [List.head?_cons, Option.getD_some]
    exact hperm.mem_iff.mp (by simp [hS])

theorem choose_le {f : Price} {xs : List Nat} {ps : List Extent}
    (hps : ps ∈ covers (points xs)) : cost f (choose f xs) ≤ cost f ps := by
  let leRel : List Extent → List Extent → Bool := fun a b => cost f a ≤ cost f b
  let S := (covers (points xs)).mergeSort leRel
  unfold choose
  change cost f (S.head?.getD []) ≤ cost f ps
  have hperm : S.Perm (covers (points xs)) := by
    dsimp [S]
    exact List.mergeSort_perm _ _
  have hsorted : S.Pairwise (fun a b => cost f a ≤ cost f b) := by
    dsimp [S]
    have hs := List.pairwise_mergeSort
      (le := leRel)
      (trans := fun a b c hab hbc => by
        dsimp [leRel] at hab hbc ⊢
        simp only [decide_eq_true_eq] at hab hbc ⊢
        exact Nat.le_trans hab hbc)
      (total := fun a b => by
        dsimp [leRel]
        rcases Nat.le_total (cost f a) (cost f b) with h | h
        · simp [h]
        · simp [h])
      (covers (points xs))
    simpa only [leRel, decide_eq_true_eq] using hs
  obtain ⟨q, hq⟩ := covers_nonempty (points xs)
  have hqS : q ∈ S := hperm.mem_iff.mpr hq
  have hpsS : ps ∈ S := hperm.mem_iff.mpr hps
  cases hS : S with
  | nil => simp [hS] at hqS
  | cons hd tl =>
    have hs' : (hd :: tl).Pairwise (fun a b => cost f a ≤ cost f b) := by simpa [hS] using hsorted
    have hhead : ∀ a' ∈ tl, cost f hd ≤ cost f a' := by
      intro a' ha'
      have hle' := (List.pairwise_cons.mp hs').1 a' ha'
      simpa only [leRel, decide_eq_true_eq] using hle'
    simp only [List.head?_cons, Option.getD_some]
    rcases List.mem_cons.mp (by simpa [hS] using hpsS) with hEq | htail
    · subst hd
      exact Nat.le_refl (cost f ps)
    · exact hhead _ htail

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_105f89a2b9
