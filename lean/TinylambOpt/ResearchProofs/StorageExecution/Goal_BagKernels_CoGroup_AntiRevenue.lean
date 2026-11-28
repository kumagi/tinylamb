import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `CoGroup.AntiRevenue` — Compute revenue of all left rows whose key is absent on the
  right.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_CoGroup_AntiRevenue
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup count_eraseDups_le_one count_flatMap dedup_weight_sum eraseDups_nodup sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_filter_eq_sum_ite sum_map_eq_count_head sum_map_filter_eq)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup

/-! ## Generic list lemmas -/










/-! ## CoGroup bag facts -/


private theorem count_filter_eq (b : List Nat) (x k : Nat) :
    (b.filter (fun y => y == x)).count k = if x == k then b.count k else 0 := by
  by_cases h : x == k
  · have hxk : x = k := beq_iff_eq.mp h
    subst x
    simp
  · have hz : (b.filter (fun y => y == x)).count k = 0 := by
      rw [List.count_eq_zero]
      intro hm
      have hmem := (List.mem_filter.mp hm).2
      have hxk : x = k := (beq_iff_eq.mp hmem).symm
      exact h (beq_iff_eq.mpr hxk)
    rw [hz]
    simp [h]

private theorem sum_count_constant (a : List Nat) (b : List Nat) (k : Nat) :
    (a.map fun x => if x == k then b.count k else 0).sum = a.count k * b.count k := by
  induction a with
  | nil => simp
  | cons x xs ih =>
      by_cases hx : x == k
      · have hxk : x = k := beq_iff_eq.mp hx
        subst x
        simp only [List.map_cons, List.sum_cons]
        rw [ih]
        simp
        rw [Nat.succ_mul]
        omega
      · simp only [List.map_cons, List.sum_cons]
        rw [ih]
        simp [List.count_cons, hx]

private theorem count_expand_eq_mass (a b : List Nat) (k : Nat) :
    (bag.expand (a, b)).count k = bag.mass (a, b) k := by
  rw [show bag.expand (a, b) = a.flatMap (fun x => b.filter (fun y => y == x)) by rfl]
  rw [count_flatMap]
  change (a.map fun x => (b.filter (fun y => y == x)).count k).sum = a.count k * b.count k
  rw [show (a.map fun x => (b.filter (fun y => y == x)).count k) =
       (a.map fun x => if x == k then b.count k else 0) by
       apply List.map_congr_left
       intro x hx
       exact count_filter_eq b x k]
  exact sum_count_constant a b k

private theorem mem_keys_of_mem_expand (a b : List Nat) (k : Nat) :
    k ∈ bag.expand (a, b) → k ∈ bag.keys (a, b) := by
  intro h
  rw [show bag.expand (a, b) = a.flatMap (fun x => b.filter (fun y => y == x)) by rfl] at h
  rw [List.mem_flatMap] at h
  rcases h with ⟨x, hx, hrest⟩
  have hxk : x = k := (beq_iff_eq.mp (List.mem_filter.mp hrest).2).symm
  subst x
  rw [show bag.keys (a, b) = a by rfl]
  exact hx

private theorem mass_zero_of_not_mem_expand (a b : List Nat) (k : Nat)
    (h : k ∉ bag.expand (a, b)) : bag.mass (a, b) k = 0 := by
  rw [← count_expand_eq_mass a b k]
  exact List.count_eq_zero.mpr h

/-! ## Goal -/

theorem sound_AntiRevenue : AntiRevenue.Goal := by
  intro a c
  rcases a with ⟨a₁, a₂⟩
  rcases c with ⟨c₁, c₂⟩
  let f : Nat → Nat := fun k => if bag.mass (c₁, c₂) k == 0 then k else 0
  change ((bag.keys (a₁, a₂)).eraseDups.map fun k => bag.mass (a₁, a₂) k * f k).sum =
    ((bag.expand (a₁, a₂)).filter (fun x => !(bag.expand (c₁, c₂)).contains x)).sum

  -- The two distinct-key supports agree wherever the multiplicity is nonzero.
  have hL : ((bag.keys (a₁, a₂)).eraseDups.map fun k => bag.mass (a₁, a₂) k * f k).sum =
      ((bag.expand (a₁, a₂)).eraseDups.map fun k => bag.mass (a₁, a₂) k * f k).sum := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d hd hdnot
      have hdnotE : d ∉ bag.expand (a₁, a₂) := by
        intro hdE
        exact hdnot (List.mem_eraseDups.mpr hdE)
      simp [mass_zero_of_not_mem_expand a₁ a₂ d hdnotE]
    · intro d hd hdnot
      exfalso
      exact hdnot (List.mem_eraseDups.mpr (mem_keys_of_mem_expand a₁ a₂ d (List.mem_eraseDups.mp hd)))
  rw [hL]

  -- Regroup by multiplicity: multiplicity equals the count in the expansion.
  have hD0 := dedup_weight_sum f (bag.expand (a₁, a₂))
  have hD : ((bag.expand (a₁, a₂)).eraseDups.map fun k => bag.mass (a₁, a₂) k * f k).sum =
      ((bag.expand (a₁, a₂)).map f).sum := by
    rw [← hD0]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    rw [count_expand_eq_mass]
  rw [hD]

  -- The multiplicity of a key on the right is zero exactly when it is absent
  -- from the right expansion, so the `if` guards coincide pointwise.
  have hfilter : ((bag.expand (a₁, a₂)).filter
      (fun x => !(bag.expand (c₁, c₂)).contains x)).sum =
      ((bag.expand (a₁, a₂)).map
        (fun x => if (!(bag.expand (c₁, c₂)).contains x) = true then x else 0)).sum := by
    simpa using (sum_filter_eq_sum_ite (bag.expand (a₁, a₂))
      (fun x => !(bag.expand (c₁, c₂)).contains x) (fun x : Nat => x))
  rw [hfilter]
  apply congrArg List.sum
  apply List.map_congr_left
  intro k hk
  have hmass_eq : (bag.mass (c₁, c₂) k = 0) ↔ k ∉ bag.expand (c₁, c₂) := by
    rw [← count_expand_eq_mass c₁ c₂ k]
    exact List.count_eq_zero
  by_cases hzero : bag.mass (c₁, c₂) k = 0
  · have hnotmem : k ∉ bag.expand (c₁, c₂) := hmass_eq.mp hzero
    simp [f, hzero, hnotmem]
  · by_cases hmem : k ∈ bag.expand (c₁, c₂)
    · simp [f, hzero, hmem]
    · exact (hzero (hmass_eq.mpr hmem)).elim

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_CoGroup_AntiRevenue
