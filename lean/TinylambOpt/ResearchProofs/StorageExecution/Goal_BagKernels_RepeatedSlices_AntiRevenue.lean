import TinylambOpt.ResearchProofs.SharedPairs.Pair_fc9e82dc29
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_5632a43c24
import TinylambOpt.ResearchProofs.SharedPairs.Sig_880761421b

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `RepeatedSlices.AntiRevenue` — Compute revenue of all left rows whose key is absent
  on the right.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RepeatedSlices_AntiRevenue
open TinylambOpt.ResearchProofs.SharedPairs.Sig_880761421b.V1 (massFrom_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_5632a43c24.V1 (expand_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_fc9e82dc29.V1 (massFrom mem_drop_subset mem_expand_iff)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup count_eraseDups_le_one dedup_weight_sum eraseDups_nodup sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_filter_eq_sum_ite sum_map_eq_count_head sum_map_filter_eq)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.RepeatedSlices

/-! ## Generic list lemmas -/










/-! ## RepeatedSlices bag facts -/





private theorem massFrom_shift (i : Nat) (t : List Nat) (k : Nat) :
    massFrom (i + 1) t k = massFrom i t k + t.count k := by
  induction t generalizing i with
  | nil => simp [massFrom]
  | cons a tl ih =>
      rw [massFrom_cons, massFrom_cons, ih]
      rw [List.count_cons]
      by_cases h : a == k
      · simp [h]
        omega
      · simp [h]

private theorem mass_cons (a : Nat) (t : List Nat) (k : Nat) :
    bag.mass (a :: t) k = (if a == k then 1 else 0) + bag.mass t k + t.count k := by
  change massFrom 0 (a :: t) k = (if a == k then 1 else 0) + massFrom 0 t k + t.count k
  rw [massFrom_cons]
  have hshift : massFrom (0 + 1) t k = massFrom 0 t k + t.count k := massFrom_shift 0 t k
  rw [hshift]
  simp only [Nat.zero_add]
  omega


private theorem count_expand_eq_mass (xs : List Nat) (k : Nat) :
    (bag.expand xs).count k = bag.mass xs k := by
  induction xs with
  | nil => simp [bag]
  | cons a t ih =>
      rw [expand_cons]
      rw [List.count_append, ih]
      rw [mass_cons]
      rw [List.count_cons]
      omega

/-! ## Goal -/

theorem sound_AntiRevenue : AntiRevenue.Goal := by
  intro a c
  let f : Nat → Nat := fun k => if bag.mass c k == 0 then k else 0
  change ((a.eraseDups.map fun k => bag.mass a k * f k).sum) =
    ((bag.expand a).filter (fun x => !(bag.expand c).contains x)).sum

  -- The distinct keys of the representation and of the expansion agree.
  have hL : ((a.eraseDups.map fun k => bag.mass a k * f k).sum) =
      (((bag.expand a).eraseDups.map fun k => bag.mass a k * f k).sum) := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d hd hdnot
      have hdnotE : d ∉ bag.expand a := by
        intro hdE
        exact hdnot (List.mem_eraseDups.mpr hdE)
      have hz : bag.mass a d = 0 := by
        rw [← count_expand_eq_mass a d]
        exact List.count_eq_zero.mpr hdnotE
      simp [hz]
    · intro d hd hdnot
      have hdmem : d ∈ a := (mem_expand_iff a d).1 (List.mem_eraseDups.mp hd)
      exact (hdnot (List.mem_eraseDups.mpr hdmem)).elim
  rw [hL]

  -- Regroup the expansion by its histogram; its multiplicity equals the mass.
  have hD0 := dedup_weight_sum f (bag.expand a)
  have hD : (((bag.expand a).eraseDups.map fun k => bag.mass a k * f k).sum) =
      ((bag.expand a).map f).sum := by
    rw [← hD0]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    rw [count_expand_eq_mass]
  rw [hD]

  -- The filter predicate is the same as the multiplicity-zero test.
  have hfilter : ((bag.expand a).filter
      (fun x => !(bag.expand c).contains x)).sum =
      ((bag.expand a).map
        (fun x => if (!(bag.expand c).contains x) = true then x else 0)).sum := by
    simpa using (sum_filter_eq_sum_ite (bag.expand a)
      (fun x => !(bag.expand c).contains x) (fun x : Nat => x))
  rw [hfilter]
  apply congrArg List.sum
  apply List.map_congr_left
  intro k hk
  have hmass_eq : (bag.mass c k = 0) ↔ k ∉ bag.expand c := by
    rw [← count_expand_eq_mass c k]
    exact List.count_eq_zero
  by_cases hzero : bag.mass c k = 0
  · have hnotmem : k ∉ bag.expand c := hmass_eq.mp hzero
    simp [f, hzero, hnotmem]
  · by_cases hmem : k ∈ bag.expand c
    · simp [f, hzero, hmem]
    · exact (hzero (hmass_eq.mpr hmem)).elim

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_RepeatedSlices_AntiRevenue
