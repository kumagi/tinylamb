import TinylambOpt.ResearchProofs.SharedPairs.Pair_0b525cf8d6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_7e86920f6c
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `GiniDistance.SortedWeights` — `∀ x, measure x = (x.mergeSort.zipIdx.map (fun (v,i)
  => (2*(i:Int)+1-size x)*v)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_GiniDistance_SortedWeights
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0b525cf8d6.V1 (distance_symm)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7e86920f6c.V1 (distance_of_le measure_cons pairs_cons rowsOf smallPool sum_map_add sum_map_const sum_map_sub_const zipIdx_succ)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.GiniDistance

/-! ### Exhaustive sanity check on small inputs -/



#eval (rowsOf 4 smallPool).all (fun x =>
  decide (measure x =
    (x.mergeSort.zipIdx.map (fun (v, i) => (2 * (i : Int) + 1 - size x) * v)).sum))

/-! ### List algebra -/






private theorem map_sum_of_perm {α : Type} (f : α → Int) {xs ys : List α}
    (h : xs.Perm ys) : (xs.map f).sum = (ys.map f).sum := by
  induction h with
  | nil => rfl
  | cons a p ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [ih]
  | swap a b l =>
      simp only [List.map_cons, List.sum_cons]
      omega
  | trans p₁ p₂ ih₁ ih₂ => exact ih₁.trans ih₂

/-! ### Absolute deviation -/




/-! ### Permutation invariance of the pairwise sum -/

private theorem measure_swap (a b : Int) (ys : Series) :
    GiniDistance.measure (b :: a :: ys) = GiniDistance.measure (a :: b :: ys) := by
  rw [measure_cons b (a :: ys), measure_cons a ys,
    measure_cons a (b :: ys), measure_cons b ys]
  simp only [List.map_cons, List.sum_cons]
  rw [distance_symm b a]
  omega

private theorem measure_of_perm {x y : Series} (h : x.Perm y) :
    GiniDistance.measure x = GiniDistance.measure y := by
  induction h with
  | nil => rfl
  | cons a p ih =>
      rw [measure_cons, measure_cons, ih, map_sum_of_perm (fun b => distance a b) p]
  | swap a b l => exact measure_swap a b l
  | trans p₁ p₂ ih₁ ih₂ => exact ih₁.trans ih₂

/-! ### The closed form on a sorted list -/

private def weighted (off : Nat) (n : Int) (y : Series) : Int :=
  (y.zipIdx off).map (fun (v, i) => (2 * (i : Int) + 1 - n) * v) |>.sum

private theorem weighted_cons (off : Nat) (n : Int) (a : Int) (ys : Series) :
    weighted off n (a :: ys) =
      (2 * (off : Int) + 1 - n) * a + weighted (off + 1) n ys := by
  unfold weighted
  rw [List.zipIdx_cons]
  simp only [List.map_cons, List.sum_cons]

private theorem weighted_shift : ∀ (ys : Series) (off : Nat) (n : Int),
    weighted (off + 1) (n + 1) ys = weighted off n ys + ys.sum
  | [], _, _ => by simp [weighted]
  | a :: ys, off, n => by
      rw [weighted_cons, weighted_cons, weighted_shift ys (off + 1) n]
      simp only [List.sum_cons]
      grind

private theorem weighted_one_succ (ys : Series) :
    weighted 1 ((size ys : Int) + 1) ys = weighted 0 (size ys) ys + ys.sum := by
  exact weighted_shift ys 0 (size ys)

private theorem sorted_identity (y : Series) :
    y.Pairwise (fun a b : Int => a ≤ b) →
    GiniDistance.measure y = weighted 0 (size y) y := by
  induction y with
  | nil =>
      intro hp
      simp [GiniDistance.measure, weighted, pairs]
  | cons a ys ih =>
      intro hp
      have hp' := List.pairwise_cons.mp hp
      have ihys := ih hp'.2
      have hdist : (ys.map (fun b => distance a b)).sum =
          (ys.map (fun b => b - a)).sum := by
        apply congrArg List.sum
        apply List.map_congr_left
        intro b hb
        exact distance_of_le a b (hp'.1 b hb)
      rw [measure_cons, hdist, ihys]
      rw [weighted_cons]
      have hlen : size (a :: ys) = (size ys : Int) + 1 := by simp [size]
      rw [hlen, weighted_one_succ, sum_map_sub_const]
      simp [size]
      grind

/-! ### Main theorem -/

theorem sound_GiniDistance_SortedWeights : GiniDistance.SortedWeights.Goal := by
  intro x
  let le : Int → Int → Bool := fun a b => a ≤ b
  have hperm : x.mergeSort.Perm x := by
    simpa [le] using List.mergeSort_perm x le
  have hsorted : x.mergeSort.Pairwise (fun a b : Int => a ≤ b) := by
    have h := List.pairwise_mergeSort (le := le)
      (by
        intro a b c hab hbc
        simp [le] at hab hbc ⊢
        omega)
      (by
        intro a b
        by_cases h : a ≤ b
        · simp [le, h]
        · have h' : b ≤ a := by omega
          simp [le, h, h'])
      x
    simpa [le] using h
  have hlen : x.mergeSort.length = x.length := hperm.length_eq
  have hsize : size x.mergeSort = size x := by
    unfold size
    rw [hlen]
  have h3 : weighted 0 (size x.mergeSort) x.mergeSort =
      (x.mergeSort.zipIdx.map (fun (v, i) => (2 * (i : Int) + 1 - size x) * v)).sum := by
    unfold weighted
    rw [hsize]
  exact (measure_of_perm hperm).symm.trans ((sorted_identity x.mergeSort hsorted).trans h3)

end TinylambOpt.ResearchProofs.Atlas.Goal_GiniDistance_SortedWeights
