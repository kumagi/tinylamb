import TinylambOpt.ResearchProofs.SharedPairs.Pair_45c1508310
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `GiniDistance.Lipschitz` — `∀ x a b, ((measure (a::x)-measure (b::x)).natAbs:Int) ≤
  size x * distance a b`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_GiniDistance_Lipschitz
open TinylambOpt.ResearchProofs.SharedPairs.Pair_45c1508310.V1 (flatMap_map pairs_cons zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.GiniDistance




private theorem distance_symm (a b : Int) : distance a b = distance b a := by
  unfold distance
  rw [show b - a = -(a - b) by grind, Int.natAbs_neg]

private theorem distance_triangle (a b c : Int) :
    distance a c ≤ distance a b + distance b c := by
  unfold distance
  have h' := Int.natAbs_add_le (c - b) (b - a)
  have heq : c - a = (c - b) + (b - a) := by grind
  have hnat : (c - a).natAbs ≤ (b - a).natAbs + (c - b).natAbs := by
    rw [heq]
    simpa [Nat.add_comm] using h'
  exact_mod_cast hnat

private theorem sum_abs_le (xs : List Int) (f : Int → Int) (c : Int)
    (_hc : 0 ≤ c) (h : ∀ x ∈ xs, ((f x).natAbs : Int) ≤ c) :
    ((xs.map f).sum).natAbs ≤ (xs.length : Int) * c := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons]
      have hx := h x (by simp)
      have ht : ∀ y ∈ xs, ((f y).natAbs : Int) ≤ c := by
        intro y hy; exact h y (by simp [hy])
      have hi := ih ht
      have habs := Int.natAbs_add_le (f x) (xs.map f).sum
      have hx' : (f x).natAbs ≤ c := by exact_mod_cast hx
      have hi' : ((xs.map f).sum).natAbs ≤ (xs.length : Int) * c := by
        exact_mod_cast hi
      push_cast at habs hx' hi' ⊢
      have hlen : (↑xs.length + 1) * c = ↑xs.length * c + c := by grind
      rw [hlen]
      omega

private theorem sum_map_sub {α : Type} (xs : List α) (f g : α → Int) :
    (xs.map fun x => f x - g x).sum = (xs.map f).sum - (xs.map g).sum := by
  induction xs with
  | nil => simp
  | cons x xs ih => simp only [List.map_cons, List.sum_cons, ih]; omega

theorem sound_GiniDistance_Lipschitz : GiniDistance.Lipschitz.Goal := by
  intro x a b
  have hmeasure : ∀ c : Int,
      GiniDistance.measure (c :: x) =
        (x.map fun u => distance c u).sum + GiniDistance.measure x := by
    intro c
    simp only [GiniDistance.measure, pairs_cons, List.map_append, List.map_map,
      List.sum_append, Function.comp_def]
  rw [hmeasure, hmeasure]
  have hpoint : ∀ u ∈ x,
      ((distance a u - distance b u).natAbs : Int) ≤ distance a b := by
    intro u hu
    have h1 := distance_triangle a b u
    have h2 := distance_triangle b a u
    rw [distance_symm b a] at h2
    have hnon : 0 ≤ distance a b := Int.natCast_nonneg _
    by_cases hz : 0 ≤ distance a u - distance b u
    · rw [Int.natAbs_of_nonneg hz]
      omega
    · rw [show distance a u - distance b u = -(distance b u - distance a u) by grind,
        Int.natAbs_neg, Int.natAbs_of_nonneg (by omega : 0 ≤ distance b u - distance a u)]
      omega
  have h := sum_abs_le x (fun u => distance a u - distance b u) (distance a b)
    (Int.natCast_nonneg _) hpoint
  have hsimpl : (x.map fun u => distance a u).sum + GiniDistance.measure x -
      ((x.map fun u => distance b u).sum + GiniDistance.measure x) =
      (x.map fun u => distance a u - distance b u).sum := by
    calc
      (x.map fun u => distance a u).sum + GiniDistance.measure x -
          ((x.map fun u => distance b u).sum + GiniDistance.measure x)
          = (x.map fun u => distance a u).sum - (x.map fun u => distance b u).sum := by omega
      _ = (x.map fun u => distance a u - distance b u).sum := by rw [sum_map_sub]
  rw [hsimpl]
  simpa [size] using h

end TinylambOpt.ResearchProofs.Atlas.Goal_GiniDistance_Lipschitz
