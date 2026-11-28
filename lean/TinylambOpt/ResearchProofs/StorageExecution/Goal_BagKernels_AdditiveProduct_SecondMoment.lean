import TinylambOpt.ResearchProofs.SharedPairs.Pair_8cfbd637b9
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `AdditiveProduct.SecondMoment` — `∀ a b, weighted bag (a,b) (fun x => x*x) =
  b.length*(a.map (fun x => x*x)).sum+2*a.sum*b.sum+a.length*(b.map (fun x =>
  x*x)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_AdditiveProduct_SecondMoment
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8cfbd637b9.V1 (mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_add_left count_eq_one_of_mem_nodup count_eraseDups_le_one count_flatMap dedup_weight_sum eraseDups_nodup sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_map_eq_count_head sum_map_filter_eq)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.AdditiveProduct

/-! ## Generic list lemmas -/









/-! ## Arithmetic and counting lemmas -/

private theorem sq_add (x y : Nat) : (x + y) * (x + y) = x * x + 2 * (x * y) + y * y := by
  rw [Nat.add_mul, Nat.mul_add, Nat.mul_add]
  rw [Nat.mul_comm y x]
  omega

private theorem sum_sq_shift (x : Nat) (b : List Nat) :
    ((b.map fun y => x + y).map fun z => z * z).sum =
      b.length * (x * x) + 2 * (x * b.sum) + (b.map fun y => y * y).sum := by
  induction b with
  | nil => simp
  | cons y ys ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons]
      rw [sq_add]
      rw [ih]
      simp only [Nat.add_mul, Nat.mul_add]
      omega



/-! ## AdditiveProduct bag facts -/

private theorem mass_eq_sum (a b : List Nat) (k : Nat) :
    bag.mass (a, b) k = (a.map fun x => if x ≤ k then b.count (k - x) else 0).sum := by
  change (a.eraseDups.map fun x => if x ≤ k then a.count x * b.count (k - x) else 0).sum =
    (a.map fun x => if x ≤ k then b.count (k - x) else 0).sum
  rw [show (a.eraseDups.map fun x => if x ≤ k then a.count x * b.count (k - x) else 0) =
       (a.eraseDups.map fun x => a.count x * (if x ≤ k then b.count (k - x) else 0)) by
       apply List.map_congr_left
       intro x hx
       by_cases hle : x ≤ k <;> simp [hle]]
  rw [dedup_weight_sum]

private theorem count_expand_eq_mass (a b : List Nat) (k : Nat) :
    (bag.expand (a, b)).count k = bag.mass (a, b) k := by
  rw [show bag.expand (a, b) = a.flatMap (fun x => b.map (fun y => x + y)) by rfl]
  rw [count_flatMap]
  rw [mass_eq_sum]
  apply congrArg List.sum
  apply List.map_congr_left
  intro x hx
  rw [count_add_left]


private theorem mass_zero_of_not_mem_expand (a b : List Nat) (k : Nat)
    (h : k ∉ bag.expand (a, b)) : bag.mass (a, b) k = 0 := by
  rw [← count_expand_eq_mass]
  exact List.count_eq_zero.mpr h

private theorem expand_moment (a b : List Nat) :
    ((bag.expand (a, b)).map fun z => z * z).sum =
      b.length * (a.map fun x => x * x).sum + 2 * (a.sum * b.sum) +
        a.length * (b.map fun y => y * y).sum := by
  induction a with
  | nil =>
      rw [show bag.expand ([], b) = [] by rfl]
      simp
  | cons x xs ih =>
      rw [show bag.expand (x :: xs, b) = (b.map fun y => x + y) ++ bag.expand (xs, b) by rfl]
      simp only [List.map_append, List.sum_append]
      rw [sum_sq_shift]
      rw [ih]
      simp only [List.map_cons, List.sum_cons, List.length_cons]
      simp only [Nat.succ_mul, Nat.add_mul, Nat.mul_add]
      omega

/-! ## Goal -/

theorem sound_SecondMoment : SecondMoment.Goal := by
  intro a b
  rw [Nat.mul_assoc]
  let f : Nat → Nat := fun x => x * x
  let m : Nat → Nat := fun k => bag.mass (a, b) k
  change ((bag.keys (a, b)).eraseDups.map fun k => m k * f k).sum =
    b.length * (a.map fun x => x * x).sum + 2 * (a.sum * b.sum) +
      a.length * (b.map fun y => y * y).sum

  have hL : ((bag.keys (a, b)).eraseDups.map fun k => m k * f k).sum =
      ((bag.expand (a, b)).eraseDups.map fun k => m k * f k).sum := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d hd hdnot
      have hdnot' : d ∉ bag.expand (a, b) := by
        intro hdE
        exact hdnot (List.mem_eraseDups.mpr hdE)
      simp [m, mass_zero_of_not_mem_expand a b d hdnot']
    · intro d hd hdnot
      exfalso
      apply hdnot
      exact List.mem_eraseDups.mpr (mem_keys_of_mem_expand a b d (List.mem_eraseDups.mp hd))

  have hR : ((bag.expand (a, b)).eraseDups.map fun k => m k * f k).sum =
      ((bag.expand (a, b)).map f).sum := by
    rw [← dedup_weight_sum f (bag.expand (a, b))]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    dsimp [m]
    rw [count_expand_eq_mass]

  calc
    ((bag.keys (a, b)).eraseDups.map fun k => m k * f k).sum
        = ((bag.expand (a, b)).eraseDups.map fun k => m k * f k).sum := hL
    _ = ((bag.expand (a, b)).map f).sum := hR
    _ = b.length * (a.map fun x => x * x).sum + 2 * (a.sum * b.sum) +
        a.length * (b.map fun y => y * y).sum := by
          simpa [f] using expand_moment a b

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_AdditiveProduct_SecondMoment
