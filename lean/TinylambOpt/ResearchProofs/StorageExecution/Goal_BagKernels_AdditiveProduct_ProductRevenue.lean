import TinylambOpt.ResearchProofs.SharedPairs.Pair_8cfbd637b9
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `AdditiveProduct.ProductRevenue` — `∀ a b, weighted bag (a,b) id = a.sum*b.length +
  b.sum*a.length`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_AdditiveProduct_ProductRevenue
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8cfbd637b9.V1 (mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_add_left count_eq_one_of_mem_nodup count_eraseDups_le_one count_flatMap dedup_weight_sum eraseDups_nodup sum_eq_of_nodup_mem sum_map_eq_count_head)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.AdditiveProduct

/-! ## Generic list lemmas -/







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


private theorem mem_expand_of_mem_keys (a b : List Nat) (k : Nat) :
    k ∈ bag.keys (a, b) → k ∈ bag.expand (a, b) := by
  intro h
  rw [show bag.keys (a, b) = a.eraseDups.flatMap (fun x => b.eraseDups.map (fun y => x + y)) by rfl] at h
  rw [List.mem_flatMap] at h
  rcases h with ⟨x, hx, hrest⟩
  rw [List.mem_map] at hrest
  rcases hrest with ⟨y, hy, hxy⟩
  rw [show bag.expand (a, b) = a.flatMap (fun x => b.map (fun y => x + y)) by rfl]
  rw [List.mem_flatMap]
  refine ⟨x, ?_, ?_⟩
  · exact List.mem_eraseDups.mp hx
  · rw [List.mem_map]
    refine ⟨y, ?_, ?_⟩
    · exact List.mem_eraseDups.mp hy
    · exact hxy

/-! ## Sum of the expanded Cartesian product -/

private theorem sum_shift (x : Nat) (b : List Nat) :
    (b.map fun y => x + y).sum = b.length * x + b.sum := by
  induction b with
  | nil => simp
  | cons y ys ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons]
      rw [ih]
      simp only [Nat.succ_mul]
      omega

private theorem expand_sum (a b : List Nat) :
    (bag.expand (a, b)).sum = a.sum * b.length + b.sum * a.length := by
  induction a with
  | nil => simp [bag]
  | cons x xs ih =>
      change (((b.map fun y => x + y) ++ bag.expand (xs, b)).sum) =
        (x :: xs).sum * b.length + b.sum * (x :: xs).length
      rw [List.sum_append, ih, sum_shift]
      simp only [List.sum_cons, List.length_cons]
      rw [Nat.add_mul]
      rw [Nat.mul_add]
      rw [Nat.mul_one]
      rw [Nat.mul_comm b.length x]
      omega

/-! ## Goal -/

theorem sound_ProductRevenue : ProductRevenue.Goal := by
  intro a b
  let f : Nat → Nat := id
  let m : Nat → Nat := fun k => bag.mass (a, b) k
  change ((bag.keys (a, b)).eraseDups.map fun k => m k * f k).sum =
    a.sum * b.length + b.sum * a.length

  have hswap : ((bag.keys (a, b)).eraseDups.map fun k => m k * f k).sum =
      ((bag.expand (a, b)).eraseDups.map fun k => m k * f k).sum := by
    apply sum_eq_of_nodup_mem
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d
      rw [List.mem_eraseDups, List.mem_eraseDups]
      constructor
      · exact mem_expand_of_mem_keys a b d
      · exact mem_keys_of_mem_expand a b d

  have hmass : ((bag.expand (a, b)).eraseDups.map fun k => m k * f k).sum =
      ((bag.expand (a, b)).map f).sum := by
    rw [← dedup_weight_sum f (bag.expand (a, b))]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    dsimp [m]
    rw [count_expand_eq_mass]

  calc
    ((bag.keys (a, b)).eraseDups.map fun k => m k * f k).sum
        = ((bag.expand (a, b)).eraseDups.map fun k => m k * f k).sum := hswap
    _ = ((bag.expand (a, b)).map f).sum := hmass
    _ = a.sum * b.length + b.sum * a.length := by
        simpa [f] using expand_sum a b

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_AdditiveProduct_ProductRevenue
