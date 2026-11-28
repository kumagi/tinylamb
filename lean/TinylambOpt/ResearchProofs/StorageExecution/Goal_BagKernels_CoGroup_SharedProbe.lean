import TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_fd022ef234

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `CoGroup.SharedProbe` — `∀ a b c, weighted bag (a,b) (fun k => c.count k) = weighted
  bag (b,c) (fun k => a.count k)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_CoGroup_SharedProbe
open TinylambOpt.ResearchProofs.SharedPairs.Sig_fd022ef234.V1 (sum_map_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959.V1 (dedup_weight_sum sum_map_eq_count_head)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.CoGroup

/-! ## Generic list lemmas -/



/-! ## Triple-count sum identity -/

private theorem count_cons_map_sum (x : Nat) (xs b : List Nat) (f : Nat → Nat) :
    (b.map fun k => (x :: xs).count k * f k).sum =
      b.count x * f x + (b.map fun k => xs.count k * f k).sum := by
  induction b with
  | nil => simp
  | cons y ys ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [ih]
      by_cases h : y == x
      · have hyx : y = x := beq_iff_eq.mp h
        subst y
        simp [List.count_cons, Nat.add_mul, Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]
      · have hxy : (x == y) = false := Bool.eq_false_of_ne_true (by
          intro hh
          exact h (beq_iff_eq.mpr (beq_iff_eq.mp hh).symm))
        simp [List.count_cons, h, hxy, Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]


private theorem triple_sum (a b c : List Nat) :
    (a.map fun k => b.count k * c.count k).sum =
      (b.map fun k => a.count k * c.count k).sum := by
  induction a with
  | nil => simp [sum_map_zero]
  | cons x xs ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [ih]
      rw [count_cons_map_sum x xs b c.count]

/-! ## Goal -/

-- Sanity check: both sides agree on a small instance.
#eval (weighted bag ([1, 2, 2, 3], [2, 3, 3, 4]) (fun k => [3, 3, 1].count k),
      weighted bag ([2, 3, 3, 4], [3, 3, 1]) (fun k => [1, 2, 2, 3].count k))

theorem sound_SharedProbe : SharedProbe.Goal := by
  intro a b c
  unfold weighted bag
  simp only [Prod.fst]
  calc
    (a.eraseDups.map fun k => (a.count k * b.count k) * c.count k).sum =
        (a.eraseDups.map fun k => a.count k * (b.count k * c.count k)).sum := by
          apply congrArg List.sum
          apply List.map_congr_left
          intro k hk
          rw [Nat.mul_assoc]
    _ = (a.map fun k => b.count k * c.count k).sum :=
          dedup_weight_sum (fun k => b.count k * c.count k) a
    _ = (b.map fun k => a.count k * c.count k).sum :=
          triple_sum a b c
    _ = (b.map fun k => c.count k * a.count k).sum := by
          apply congrArg List.sum
          apply List.map_congr_left
          intro k hk
          rw [Nat.mul_comm (a.count k) (c.count k)]
    _ = (b.eraseDups.map fun k => b.count k * (c.count k * a.count k)).sum := by
          symm
          exact dedup_weight_sum (fun k => c.count k * a.count k) b
    _ = (b.eraseDups.map fun k => (b.count k * c.count k) * a.count k).sum := by
          apply congrArg List.sum
          apply List.map_congr_left
          intro k hk
          rw [Nat.mul_assoc]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_CoGroup_SharedProbe
