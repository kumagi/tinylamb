import TinylambOpt.ResearchProofs.SharedPairs.Pair_be2b2270d5
import TinylambOpt.ResearchProofs.SharedPairs.Pair_84ef79b75e
import TinylambOpt.ResearchGoals.JitKernels.PlanePredicates

/-!
The sum of all lanes can be accumulated from bitplane populations alone: each
set bit contributes its place value once per lane, and summing place values
reconstructs each lane exactly when lanes fit the frame width. This permits a
SUM aggregate without decoding individual residuals.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
namespace TinylambOpt.ResearchProofs.JitKernels.Goal_PlanePredicates_PlanePopcountSum
open TinylambOpt.ResearchProofs.SharedPairs.Pair_be2b2270d5.V1 (sum_bitValues)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_84ef79b75e.V1 (sum_map_add sum_zero_map)
open TinylambOpt.ResearchGoals.JitKernels.PlanePredicates




theorem sound : TinylambOpt.ResearchGoals.JitKernels.PlanePredicates.PlanePopcountSum.Goal := by
  intro xs w hxs
  induction xs with
  | nil =>
      change ((List.range w).map (fun j => (planes ([] : List Nat) j).count true * 2^j)).sum = 0
      simpa [planes] using sum_zero_map w
  | cons x xs ih =>
      have hxlt : x < 2^w := hxs x (by simp)
      have hxsin : ∀ y ∈ xs, y < 2^w := by
        intro y hy
        exact hxs y (by simp [hy])
      have ih' := ih hxsin
      have hbit := sum_bitValues x w hxlt
      have hdecomp :
          ((List.range w).map (fun j => ((planes (x :: xs) j).count true) * 2^j)).sum =
          ((List.range w).map (fun j => (if bit x j then 2^j else 0))).sum +
          ((List.range w).map (fun j => (weight xs j))).sum := by
        rw [← sum_map_add]
        apply congrArg List.sum
        apply List.map_congr_left
        intro j hj
        by_cases hb : bit x j <;>
          simp [planes, weight, List.count_cons, hb, Nat.mul_add, Nat.mul_comm, Nat.add_comm, Nat.add_left_comm]
      change ((List.range w).map (fun j => (planes (x :: xs) j).count true * 2^j)).sum = (x :: xs).sum
      rw [hdecomp, hbit, ih']
      simp

end TinylambOpt.ResearchProofs.JitKernels.Goal_PlanePredicates_PlanePopcountSum
