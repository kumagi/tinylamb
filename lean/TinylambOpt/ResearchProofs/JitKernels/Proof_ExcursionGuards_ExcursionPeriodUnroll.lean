import TinylambOpt.ResearchProofs.SharedPairs.Pair_08eab58778
import TinylambOpt.ResearchGoals.JitKernels.ExcursionGuards

/-!
Repeating a vector `n + 1` times makes the prefix path of each period the
previous path shifted by the period's net change, so the global maximum is the
period's own `high` lifted by the positive accumulated drift:
`high ((replicate (n+1) xs).flatten) = high xs + max 0 (n * xs.sum)`. The
proof rewrites the flatten of the successor replication as `F(n) ++ xs`, applies
the concat extremum identity `high (a++b) = max (high a) (a.sum + high b)`,
and finishes the resulting `max` arithmetic by a case split on the sign of the
drift (where nonlinear `omega` steps become exact `Int.mul_nonneg`/
`Int.mul_nonpos` bounds). SQL execution may therefore unroll vector iterations
under one period guard plus a drift check.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.JitKernels.ExcursionGuards_ExcursionPeriodUnroll
open TinylambOpt.ResearchProofs.SharedPairs.Pair_08eab58778.V1 (add_sum_mem_scanl foldl_sum high_append mem_path_append_left mem_path_append_right mem_path_append_split mem_path_shift path_append_form path_shift some_max)
open TinylambOpt.ResearchGoals.JitKernels.ExcursionGuards











private theorem sum_flatten (xs : List Int) :
    ∀ n : Nat, ((List.replicate n xs).flatten).sum = (n : Int) * xs.sum := by
  intro n
  induction n with
  | zero => simp
  | succ k ih =>
    rw [List.replicate_succ, List.flatten_cons, List.sum_append, ih]
    simp only [Int.natCast_add_one, Int.add_mul, Int.one_mul]
    omega

theorem sound : ExcursionPeriodUnroll.Goal := by
  intro xs n
  induction n with
  | zero =>
    rw [List.replicate_succ, List.replicate_zero, List.flatten_cons,
      List.flatten_nil, List.append_nil]
    simp
  | succ k ih =>
    have hflat : (List.replicate (k + 1 + 1) xs).flatten =
        xs ++ (List.replicate (k + 1) xs).flatten := by
      rw [List.replicate_succ, List.flatten_cons]
    rw [hflat, high_append, ih]
    rw [show ((k + 1 : Nat) : Int) * xs.sum = (k : Int) * xs.sum + xs.sum from by
      simp only [Int.natCast_add_one, Int.add_mul, Int.one_mul]]
    rcases Int.le_total xs.sum 0 with hS | hS
    · have hp : (k : Int) * xs.sum ≤ 0 :=
        Int.mul_nonpos_of_nonneg_of_nonpos (by omega) hS
      have hpq : (k : Int) * xs.sum + xs.sum ≤ 0 := by omega
      rw [Int.max_eq_left hp, Int.max_eq_left hpq]
      rw [Int.add_zero, Int.max_eq_left (by omega : xs.sum + high xs ≤ high xs)]
    · have hp : 0 ≤ (k : Int) * xs.sum :=
        Int.mul_nonneg (by omega) hS
      have hpq : 0 ≤ (k : Int) * xs.sum + xs.sum := by omega
      rw [Int.max_eq_right hp, Int.max_eq_right hpq]
      rw [Int.max_eq_right (by omega :
        high xs ≤ xs.sum + (high xs + (k : Int) * xs.sum))]
      omega

end TinylambOpt.ResearchProofs.JitKernels.ExcursionGuards_ExcursionPeriodUnroll
