import TinylambOpt.ResearchProofs.SharedPairs.Pair_b6f9b742c0
import TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

/-!
A footer can guide sorted scans and key-range probes when its indexed summary is
consistent with the stored blocks.

Proved

- `PairSubsequence.ReversalComplement` — `∀ xs, (agg.reference xs).2.2 + (agg.reference
  xs.reverse).2.2 = xs.count 1 * xs.count 2`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_PairSubsequence_ReversalComplement
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b6f9b742c0.V1 (cross cross_append cross_cons zipIdx_shift)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09.V1 (gen)

open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.PairSubsequence

-- The third component of `agg.reference xs` counts ordered pairs (i < j)
-- with xs[i] = 1 and xs[j] = 2.  Reversing the list turns those into the
-- pairs (i > j) with xs[i] = 1 and xs[j] = 2, so the two counts add up to
-- every choice of a 1-position and a 2-position.




private theorem cross_append_single (xs : List Nat) (x : Nat) :
    cross (xs ++ [x]) = cross xs + xs.count 1 * (if x == 2 then 1 else 0) := by
  rw [cross_append]
  simp [cross, List.count_singleton]

-- Small-input sanity checks (lists over {0,1,2} of length at most 6).

private def probe (n : Nat) : Bool :=
  (gen n).all (fun xs => cross xs + cross xs.reverse == xs.count 1 * xs.count 2)

#eval probe 6
#guard probe 6

theorem sound_ReversalComplement : PairSubsequence.ReversalComplement.Goal := by
  intro xs
  change cross xs + cross xs.reverse = xs.count 1 * xs.count 2
  induction xs with
  | nil => simp [cross]
  | cons x xs ih =>
      rw [List.reverse_cons, cross_cons, cross_append_single, List.count_reverse]
      by_cases hx1 : x = 1
      · subst x
        simp [ih, Nat.add_mul, Nat.add_assoc, Nat.add_comm]
      · by_cases hx2 : x = 2
        · subst x
          simp [ih, Nat.mul_add, Nat.add_comm, Nat.add_left_comm]
        · simp [hx1, hx2, ih]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_OrderedFooters_PairSubsequence_ReversalComplement
