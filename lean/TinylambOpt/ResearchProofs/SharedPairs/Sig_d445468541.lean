import TinylambOpt.ResearchProofs.SharedPairs.Pair_511c5df093
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_d445468541
open TinylambOpt.ResearchProofs.SharedPairs.Pair_511c5df093.V1 (mask)
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.BitOccupancy

namespace V1
theorem testBit_fold (xs : List Nat) (a j : Nat) :
    (xs.foldl (fun a x => a ||| 2 ^ (x % 64)) a).testBit j =
      (a.testBit j || xs.any (fun x => x % 64 == j)) := by
  induction xs generalizing a with
  | nil => simp
  | cons x xs ih =>
      simp only [List.foldl_cons, List.any_cons]
      rw [ih (a ||| 2 ^ (x % 64))]
      simp only [Nat.testBit_or, Nat.testBit_two_pow]
      by_cases h : x % 64 = j
      · simp [h]
      · have hb : (x % 64 == j) = false := by simp [h]
        rw [hb]
        simp [h]

theorem mask_testBit (xs : List Nat) (j : Nat) :
    (mask xs).testBit j = xs.any (fun x => x % 64 == j) := by
  simpa [mask] using testBit_fold xs 0 j

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_d445468541
