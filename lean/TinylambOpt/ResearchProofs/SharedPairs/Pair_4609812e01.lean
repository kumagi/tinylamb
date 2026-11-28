import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_4609812e01
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.BitOccupancy

namespace V1
theorem foldl_or (xs : List Nat) (init : Nat) :
    xs.foldl (fun a x => a ||| 2 ^ (x % 64)) init =
      init ||| xs.foldl (fun a x => a ||| 2 ^ (x % 64)) 0 := by
  induction xs generalizing init with
  | nil => simp
  | cons x xs ih =>
      simp only [List.foldl_cons]
      rw [ih (init ||| 2 ^ (x % 64))]
      simp [ih (2 ^ (x % 64)), Nat.or_assoc]

theorem stitch_agg : stitch agg := by
  intro a b
  change (a.length + b.length,
      a.foldl (fun acc x => acc ||| 2 ^ (x % 64)) 0 |||
        b.foldl (fun acc x => acc ||| 2 ^ (x % 64)) 0) =
    ((a ++ b).length, (a ++ b).foldl (fun acc x => acc ||| 2 ^ (x % 64)) 0)
  simp only [List.length_append]
  congr 1
  rw [List.foldl_append]
  exact (foldl_or b (a.foldl (fun acc x => acc ||| 2 ^ (x % 64)) 0)).symm

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_4609812e01
