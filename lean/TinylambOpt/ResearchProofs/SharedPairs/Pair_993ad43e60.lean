import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_993ad43e60
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.BitOccupancy

namespace V1
def gen : Nat → List (List Nat)
  | 0 => [[]]
  | n + 1 => let p := gen n; p ++ p.flatMap (fun xs => [0 :: xs, 1 :: xs, 63 :: xs, 64 :: xs, 65 :: xs])

def mask (xs : List Nat) : Nat :=
  xs.foldl (fun a x => a ||| 2 ^ (x % 64)) 0

theorem fold_or_shift (xs : List Nat) (p q : Nat) :
    xs.foldl (fun a x => a ||| 2 ^ (x % 64)) (p ||| q) =
      p ||| xs.foldl (fun a x => a ||| 2 ^ (x % 64)) q := by
  induction xs generalizing p q with
  | nil => simp
  | cons x xs ih =>
      simp only [List.foldl_cons]
      rw [show (p ||| q) ||| 2 ^ (x % 64) = p ||| (q ||| 2 ^ (x % 64)) by
        simp [Nat.or_assoc]]
      exact ih p (q ||| 2 ^ (x % 64))

theorem mask_append (a b : List Nat) : mask (a ++ b) = mask a ||| mask b := by
  unfold mask
  rw [List.foldl_append]
  rw [show (List.foldl (fun a x => a ||| 2 ^ (x % 64)) 0 a) =
      (List.foldl (fun a x => a ||| 2 ^ (x % 64)) 0 a ||| 0) by simp]
  rw [fold_or_shift]
  simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_993ad43e60
