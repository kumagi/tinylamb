import TinylambOpt.ResearchProofs.SharedPairs.Pair_d8c49fcc38
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_0588529c35
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d8c49fcc38.V1 (lo)
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters.Drawdown
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem lo_append (a b : List Nat) (ha : a ≠ []) (hb : b ≠ []) :
    lo (a ++ b) = min (lo a) (lo b) := by
  cases a with
  | nil => contradiction
  | cons x xs =>
      simp only [lo, List.cons_append, List.min?_cons', Option.getD_some]
      rw [List.foldl_append]
      rw [List.foldl_min_eq_min hb]
      simp [List.min?_eq_some_min hb]

theorem lo_cons_ne (x : Nat) (xs : List Nat) (hxs : xs ≠ []) :
    lo (x :: xs) = min x (lo xs) := by
  cases h : xs.min? with
  | none =>
      have : xs = [] := by cases xs <;> simp_all
      contradiction
  | some m => simp [lo, List.min?_cons, h]

theorem sub_min (x a b : Nat) : x - min a b = max (x - a) (x - b) := by omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_0588529c35
