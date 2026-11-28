import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_5261b4842a
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem drop_take_eq_take_drop {α : Type} (xs : List α) (i j : Nat) (hij : i ≤ j) :
    (xs.drop i).take (j - i) = (xs.take j).drop i := by
  induction xs generalizing i j with
  | nil => simp
  | cons x xs ih =>
      cases i with
      | zero => simp
      | succ i =>
        cases j with
        | zero => omega
        | succ j =>
          simp only [List.drop_succ_cons, List.take_succ_cons, Nat.succ_sub_succ]
          exact ih i j (by omega)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_5261b4842a
