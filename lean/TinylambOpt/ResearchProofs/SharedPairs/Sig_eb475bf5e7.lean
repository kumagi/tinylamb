import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_eb475bf5e7
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

namespace V1
theorem flatten_set (ps : List (List Nat)) (i : Nat) (xs : List Nat) (hi : i < ps.length) :
    (ps.set i xs).flatten = (ps.take i).flatten ++ (xs ++ (ps.drop (i + 1)).flatten) := by
  induction ps generalizing i with
  | nil => simp at hi
  | cons p ps ih =>
      cases i with
      | zero => simp
      | succ i =>
          simp at hi ⊢
          simpa [List.append_assoc] using ih i hi

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_eb475bf5e7
