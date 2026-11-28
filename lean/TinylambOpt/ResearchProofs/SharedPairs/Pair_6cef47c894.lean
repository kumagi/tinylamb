import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_6cef47c894
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

namespace V1
theorem replicate_singleton_flatten (v n : Nat) :
    (List.replicate n [v]).flatten = List.replicate n v := by
  induction n with
  | zero => simp
  | succ n => simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_6cef47c894
