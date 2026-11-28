import TinylambOpt.ResearchProofs.StorageExecution.SE_OrderedFooters_Common

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_12398e976b

namespace V1
theorem getD_last_snoc (l : List Nat) (y : Nat) :
    ((l ++ [y]).getLast? : Option Nat).getD 0 = y := by
  have h1 : ((l ++ [y]).getLast? : Option Nat) = (some y).or (l.getLast? : Option Nat) := by
    rw [List.getLast?_append]
    have h0 : (([y] : List Nat).getLast? : Option Nat) = some y := rfl
    rw [h0]
  have h2 : ((some y).or (l.getLast? : Option Nat) : Option Nat) = some y := rfl
  have h3 : ((some y : Option Nat).getD 0 : Nat) = y := rfl
  rw [h1, h2, h3]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_12398e976b
