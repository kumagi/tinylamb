import TinylambOpt.ResearchProofs.SharedPairs.Pair_c2baff094b
import TinylambOpt.ResearchGoals.Atlas.TextExecution

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_0ce965de83
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c2baff094b.V1 (filter_take_length)
open TinylambOpt.ResearchGoals.Atlas.TextExecution
open TinylambOpt.ResearchGoals.Atlas.TextExecution.Wavelet

namespace V1
theorem filter_take_drop (p : Nat → Bool) (l w : Nat) (xs : List Nat) :
    ((xs.drop l).take w).filter p =
      ((xs.filter p).drop (((xs.take l).filter p).length)).take
        (((xs.drop l).take w).filter p).length := by
  induction xs generalizing l w with
  | nil => simp
  | cons x xs ih =>
      cases l with
      | zero => simpa using filter_take_length p w (x::xs)
      | succ l =>
          cases hp : p x
          · simpa [hp, List.take_succ_cons, List.drop_succ_cons] using ih l w
          · simpa [hp, List.take_succ_cons, List.drop_succ_cons] using ih l w

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_0ce965de83
