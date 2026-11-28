import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_9fb3d8d43a
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem getLastD_reverse (x : Series) : x.reverse.getLast?.getD 0 = x.head?.getD 0 := by
  rw [List.getLast?_reverse]

theorem delta_append_singleton (x : Series) (a : Int) (hx : x ≠ []) :
    delta (x ++ [a]) = delta x ++ [a - x.getLast?.getD 0] := by
  induction x with
  | nil => contradiction
  | cons b bs ih =>
      cases bs with
      | nil => simp [delta, adj]
      | cons c cs =>
          have hne : (c :: cs) ≠ [] := by simp
          have hi := ih hne
          change (c - b) :: delta ((c :: cs) ++ [a]) =
            (c - b) :: (delta (c :: cs) ++ [a - (b :: c :: cs).getLast?.getD 0])
          rw [hi]
          simp [List.getLast?_cons]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_9fb3d8d43a
