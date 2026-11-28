
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_e1752afaa2

namespace V1
theorem scanl_head (acc : Int) (l : List Int) :
    l.scanl (·+·) acc = acc :: (l.scanl (·+·) acc).drop 1 := by
  induction l with
  | nil => rfl
  | cons d t ih => rw [List.scanl_cons]; rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_e1752afaa2
