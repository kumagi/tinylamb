import TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_e4cb5250d5
open TinylambOpt.ResearchGoals.ResourcePolicies.MorselRetirement

namespace V1
theorem readyIds_cons (rs : List Report) (start count : Nat) (h : (lookup rs start).isSome = true) :
    readyIds rs start (count + 1) = start :: readyIds rs (start + 1) count := by
  unfold readyIds
  rw [← List.range'_eq_map_range (s := start) (n := count + 1)]
  rw [← List.range'_eq_map_range (s := start + 1) (n := count)]
  rw [List.range'_succ]
  simp [h]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_e4cb5250d5
