import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_e49627e134
open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Atlas.JoinPlans.ReplyCycle

namespace V1
theorem support_any (n : Nat) (db : DB) (b : Bind) (src dst : Nat)
    (hs : src ∈ pattern.freeVars) (hd : dst ∈ pattern.freeVars) :
    support n db ⟨0, src, dst⟩ pattern b = support n db ⟨0, 0, 1⟩ pattern b := by
  have hsc : src = 1 ∨ src = 2 ∨ src = 3 ∨ src = 0 := by simpa [pattern] using hs
  have hdc : dst = 1 ∨ dst = 2 ∨ dst = 3 ∨ dst = 0 := by simpa [pattern] using hd
  simp [support, pattern, hsc, hdc]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_e49627e134
