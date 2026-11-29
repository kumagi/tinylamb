import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_6a72ad9e75
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones.CappedPair

namespace V1
theorem soundInterval_capped : soundInterval kernel := by
  intro t a b x y hax hby
  simp only [inside] at hax hby ⊢
  dsimp [kernel]
  constructor <;> omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_6a72ad9e75
