import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_40216103d8
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones.Manhattan

namespace V1
theorem soundManhattan : soundInterval kernel := by
  intro t a b x y hax hby
  obtain ⟨haxlo, haxhi⟩ := hax
  obtain ⟨hblo, hbhi⟩ := hby
  simp only [inside, kernel, gapMin, gapMax, gap]
  constructor <;> omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_40216103d8
