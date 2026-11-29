import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchProofs.SharedPairs.Sig_caa8ba4878

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `TileTranspose.Nonoverlap` — A writer may fill distinct bit cells concurrently.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_TileTranspose_Nonoverlap
open TinylambOpt.ResearchProofs.SharedPairs.Sig_caa8ba4878.V1 (injective_bits)

open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.TileTranspose

/-- The forward implication: a bit address determines (ordinal, significance). -/

theorem sound_Nonoverlap : TileTranspose.Nonoverlap.Goal := by
  intro n w i j a b hi hj ha hb
  constructor
  · exact injective_bits n w i j a b hi hj ha hb
  · rintro ⟨rfl, rfl⟩
    rfl

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_TileTranspose_Nonoverlap
