import TinylambOpt.ResearchProofs.SharedPairs.Pair_6cf06ad0ae
import TinylambOpt.ResearchGoals.DatabaseCorrectness.ChunkSlices

/-! A slice containing only NULLs still carries the column collation, because
    comparison domain metadata travels with the chunk, not with payload bytes. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_NullSliceKeepsComparisonDomain
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6cf06ad0ae.V1 (rows_portion)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.ChunkSlices


theorem sound : NullSliceKeepsComparisonDomain.Goal := by
  intro c off n h
  rcases c with ⟨coll, column, positions⟩
  simp [slice, rows_portion]
  simpa [List.all_eq_true] using h

end TinylambOpt.ResearchProofs.DatabaseCorrectness.ChunkSlices.Goal_NullSliceKeepsComparisonDomain
