import TinylambOpt.ResearchProofs.SharedPairs.Pair_d7e1f87377
import TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys

/-! A decoded component consumes exactly one encoded field.

The eight-byte block decoder reads one canonical field, including continuation
markers, and stops before the following compound-index bytes. SQL execution
may concatenate distinct VARCHAR fields in a compound key without letting one
component consume another. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_BinaryKeySelfDelimiting
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d7e1f87377.V1 (groups_body_aux groups_cont groups_short_none)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys





theorem sound : BinaryKeySelfDelimiting.Goal := by
  intro s tail
  dsimp [decode, encode]
  exact groups_body_aux s.length true s rfl (by intro h; cases h) tail
end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_BinaryKeySelfDelimiting
