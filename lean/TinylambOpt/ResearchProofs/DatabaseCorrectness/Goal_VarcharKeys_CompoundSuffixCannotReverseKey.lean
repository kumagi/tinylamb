import TinylambOpt.ResearchProofs.SharedPairs.Pair_209f5eb6e2
import TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys
import TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharOrderLemmas

/-! A following field cannot reverse an unequal leading field.

Since encoded fields are self-delimiting and order-reflecting, the first
differing field decides a compound-key comparison regardless of the trailing
bytes. SQL execution may compare physical compound keys field by field without
letting a later component shadow an earlier inequality. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_CompoundSuffixCannotReverseKey
open TinylambOpt.ResearchProofs.SharedPairs.Pair_209f5eb6e2.V1 (encode_append_eq_iff encode_append_lt_iff)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys
open TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharOrderLemmas



theorem sound : CompoundSuffixCannotReverseKey.Goal := by
  intro a b x y hab
  have h := encode_append_lt_iff a b x y
  rw [h]
  simp [hab]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_CompoundSuffixCannotReverseKey
