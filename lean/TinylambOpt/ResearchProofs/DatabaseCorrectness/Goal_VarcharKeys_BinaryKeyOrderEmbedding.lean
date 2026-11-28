import TinylambOpt.ResearchProofs.SharedPairs.Pair_209f5eb6e2
import TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys
import TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharOrderLemmas

/-! Unsigned byte order survives VARCHAR encoding.

The block-wise order lemma says that appending any suffixes to two encoded
fields compares exactly as the raw fields (with equality only when both
fields and both suffixes agree). With empty suffixes this is precisely the
index order of the source bytes, so SQL range bounds can be applied directly
to the binary memcomparable key. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_BinaryKeyOrderEmbedding
open TinylambOpt.ResearchProofs.SharedPairs.Pair_209f5eb6e2.V1 (encode_append_eq_iff encode_append_lt_iff)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.VarcharKeys
open TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharOrderLemmas



theorem sound : BinaryKeyOrderEmbedding.Goal := by
  intro a b
  have h := encode_append_lt_iff a b ([] : List UInt8) []
  simp at h
  exact h

end TinylambOpt.ResearchProofs.DatabaseCorrectness.VarcharKeys_BinaryKeyOrderEmbedding
