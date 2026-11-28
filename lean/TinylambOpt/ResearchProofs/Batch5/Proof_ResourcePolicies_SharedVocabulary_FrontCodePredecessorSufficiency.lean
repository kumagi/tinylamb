import TinylambOpt.ResearchProofs.SharedPairs.Pair_50289aabb5
import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

namespace TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SharedVocabulary.Goal_FrontCodePredecessorSufficiency
open TinylambOpt.ResearchProofs.SharedPairs.Pair_50289aabb5.V1 (common_take)

open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary


/-! Scratch proof for the FrontCodePredecessorSufficiency resource-policy goal. It records the
relationship between dictionary ids and SQL-visible scan results. -/


open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary


theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary.FrontCodePredecessorSufficiency.Goal := by
  intro prev s
  simp only [expand, front]
  have hc := common_take prev s
  calc prev.take (common prev s) ++ s.drop (common prev s)
      = s.take (common prev s) ++ s.drop (common prev s) := by rw [hc]
    _ = s := List.take_append_drop (common prev s) s
end TinylambOpt.ResearchProofs.Batch5.ResourcePolicies.SharedVocabulary.Goal_FrontCodePredecessorSufficiency
