import TinylambOpt.ResearchProofs.SharedPairs.Pair_50289aabb5
import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

namespace TinylambOpt.ResearchProofs.ResourcePolicies.SharedVocabulary.FrontCodePredecessorSufficiency
open TinylambOpt.ResearchProofs.SharedPairs.Pair_50289aabb5.V1 (common_take)

open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary


theorem sound : FrontCodePredecessorSufficiency.Goal := by
  intro prev s
  simp only [expand, front]
  have hc := common_take prev s
  calc prev.take (common prev s) ++ s.drop (common prev s)
      = s.take (common prev s) ++ s.drop (common prev s) := by rw [hc]
    _ = s := List.take_append_drop (common prev s) s

end TinylambOpt.ResearchProofs.ResourcePolicies.SharedVocabulary.FrontCodePredecessorSufficiency
