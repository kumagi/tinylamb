import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_50289aabb5
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary

namespace V1
theorem common_take (prev s : Symbol) :
    prev.take (common prev s) = s.take (common prev s) := by
  induction prev generalizing s with
  | nil => simp [common]
  | cons p ps ih =>
    cases s with
    | nil => simp [common]
    | cons x xs =>
      simp only [common]
      split
      · rename_i h
        have hpx : p = x := by simpa using h
        subst hpx
        rw [show 1 + common ps xs = common ps xs + 1 by omega, List.take_succ_cons,
          List.take_succ_cons, ih xs]
      · simp

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_50289aabb5
