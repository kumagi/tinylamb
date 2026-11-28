import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_b84ff86b23
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
theorem decide_eq_of_iff {a b : Prop} [Decidable a] [Decidable b] (h : a ↔ b) :
    decide a = decide b := by
  by_cases ha : a <;> by_cases hb : b <;> simp_all

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_b84ff86b23
