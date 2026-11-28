import TinylambOpt.ResearchProofs.SharedPairs.Pair_c98045c5b5
import TinylambOpt.ResearchGoals.EngineBoundaries.RadixBudget

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_d9a5b0f060
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c98045c5b5.V1 (perm_cons_append)
open TinylambOpt.ResearchGoals.EngineBoundaries.RadixBudget

namespace V1
theorem bucket_split_perm (bit : Nat) (rs : Batch) :
    (bucket bit false rs ++ bucket bit true rs).Perm rs := by
  induction rs with
  | nil => simp [bucket]
  | cons r rs ih =>
      simp [bucket] at ih ⊢
      by_cases ht : r.hash.testBit bit = true
      · simp [ht] at ih ⊢
        exact (perm_cons_append r (bucket bit false rs) (bucket bit true rs)).trans (ih.cons r)
      · have hf : r.hash.testBit bit = false := by
          cases hb : r.hash.testBit bit <;> simp_all
        simp [hf] at ih ⊢
        exact ih

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_d9a5b0f060
