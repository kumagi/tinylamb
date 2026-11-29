import TinylambOpt.ResearchProofs.SharedPairs.Pair_4341169b5c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_9fedd3ab13
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchProofs.SharedPairs.Sig_2c6e2029bd
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_16eadc0034
open TinylambOpt.ResearchProofs.SharedPairs.Sig_2c6e2029bd.V1 (certificate_tail)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9fedd3ab13.V1 (uleb_len_pos unzig_zig)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Predictors

namespace V1
theorem restore_encode (p : Predict) (side : Nat → Int) :
    ∀ (i : Nat) (h xs : List Int), restore p side i h (encode p side i h xs) = xs := by
  intro i h xs
  induction xs generalizing i h with
  | nil => simp [encode, restore]
  | cons x xs ih =>
      simp only [encode, restore]
      rw [unzig_zig]
      rw [show p i h side + (x - p i h side) = x by omega]
      congr 1
      exact ih (i + 1) (x :: h)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_16eadc0034
