import TinylambOpt.ResearchProofs.SharedPairs.Pair_0014f88861
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchProofs.SharedPairs.Sig_59f6bbf559
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_1af9f1d2c5
open TinylambOpt.ResearchProofs.SharedPairs.Sig_59f6bbf559.V1 (unzig_zig)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0014f88861.V1 (byteCount_mono encode_length lt_two_pow_width max?_some_of_ne_nil ubytes_le_iff ubytes_mono ubytes_pos uleb_len_le_iff uleb_len_le_one uleb_len_le_succ uleb_len_le_ubytes uleb_len_pos uleb_len_succ width_eq width_le_iff width_peak_le_of_bound)
open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem frame_length_le_quote (es : List Nat) (n w : Nat) (hlen : es.length = n)
    (hw : width (peak es) ≤ w) : (frame es).length ≤ quote n w := by
  have h1 : (uleb es.length).length ≤ ubytes es.length := uleb_len_le_ubytes es.length
  have h2 : (uleb (width (peak es))).length ≤ ubytes (width (peak es)) :=
    uleb_len_le_ubytes (width (peak es))
  have h3 : (pack (width (peak es)) es).length = byteCount (es.length * width (peak es)) := by
    simp [pack, little]
  have h4 : ubytes (width (peak es)) ≤ ubytes w := ubytes_mono hw
  have h5 : byteCount (es.length * width (peak es)) ≤ byteCount (n * w) := by
    rw [hlen]
    exact byteCount_mono (Nat.mul_le_mul_left n hw)
  dsimp [frame, quote]
  rw [hlen] at h1 h3 h5 ⊢
  simp only [List.length_append, h3]
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_1af9f1d2c5
