import TinylambOpt.ResearchProofs.SharedPairs.Pair_329276fe3a
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_87915e2733
open TinylambOpt.ResearchProofs.SharedPairs.Pair_329276fe3a.V1 (byteCount_mono encode_length encode_lt_certificate encode_restore lt_two_pow_width max?_some_of_ne_nil ubytes_le_iff ubytes_mono uleb_len_eq_ubytes uleb_len_le_iff uleb_len_le_one uleb_len_le_succ uleb_len_pos uleb_len_succ unzig_zig width_eq width_le_iff width_mono)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Predictors

namespace V1
theorem peak_encode_lt (p : Predict) (side : Nat → Int)
    (i : Nat) (h xs : List Int) (w : Nat)
    (hc : certificate p side i h xs w) :
    peak (encode p side i h xs) < 2 ^ w := by
  let es := encode p side i h xs
  have hall : ∀ e ∈ es, e < 2 ^ w := by
    simpa [es] using encode_lt_certificate p side i h xs w hc
  change peak es < 2 ^ w
  by_cases hne : es = []
  · have hp0 : peak es = 0 := by simp [peak, hne]
    rw [hp0]
    exact Nat.pow_pos (by decide : 0 < 2)
  · obtain ⟨m, hm⟩ := max?_some_of_ne_nil hne
    have hmprops := List.max?_eq_some_iff.mp hm
    have hmlt := hall m hmprops.1
    simpa [peak, hm] using hmlt

theorem width_encode_le (p : Predict) (side : Nat → Int)
    (i : Nat) (h xs : List Int) (w : Nat)
    (hc : certificate p side i h xs w) :
    width (peak (encode p side i h xs)) ≤ w := by
  have hpk := peak_encode_lt p side i h xs w hc
  by_cases h0 : peak (encode p side i h xs) = 0
  · simp [h0, width]
  · exact (width_le_iff (peak (encode p side i h xs)) w h0).mpr hpk

theorem frame_length_le_quote (p : Predict) (side : Nat → Int)
    (i : Nat) (h xs : List Int) (w : Nat)
    (hc : certificate p side i h xs w) :
    (frame (encode p side i h xs)).length ≤ quote xs.length w := by
  let es := encode p side i h xs
  have hes_len : es.length = xs.length := by
    dsimp [es]
    exact encode_length p side i h xs
  have hw_le : width (peak es) ≤ w := by
    dsimp [es]
    exact width_encode_le p side i h xs w hc
  have huleb_len : (uleb es.length).length = ubytes es.length := uleb_len_eq_ubytes es.length
  have hpacklen : (pack (width (peak es)) es).length =
      byteCount (es.length * width (peak es)) := by
    simp [pack, little]
  have hubpos : 0 < ubytes w := by unfold ubytes; omega
  have hulebw : (uleb (width (peak es))).length ≤ ubytes w := by
    have hbound : width (peak es) < 128 ^ (ubytes w) :=
      Nat.lt_of_le_of_lt hw_le ((ubytes_le_iff w (ubytes w) hubpos).mp (Nat.le_refl _))
    exact (uleb_len_le_iff (width (peak es)) (ubytes w) hubpos).mpr hbound
  have hpack_bound : byteCount (xs.length * width (peak es)) ≤ byteCount (xs.length * w) := by
    apply byteCount_mono
    rw [← hes_len]
    exact Nat.mul_le_mul_left es.length hw_le
  change (frame es).length ≤ quote xs.length w
  dsimp [frame, quote]
  simp only [List.length_append]
  rw [huleb_len, hpacklen, hes_len]
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_87915e2733
