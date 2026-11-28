import TinylambOpt.ResearchProofs.SharedPairs.Pair_329276fe3a
import TinylambOpt.ResearchGoals.Compression.Predictors

/-!
The modeled encoding and decoding contracts support compressed columns without changing
the values observed by SQL scans.

Proved

- `ClampLinear.BoundedResidual` — `∀ h side i x lo hi, lo ≤ x → x ≤ hi → lo ≤ lag h 1 →
  lag h 1 ≤ hi → lo ≤ lag h 2 → lag h 2 ≤ hi → (x-predict i h side).natAbs ≤
  (hi-lo).toNat`
- `ClampLinear.ByteBudget` — `∀ side i h xs w extra oldBytes, certificate predict side
  i h xs w → extra + quote xs.length w < oldBytes → extra + (frame (encode predict
  side i h xs)).length < oldBytes`
- `ClampLinear.ResidualRoundTrip` — `∀ side i h xs, restore predict side i h (encode
  predict side i h xs) = xs`
- `ClampLinear.RestartSeed` — `∀ side i h xs, encode predict side i (h.take (3)) xs =
  encode predict side i h xs`
-/

namespace TinylambOpt.ResearchProofs.Compression.Predictors.ClampLinear
open TinylambOpt.ResearchProofs.SharedPairs.Pair_329276fe3a.V1 (byteCount_mono encode_length encode_lt_certificate encode_restore lt_two_pow_width max?_some_of_ne_nil ubytes_le_iff ubytes_mono uleb_len_eq_ubytes uleb_len_le_iff uleb_len_le_one uleb_len_le_succ uleb_len_pos uleb_len_succ unzig_zig width_eq width_le_iff width_mono)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Predictors.ClampLinear

set_option maxHeartbeats 0
set_option maxRecDepth 10000

/-! ## generic encode / restore facts -/





/-! ## wire-size arithmetic (local copies of the wire lemmas we need) -/















private theorem peak_encode_lt (p : Predict) (side : Nat → Int)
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

private theorem width_encode_le (p : Predict) (side : Nat → Int)
    (i : Nat) (h xs : List Int) (w : Nat)
    (hc : certificate p side i h xs w) :
    width (peak (encode p side i h xs)) ≤ w := by
  have hpk := peak_encode_lt p side i h xs w hc
  by_cases h0 : peak (encode p side i h xs) = 0
  · simp [h0, width]
  · exact (width_le_iff (peak (encode p side i h xs)) w h0).mpr hpk

private theorem frame_length_le_quote (p : Predict) (side : Nat → Int)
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

/-! ## restart-seed helpers: the clamp predictor only reads lag 0, 1, 2 -/

private theorem lag_take_three (h : List Int) (j : Nat) (hj : j < 3) :
    lag (h.take 3) j = lag h j := by
  unfold lag
  have ht : (h.take 3)[j]? = h[j]? := by
    rw [List.getElem?_take]
    simp [hj]
  rw [ht]

private theorem predict_take_three (i : Nat) (h : List Int) (side : Nat → Int) :
    predict i (h.take 3) side = predict i h side := by
  unfold predict
  rw [lag_take_three h 0 (by omega)]
  rw [lag_take_three h 1 (by omega)]
  rw [lag_take_three h 2 (by omega)]

private theorem encode_restart_of_stable (p : Predict)
    (hp : ∀ (i : Nat) (h : List Int) (side : Nat → Int),
      p i (h.take 3) side = p i h side) :
    ∀ (side : Nat → Int) (i : Nat) (h xs : List Int),
      encode p side i (h.take 3) xs = encode p side i h xs := by
  intro side i h xs
  induction xs generalizing i h with
  | nil => simp [encode]
  | cons x xs ih =>
      simp only [encode]
      rw [hp i h side]
      have h1 := ih (i + 1) (x :: h.take 3)
      have h2 := ih (i + 1) (x :: h)
      have htake : (x :: h.take 3).take 3 = (x :: h).take 3 := by
        simp [List.take_take]
      rw [htake] at h1
      congr 1
      exact h1.symm.trans h2

/-! ## the four goals -/

theorem sound_ResidualRoundTrip : ResidualRoundTrip.Goal := by
  intro side i h xs
  exact encode_restore predict side i h xs

theorem sound_ByteBudget : ByteBudget.Goal := by
  intro side i h xs w extra oldBytes hcert hlt
  have hle := frame_length_le_quote predict side i h xs w hcert
  omega

theorem sound_RestartSeed : RestartSeed.Goal := by
  intro side i h xs
  exact encode_restart_of_stable predict predict_take_three side i h xs

theorem sound_BoundedResidual : BoundedResidual.Goal := by
  intro h side i x lo hi hxlo hxhi h1lo h1hi h2lo h2hi
  unfold predict
  let p : Int := max (min (lag h 1) (lag h 2))
    (min (max (lag h 1) (lag h 2)) (2 * lag h 0 - lag h 1))
  change (x - p).natAbs ≤ (hi - lo).toNat
  have hplo : lo ≤ p := by
    dsimp [p]
    have hmin : lo ≤ min (lag h 1) (lag h 2) := (Int.le_min).mpr ⟨h1lo, h2lo⟩
    exact Int.le_trans hmin (Int.le_max_left _ _)
  have hphi : p ≤ hi := by
    dsimp [p]
    have hminmax : min (lag h 1) (lag h 2) ≤ max (lag h 1) (lag h 2) :=
      Int.le_trans (Int.min_le_left _ _) (Int.le_max_left _ _)
    have hleft : min (lag h 1) (lag h 2) ≤ hi := Int.le_trans hminmax (Int.max_le.mpr ⟨h1hi, h2hi⟩)
    have hright : min (max (lag h 1) (lag h 2)) (2 * lag h 0 - lag h 1) ≤ hi :=
      Int.le_trans (Int.min_le_left _ _) (Int.max_le.mpr ⟨h1hi, h2hi⟩)
    exact Int.max_le.mpr ⟨hleft, hright⟩
  have hlohi : 0 ≤ hi - lo := by omega
  have hk : ((hi - lo).toNat : Int) = hi - lo := Int.toNat_of_nonneg hlohi
  by_cases hnonneg : 0 ≤ x - p
  · have hm : ((x - p).natAbs : Int) = x - p := Int.natAbs_of_nonneg hnonneg
    omega
  · have hnn : 0 ≤ -(x - p) := by omega
    have hm' : ((-(x - p)).natAbs : Int) = -(x - p) := Int.natAbs_of_nonneg hnn
    rw [Int.natAbs_neg] at hm'
    omega

end TinylambOpt.ResearchProofs.Compression.Predictors.ClampLinear
