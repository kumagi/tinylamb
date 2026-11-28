import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f62bad6a9
import TinylambOpt.ResearchProofs.SharedPairs.Pair_329276fe3a
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchProofs.SharedPairs.Sig_bd7b6ceda6

/-!
The modeled encoding and decoding contracts support compressed columns without changing
the values observed by SQL scans.

Proved

- `ModuloCounter.ByteBudget` — `∀ step period side i h xs w extra oldBytes, certificate
  (predict step period) side i h xs w → extra + quote xs.length w < oldBytes → extra
  + (frame (encode (predict step period) side i h xs)).length < oldBytes`
- `ModuloCounter.ResidualRoundTrip` — `∀ step period side i h xs, restore (predict step
  period) side i h (encode (predict step period) side i h xs) = xs`
- `ModuloCounter.RestartSeed` — `∀ step period side i h xs, encode (predict step
  period) side i (h.take (1)) xs = encode (predict step period) side i h xs`
- `ModuloCounter.WrappedProgression` — `∀ step period a side i n, restore (predict step
  period) side i [a-step] (List.replicate n 0) = (List.range n).map (fun (j : Nat) =>
  (a+step*j)%(period+1:Nat))`
-/

namespace TinylambOpt.ResearchProofs.Compression.Predictors.ModuloCounter
open TinylambOpt.ResearchProofs.SharedPairs.Sig_bd7b6ceda6.V1 (byteCount_le_of_le)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f62bad6a9.V1 (lag_take_one)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_329276fe3a.V1 (byteCount_mono encode_length encode_lt_certificate encode_restore lt_two_pow_width max?_some_of_ne_nil ubytes_le_iff ubytes_mono uleb_len_eq_ubytes uleb_len_le_iff uleb_len_le_one uleb_len_le_succ uleb_len_pos uleb_len_succ unzig_zig width_eq width_le_iff width_mono)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Predictors.ModuloCounter

set_option maxHeartbeats 0
set_option maxRecDepth 10000

/-! ## shared helpers -/




/-! ## certificate bounds the encoded residuals -/


/-! ## wire-size arithmetic (local copies of the Wire lemmas we need) -/







private theorem bits_le_byteCount (bits : Nat) : bits ≤ 8 * byteCount bits := by
  unfold byteCount
  have hm := Nat.mod_lt (bits + 7) (by decide : 0 < 8)
  have hd := Nat.mod_add_div (bits + 7) 8
  omega










private theorem peak_encode_lt (p : Predict) (side : Nat → Int)
    (i : Nat) (h xs : List Int) (w : Nat)
    (hc : certificate p side i h xs w) :
    peak (encode p side i h xs) < 2 ^ w := by
  have hall : ∀ e ∈ encode p side i h xs, e < 2 ^ w :=
    encode_lt_certificate p side i h xs w hc
  cases henc : encode p side i h xs with
  | nil =>
      simpa [peak, henc] using (Nat.pow_pos (by decide : (0 : Nat) < 2) : 0 < 2 ^ w)
  | cons a as =>
      obtain ⟨m, hm⟩ := max?_some_of_ne_nil (by simp : (a :: as) ≠ [])
      have hmprops := List.max?_eq_some_iff.mp hm
      have hmlt := hall m (by simpa [henc] using hmprops.1)
      simpa [peak, henc, hm] using hmlt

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
  let w' := width (peak es)
  have hes_len : es.length = xs.length := by
    dsimp [es]
    exact encode_length p side i h xs
  have hw_le : w' ≤ w := by
    dsimp [w', es]
    exact width_encode_le p side i h xs w hc
  have huleb_len : (uleb es.length).length = ubytes es.length := uleb_len_eq_ubytes es.length
  have hpacklen : (pack w' es).length = byteCount (es.length * w') := by
    simp [pack, little]
  have hubpos : 0 < ubytes w := by unfold ubytes; omega
  have hulebw : (uleb w').length ≤ ubytes w := by
    have hbound : w' < 128 ^ (ubytes w) :=
      Nat.lt_of_le_of_lt hw_le ((ubytes_le_iff w (ubytes w) hubpos).mp (Nat.le_refl _))
    exact (uleb_len_le_iff w' (ubytes w) hubpos).mpr hbound
  have hpack_bound : byteCount (es.length * w') ≤ byteCount (xs.length * w) := by
    apply byteCount_mono
    rw [hes_len]
    exact Nat.mul_le_mul_left xs.length hw_le
  have hframe_eq : (frame es).length =
      1 + (uleb es.length).length + (uleb w').length + (pack w' es).length := by
    change ([0] ++ uleb es.length ++ uleb w' ++ pack w' es).length = _
    simp only [List.length_append, List.length_cons, List.length_nil]
  have hquote_eq : quote xs.length w =
      1 + ubytes xs.length + ubytes w + byteCount (xs.length * w) := rfl
  rw [hframe_eq, hquote_eq, huleb_len, hpacklen, hes_len]
  have hpack_bound2 : byteCount (xs.length * w') ≤ byteCount (xs.length * w) := by
    simpa [hes_len] using hpack_bound
  exact Nat.add_le_add (Nat.add_le_add_left hulebw (1 + ubytes xs.length)) hpack_bound2

/-! ## goals -/

theorem sound_ResidualRoundTrip : ResidualRoundTrip.Goal := by
  intro step period side i h xs
  exact encode_restore (predict step period) side i h xs

theorem sound_ByteBudget : ByteBudget.Goal := by
  intro step period side i h xs w extra oldBytes hcert hlt
  have hle := frame_length_le_quote (predict step period) side i h xs w hcert
  omega


private theorem encode_restart_of_stable (p : Predict)
    (hp : ∀ i h side, p i (h.take 1) side = p i h side) :
    ∀ (side : Nat → Int) (i : Nat) (h xs : List Int),
      encode p side i (h.take 1) xs = encode p side i h xs := by
  intro side i h xs
  induction xs generalizing i h with
  | nil => simp [encode]
  | cons x xs ih =>
      simp only [encode]
      rw [hp i h side]
      have h1 := ih (i + 1) (x :: h.take 1)
      have h2 := ih (i + 1) (x :: h)
      simpa using h1.symm.trans h2

theorem sound_RestartSeed : RestartSeed.Goal := by
  intro step period side i h xs
  apply encode_restart_of_stable (predict step period)
  intro j hj side
  simp [predict, lag_take_one]

private theorem map_range_succ (f : Nat → Int) (n : Nat) :
    (List.range (n + 1)).map f = f 0 :: (List.range n).map (fun j => f (j + 1)) := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.map_append, ih]
      simp only [List.cons_append, List.cons.injEq]
      congr 1
      rw [List.range_succ, List.map_append]
      simp

private theorem restore_zero_aux (step : Int) (period : Nat) (side : Nat → Int) :
    ∀ (i : Nat) (n : Nat) (a : Int) (h : List Int),
      lag h 0 % (period + 1 : Nat) = (a - step) % (period + 1 : Nat) →
      restore (predict step period) side i h (List.replicate n 0) =
        (List.range n).map (fun j : Nat => (a + step * (j : Nat)) % (period + 1 : Nat)) := by
  intro i n
  induction n generalizing i with
  | zero =>
      intro a h hlag
      simp [restore]
  | succ n ih =>
      intro a h hlag
      simp only [restore, List.replicate_succ]
      have hu : unzig 0 = 0 := by simp [unzig]
      rw [hu, Int.add_zero]
      have hhead : predict step period i h side = a % (period + 1 : Nat) := by
        have hp : predict step period i h side =
            (lag h 0 + step) % (period + 1 : Nat) := by simp [predict]
        rw [hp]
        rw [← Int.emod_add_emod (lag h 0) (period + 1 : Nat) step]
        rw [hlag]
        rw [Int.emod_add_emod (a - step) (period + 1 : Nat) step]
        congr 1
        omega
      rw [hhead]
      have hlagnew :
          lag (a % (period + 1 : Nat) :: h) 0 % (period + 1 : Nat) =
            ((a + step) - step) % (period + 1 : Nat) := by
        simp [lag]
      rw [ih (i + 1) (a + step) (a % (period + 1 : Nat) :: h) hlagnew]
      rw [map_range_succ]
      simp only [List.cons.injEq]
      constructor
      · simp
      · apply List.map_congr_left
        intro j hj
        congr 1
        have hjcast : ((j + 1 : Nat) : Int) = (j : Int) + 1 := by omega
        rw [hjcast, Int.mul_add, Int.mul_one]
        omega

theorem sound_WrappedProgression : WrappedProgression.Goal := by
  intro step period a side i n
  apply restore_zero_aux step period side i n a [a - step]
  simp [lag]

end TinylambOpt.ResearchProofs.Compression.Predictors.ModuloCounter
