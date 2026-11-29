import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f62bad6a9
import TinylambOpt.ResearchProofs.SharedPairs.Pair_329276fe3a
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchProofs.SharedPairs.Sig_bd7b6ceda6
import TinylambOpt.ResearchProofs.SharedPairs.Sig_87915e2733
import TinylambOpt.ResearchProofs.SharedPairs.Sig_3710d27b8b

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
open TinylambOpt.ResearchProofs.SharedPairs.Sig_3710d27b8b.V1 (bits_le_byteCount)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_87915e2733.V1 (frame_length_le_quote peak_encode_lt width_encode_le)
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
