import TinylambOpt.ResearchProofs.SharedPairs.Pair_271e627eac
import TinylambOpt.ResearchGoals.Compression.Predictors

/-!
The modeled encoding and decoding contracts support compressed columns without changing
the values observed by SQL scans.

Proved

- `SideDelta.ByteBudget` — `∀ side i h xs w extra oldBytes, certificate predict side i
  h xs w → extra + quote xs.length w < oldBytes → extra + (frame (encode predict side
  i h xs)).length < oldBytes`
- `SideDelta.ClockOffset` — `∀ offset side i n, 0 < i → encode predict side i [side
  (i-1)+offset] ((List.range n).map (fun j => side (i+j)+offset)) = List.replicate n
  0`
- `SideDelta.ResidualRoundTrip` — `∀ side i h xs, restore predict side i h (encode
  predict side i h xs) = xs`
- `SideDelta.RestartSeed` — `∀ side i h xs, encode predict side i (h.take (1)) xs =
  encode predict side i h xs`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Compression.Predictors.SideDelta
open TinylambOpt.ResearchProofs.SharedPairs.Pair_271e627eac.V1 (byteCount_mono frame_length lt_pow_ubytes lt_two_pow_width max?_some_of_ne_nil packed_charge quote_mono_right ubytes_le_iff_pow ubytes_mono uleb_bound uleb_len_eq_ubytes uleb_len_le_fuel uleb_len_pos uleb_len_succ unzig_zig width_eq width_le_iff_bound width_le_of_bound)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Predictors.SideDelta

set_option maxHeartbeats 0

/-! ## Local wire facts (the proof module for Wire may not be rebuilt yet) -/

















/-! ## Predictor-specific helpers -/

private theorem lag_take_one (h : List Int) : lag (h.take 1) 0 = lag h 0 := by
  cases h with
  | nil => simp [lag]
  | cons x xs => simp [lag]

theorem sound_ResidualRoundTrip : SideDelta.ResidualRoundTrip.Goal := by
  intro side i h xs
  induction xs generalizing i h with
  | nil => rfl
  | cons x xs ih =>
      have hx : predict i h side + unzig (zig (x - predict i h side)) = x := by
        rw [unzig_zig]
        omega
      simp [encode, restore, hx, ih]

private theorem encode_length (side : Nat → Int) (i : Nat) (h xs : List Int) :
    (encode predict side i h xs).length = xs.length := by
  induction xs generalizing i h with
  | nil => rfl
  | cons x xs ih => simp [encode, ih]

private theorem encode_residuals_lt (side : Nat → Int) (i : Nat) (h xs : List Int) (w : Nat)
    (hcert : certificate predict side i h xs w) :
    ∀ e ∈ encode predict side i h xs, e < 2 ^ w := by
  induction xs generalizing i h with
  | nil => simp [encode]
  | cons x xs ih =>
      have hhead : zig (x - predict i h side) < 2 ^ w := by
        have h0 := hcert 0 (by simp)
        simpa using h0
      have htailcert : certificate predict side (i + 1) (x :: h) xs w := by
        intro j hj
        have hj' : j + 1 < (x :: xs).length := by simp at hj ⊢; omega
        have hc := hcert (j + 1) hj'
        simpa [List.take_succ_cons, List.reverse_cons, List.append_assoc,
          Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using hc
      have htail := ih (i + 1) (x :: h) htailcert
      intro e he
      simp only [encode, List.mem_cons] at he
      rcases he with rfl | he
      · exact hhead
      · exact htail e he



theorem sound_ByteBudget : SideDelta.ByteBudget.Goal := by
  intro side i h xs w extra oldBytes hcert hbudget
  let es := encode predict side i h xs
  have hes : ∀ e ∈ es, e < 2 ^ w := by
    dsimp [es]
    exact encode_residuals_lt side i h xs w hcert
  have hwle : width (peak es) ≤ w := by
    by_cases he : es = []
    · rw [he]
      simp [peak, width]
    · obtain ⟨m, hm⟩ := max?_some_of_ne_nil (xs := es) he
      have hmprops := List.max?_eq_some_iff.mp hm
      have hmlt : m < 2 ^ w := hes m hmprops.1
      have hp : peak es = m := by simp [peak, hm]
      rw [hp]
      exact width_le_of_bound m w hmlt
  have hlen : (frame es).length = quote es.length (width (peak es)) := frame_length es
  have hcount : es.length = xs.length := by dsimp [es]; exact encode_length side i h xs
  change extra + (frame es).length < oldBytes
  rw [hlen, hcount]
  have hq : quote xs.length (width (peak es)) ≤ quote xs.length w :=
    quote_mono_right xs.length (width (peak es)) w hwle
  omega

private theorem encode_take1_eq (side : Nat → Int) (i : Nat) (h1 h2 : List Int)
    (xs : List Int) (heq : h1.take 1 = h2.take 1) :
    encode predict side i h1 xs = encode predict side i h2 xs := by
  induction xs generalizing i h1 h2 with
  | nil => rfl
  | cons x xs ih =>
      have hlag : lag h1 0 = lag h2 0 := by
        calc
          lag h1 0 = lag (h1.take 1) 0 := (lag_take_one h1).symm
          _ = lag (h2.take 1) 0 := by rw [heq]
          _ = lag h2 0 := lag_take_one h2
      have hp : predict i h1 side = predict i h2 side := by
        unfold predict
        rw [hlag]
      simp only [encode]
      rw [hp]
      congr 1
      apply ih (i + 1) (x :: h1) (x :: h2)
      simp

theorem sound_RestartSeed : SideDelta.RestartSeed.Goal := by
  intro side i h xs
  apply encode_take1_eq
  simp [List.take_take]

private theorem clock_seed_encode :
    ∀ (offset : Int) (side : Nat → Int) (n i : Nat) (h : List Int),
      0 < i → lag h 0 = side (i - 1) + offset →
      encode predict side i h ((List.range n).map (fun j => side (i + j) + offset)) =
        List.replicate n 0 := by
  intro offset side n
  induction n with
  | zero =>
      intro i h hi hlag
      simp [encode]
  | succ n ih =>
      intro i h hi hlag
      have hp : predict i h side = side i + offset := by
        unfold predict
        rw [hlag]
        omega
      rw [List.range_succ_eq_map]
      simp only [List.map_cons, List.map_map, Nat.add_zero, Function.comp_def]
      simp only [encode]
      rw [hp]
      simp [zig]
      have hlag' : lag ((side i + offset) :: h) 0 = side (i + 1 - 1) + offset := by
        simp [lag]
      have hih := ih (i + 1) ((side i + offset) :: h) (by omega) hlag'
      have htail :
          (List.range n).map (fun j => side (i + Nat.succ j) + offset) =
          (List.range n).map (fun j => side ((i + 1) + j) + offset) := by
        apply List.map_congr_left
        intro j hj
        have : i + Nat.succ j = (i + 1) + j := by omega
        rw [this]
      rw [htail]
      simpa [List.replicate_succ] using hih

theorem sound_ClockOffset : SideDelta.ClockOffset.Goal := by
  intro offset side i n hi
  exact clock_seed_encode offset side n i [side (i - 1) + offset] hi (by simp [lag])

end TinylambOpt.ResearchProofs.Compression.Predictors.SideDelta
