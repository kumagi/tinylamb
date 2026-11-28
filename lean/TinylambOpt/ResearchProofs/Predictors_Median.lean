import TinylambOpt.ResearchProofs.SharedPairs.Pair_271e627eac
import TinylambOpt.ResearchProofs.SharedPairs.Pair_fb81d4a42e
import TinylambOpt.ResearchGoals.Compression.Predictors

/-!
The modeled encoding and decoding contracts support compressed columns without changing
the values observed by SQL scans.

Proved

- `Median.ByteBudget` — `∀ side i h xs w extra oldBytes, certificate predict side i h
  xs w → extra + quote xs.length w < oldBytes → extra + (frame (encode predict side i
  h xs)).length < oldBytes`
- `Median.OutlierRecovery` — `∀ a b side i, predict i [a,b,a] side = a ∧ predict i
  [b,a,a] side = a`
- `Median.ResidualRoundTrip` — `∀ side i h xs, restore predict side i h (encode predict
  side i h xs) = xs`
- `Median.RestartSeed` — `∀ side i h xs, encode predict side i (h.take (3)) xs = encode
  predict side i h xs`
-/

namespace TinylambOpt.ResearchProofs.Compression.Predictors.Median
open TinylambOpt.ResearchProofs.SharedPairs.Pair_271e627eac.V1 (byteCount_mono frame_length lt_pow_ubytes lt_two_pow_width max?_some_of_ne_nil packed_charge quote_mono_right ubytes_le_iff_pow ubytes_mono uleb_bound uleb_len_eq_ubytes uleb_len_le_fuel uleb_len_pos uleb_len_succ unzig_zig width_eq width_le_iff_bound width_le_of_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_fb81d4a42e.V1 (lag_take)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Predictors.Median

set_option maxHeartbeats 0

/-! ## Local wire facts (the proof module for Wire may not be rebuilt yet) -/

















private theorem le_peak {xs : List Nat} {x : Nat} (hx : x ∈ xs) : x ≤ peak xs := by
  have hxsne : xs ≠ [] := by
    intro hnil
    subst xs
    simp at hx
  obtain ⟨m, hm⟩ := max?_some_of_ne_nil (xs := xs) hxsne
  have hmprops := List.max?_eq_some_iff.mp hm
  have hxm : x ≤ m := hmprops.2 x hx
  have hp : peak xs = m := by simp [peak, hm]
  rw [hp]
  exact hxm

/-! ## Predictor-specific helpers -/


private theorem predict_take3_eq (h1 h2 : List Int) (side : Nat → Int) (i : Nat)
    (heq : h1.take 3 = h2.take 3) : predict i h1 side = predict i h2 side := by
  have h0 : lag h1 0 = lag h2 0 := by
    calc lag h1 0 = lag (h1.take 3) 0 := (lag_take 3 0 h1 (by omega)).symm
      _ = lag (h2.take 3) 0 := by rw [heq]
      _ = lag h2 0 := lag_take 3 0 h2 (by omega)
  have h1' : lag h1 1 = lag h2 1 := by
    calc lag h1 1 = lag (h1.take 3) 1 := (lag_take 3 1 h1 (by omega)).symm
      _ = lag (h2.take 3) 1 := by rw [heq]
      _ = lag h2 1 := lag_take 3 1 h2 (by omega)
  have h2' : lag h1 2 = lag h2 2 := by
    calc lag h1 2 = lag (h1.take 3) 2 := (lag_take 3 2 h1 (by omega)).symm
      _ = lag (h2.take 3) 2 := by rw [heq]
      _ = lag h2 2 := lag_take 3 2 h2 (by omega)
  unfold predict
  rw [h0, h1', h2']

private theorem encode_of_take3_eq (side : Nat → Int) (i : Nat) (h1 h2 : List Int)
    (xs : List Int) (heq : h1.take 3 = h2.take 3) :
    encode predict side i h1 xs = encode predict side i h2 xs := by
  induction xs generalizing i h1 h2 with
  | nil => rfl
  | cons x xs ih =>
      have hp : predict i h1 side = predict i h2 side :=
        predict_take3_eq h1 h2 side i heq
      simp only [encode]
      rw [hp]
      congr 1
      have htake2 : h1.take 2 = h2.take 2 := by
        have hc := congrArg (List.take 2) heq
        simpa [List.take_take] using hc
      apply ih (i + 1) (x :: h1) (x :: h2)
      simp [List.take_succ_cons, htake2]

private theorem encode_length (side : Nat → Int) (i : Nat) (h xs : List Int) :
    (encode predict side i h xs).length = xs.length := by
  induction xs generalizing i h with
  | nil => rfl
  | cons x xs ih => simp [encode, ih]

private theorem encode_get (side : Nat → Int) (i : Nat) (h xs : List Int)
    (j : Nat) (hj : j < xs.length) :
    (encode predict side i h xs)[j]?.getD 0 =
      zig ((xs[j]?.getD 0) - predict (i + j) ((xs.take j).reverse ++ h) side) := by
  induction xs generalizing i h j with
  | nil => simp at hj
  | cons x xs ih =>
      cases j with
      | zero => simp [encode]
      | succ j =>
          have hj' : j < xs.length := by simpa using hj
          have hih := ih (i + 1) (x :: h) j hj'
          simpa [encode, List.take_succ_cons, List.reverse_cons, List.append_assoc,
            Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using hih



/-! ## Goals -/

theorem sound_ResidualRoundTrip :
    TinylambOpt.ResearchGoals.Compression.Predictors.Median.ResidualRoundTrip.Goal := by
  intro side i h xs
  induction xs generalizing i h with
  | nil => rfl
  | cons x xs ih =>
      have hx : predict i h side + unzig (zig (x - predict i h side)) = x := by
        rw [unzig_zig]
        omega
      simp [encode, restore, hx, ih]

theorem sound_RestartSeed :
    TinylambOpt.ResearchGoals.Compression.Predictors.Median.RestartSeed.Goal := by
  intro side i h xs
  apply encode_of_take3_eq
  simp [List.take_take]

theorem sound_OutlierRecovery :
    TinylambOpt.ResearchGoals.Compression.Predictors.Median.OutlierRecovery.Goal := by
  intro a b side i
  constructor <;> (unfold predict lag <;> simp <;> omega)

theorem sound_ByteBudget :
    TinylambOpt.ResearchGoals.Compression.Predictors.Median.ByteBudget.Goal := by
  intro side i h xs w extra oldBytes hcert hbudget
  let es := encode predict side i h xs
  have hcount : es.length = xs.length := by dsimp [es]; exact encode_length side i h xs
  have hes : ∀ e ∈ es, e < 2 ^ w := by
    intro e he
    rcases List.mem_iff_getElem.mp he with ⟨j, hj, hjeq⟩
    have hjxs : j < xs.length := by simpa [es, hcount] using hj
    have hval : (es[j]?.getD 0) = es[j] := by
      have hjes : es[j]? = some (es[j]) := List.getElem?_eq_getElem hj
      rw [hjes]
      rfl
    rw [← hjeq, ← hval, show (es[j]?.getD 0) =
      zig ((xs[j]?.getD 0) - predict (i + j) ((xs.take j).reverse ++ h) side) by
        dsimp [es]
        exact encode_get side i h xs j hjxs]
    exact hcert j hjxs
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
  change extra + (frame es).length < oldBytes
  rw [hlen, hcount]
  have hq : quote xs.length (width (peak es)) ≤ quote xs.length w :=
    quote_mono_right xs.length (width (peak es)) w hwle
  omega

end TinylambOpt.ResearchProofs.Compression.Predictors.Median
