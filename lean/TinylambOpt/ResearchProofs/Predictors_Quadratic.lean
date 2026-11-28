import TinylambOpt.ResearchProofs.SharedPairs.Pair_5125cdaef3
import TinylambOpt.ResearchProofs.SharedPairs.Pair_1ebea5751d
import TinylambOpt.ResearchProofs.SharedPairs.Pair_7e875b98a8
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchProofs.SharedPairs.Sig_fa1519b004
import TinylambOpt.ResearchProofs.SharedPairs.Sig_a521bc465f

/-!
The modeled encoding and decoding contracts support compressed columns without changing
the values observed by SQL scans.

Proved

- `Quadratic.ByteBudget` — `∀ side i h xs w extra oldBytes, certificate predict side i
  h xs w → extra + quote xs.length w < oldBytes → extra + (frame (encode predict side
  i h xs)).length < oldBytes`
- `Quadratic.PolynomialRun` — `∀ (a b c : Int) n side i, let q := fun (j : Int) =>
  a*j^2+b*j+c restore predict side i [q (-1),q (-2),q (-3)] (List.replicate n 0) =
  (List.range n).map (fun (j : Nat) => q j)`
- `Quadratic.ResidualRoundTrip` — `∀ side i h xs, restore predict side i h (encode
  predict side i h xs) = xs`
- `Quadratic.RestartSeed` — `∀ side i h xs, encode predict side i (h.take (3)) xs =
  encode predict side i h xs`
-/

namespace TinylambOpt.ResearchProofs.Compression.Predictors.Quadratic
open TinylambOpt.ResearchProofs.SharedPairs.Sig_a521bc465f.V1 (unzig_zig)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_fa1519b004.V1 (range_succ_cons ubytes_le_iff uleb_len_le_iff uleb_len_le_succ)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5125cdaef3.V1 (pack_length uleb_len_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1ebea5751d.V1 (byteCount_mono lt_two_pow_width uleb_len_le_one uleb_len_pos uleb_len_succ width_eq width_le_iff)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7e875b98a8.V1 (encode_length)

open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Predictors.Quadratic
open TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 0

/-! ## Shared wire / codec helpers (self-contained copies) -/







private theorem width_mono {n m : Nat} (h : n ≤ m) : width n ≤ width m := by
  by_cases hn : n = 0
  · subst n
    simp [width]
  · have hm : m ≠ 0 := by omega
    rw [width_eq n hn, width_eq m hm]
    have hlt : n < 2 ^ (m.log2 + 1) :=
      Nat.lt_of_le_of_lt h Nat.lt_log2_self
    have hlog : n.log2 < m.log2 + 1 := by exact (Nat.log2_lt hn).mpr hlt
    omega

private theorem ubytes_mono {n m : Nat} (h : n ≤ m) : ubytes n ≤ ubytes m := by
  have hw : width n ≤ width m := width_mono h
  unfold ubytes
  apply Nat.max_le.mpr
  constructor
  · exact Nat.le_max_left _ _
  · exact Nat.le_trans (Nat.div_le_div_right (by omega)) (Nat.le_max_right _ _)









private theorem uleb_length (n : Nat) : (uleb n).length = ubytes n := by
  have hub : 0 < ubytes n := by unfold ubytes; omega
  apply Nat.le_antisymm
  · exact (uleb_len_le_iff n (ubytes n) hub).mpr
      ((ubytes_le_iff n (ubytes n) hub).mp (Nat.le_refl _))
  · have hpos : 0 < (uleb n).length := uleb_len_pos n
    exact (ubytes_le_iff n (uleb n).length hpos).mpr (uleb_len_bound n)

/-! ## ResidualRoundTrip -/

theorem sound_ResidualRoundTrip : ResidualRoundTrip.Goal := by
  intro side i h xs
  induction xs generalizing i h with
  | nil => rfl
  | cons x xs ih =>
      simp only [encode, restore]
      have hx : predict i h side + unzig (zig (x - predict i h side)) = x := by
        rw [unzig_zig]
        omega
      rw [hx]
      exact congrArg (List.cons x) (ih (i + 1) (x :: h))

/-! ## ByteBudget -/

private theorem encode_cert_mem (side : Nat → Int) (i : Nat) (h : List Int) (xs : List Int)
    (w : Nat) (hc : certificate predict side i h xs w) :
    ∀ e ∈ encode predict side i h xs, e < 2 ^ w := by
  induction xs generalizing i h with
  | nil => simp [encode]
  | cons x xs ih =>
      intro e he
      simp only [encode, List.mem_cons] at he
      rcases he with rfl | he
      · have h0 := hc 0 (by simp)
        simpa using h0
      · apply ih (i + 1) (x :: h)
        · intro j hj
          have hc' := hc (j + 1) (by simp; omega)
          simpa [List.take_succ_cons, List.append_assoc, Nat.add_assoc, Nat.add_comm,
            Nat.add_left_comm] using hc'
        · exact he

private theorem width_encode_le (side : Nat → Int) (i : Nat) (h : List Int) (xs : List Int)
    (w : Nat) (hc : certificate predict side i h xs w) :
    width (peak (encode predict side i h xs)) ≤ w := by
  let es := encode predict side i h xs
  have hall : ∀ e ∈ es, e < 2 ^ w := by
    dsimp [es]
    exact encode_cert_mem side i h xs w hc
  by_cases hzero : peak es = 0
  · rw [hzero]
    simp [width]
  · rw [width_eq (peak es) hzero]
    have hlt : peak es < 2 ^ w := by
      cases hmax : es.max? with
      | none =>
          simp [peak, hmax] at hzero
      | some m =>
          have hmem : m ∈ es := List.max?_mem hmax
          have hpeak : peak es = m := by simp [peak, hmax]
          rw [hpeak]
          exact hall m hmem
    have hlog : (peak es).log2 < w := by exact (Nat.log2_lt hzero).mpr hlt
    omega

private theorem frame_length_le_quote (side : Nat → Int) (i : Nat) (h : List Int) (xs : List Int)
    (w : Nat) (hc : certificate predict side i h xs w) :
    (frame (encode predict side i h xs)).length ≤ quote xs.length w := by
  let es := encode predict side i h xs
  let w' := width (peak es)
  have hw' : w' ≤ w := by
    dsimp [w', es]
    exact width_encode_le side i h xs w hc
  have hes : es.length = xs.length := by
    dsimp [es]
    exact encode_length predict side i h xs
  have hub : ubytes w' ≤ ubytes w := ubytes_mono hw'
  have hbc : byteCount (es.length * w') ≤ byteCount (xs.length * w) := by
    apply byteCount_mono
    rw [hes]
    exact Nat.mul_le_mul_left xs.length hw'
  change (frame es).length ≤ quote xs.length w
  dsimp [frame, quote]
  simp only [List.length_append]
  rw [uleb_length es.length, uleb_length w', pack_length]
  dsimp [w'] at hbc hub hw' ⊢
  rw [hes] at hbc ⊢
  omega

theorem sound_ByteBudget : ByteBudget.Goal := by
  intro side i h xs w extra oldBytes hc hlt
  have hframe : (frame (encode predict side i h xs)).length ≤ quote xs.length w :=
    frame_length_le_quote side i h xs w hc
  omega

/-! ## RestartSeed -/

private theorem lag_take_three (h : List Int) (k : Nat) (hk : k < 3) :
    lag (h.take 3) k = lag h k := by
  have hk' : k = 0 ∨ k = 1 ∨ k = 2 := by omega
  rcases hk' with rfl | rfl | rfl <;>
    cases h with
    | nil => simp [lag]
    | cons a as =>
        cases as with
        | nil => simp [lag]
        | cons b bs =>
            cases bs with
            | nil => simp [lag]
            | cons c cs => simp [lag]

private theorem predict_eq_of_lag3 {h₁ h₂ : List Int} (i : Nat) (side : Nat → Int)
    (h0 : lag h₁ 0 = lag h₂ 0) (h1 : lag h₁ 1 = lag h₂ 1) (h2 : lag h₁ 2 = lag h₂ 2) :
    predict i h₁ side = predict i h₂ side := by
  simp [predict, h0, h1, h2]

private theorem encode_eq_of_lag3 (side : Nat → Int) :
    ∀ (i : Nat) (h₁ h₂ : List Int) (xs : List Int),
      lag h₁ 0 = lag h₂ 0 → lag h₁ 1 = lag h₂ 1 → lag h₁ 2 = lag h₂ 2 →
      encode predict side i h₁ xs = encode predict side i h₂ xs := by
  intro i h₁ h₂ xs
  induction xs generalizing i h₁ h₂ with
  | nil => simp [encode]
  | cons x xs ih =>
      intro hl0 hl1 hl2
      simp only [encode]
      have hp : predict i h₁ side = predict i h₂ side :=
        predict_eq_of_lag3 i side hl0 hl1 hl2
      rw [hp]
      apply congrArg (List.cons (zig (x - predict i h₂ side)))
      apply ih (i + 1) (x :: h₁) (x :: h₂)
      · simp [lag]
      · simpa [lag] using hl0
      · simpa [lag] using hl1

theorem sound_RestartSeed : RestartSeed.Goal := by
  intro side i h xs
  apply encode_eq_of_lag3 side i (h.take 3) h xs
  · exact lag_take_three h 0 (by omega)
  · exact lag_take_three h 1 (by omega)
  · exact lag_take_three h 2 (by omega)

private theorem restore_eq_of_lag3 (side : Nat → Int) :
    ∀ (i : Nat) (h₁ h₂ : List Int) (es : List Nat),
      lag h₁ 0 = lag h₂ 0 → lag h₁ 1 = lag h₂ 1 → lag h₁ 2 = lag h₂ 2 →
      restore predict side i h₁ es = restore predict side i h₂ es := by
  intro i h₁ h₂ es
  induction es generalizing i h₁ h₂ with
  | nil => simp [restore]
  | cons e es ih =>
      intro hl0 hl1 hl2
      simp only [restore]
      have hp : predict i h₁ side = predict i h₂ side :=
        predict_eq_of_lag3 i side hl0 hl1 hl2
      rw [hp]
      apply congrArg (List.cons (predict i h₂ side + unzig e))
      apply ih (i + 1) ((predict i h₂ side + unzig e) :: h₁)
        ((predict i h₂ side + unzig e) :: h₂)
      · simp [lag]
      · simpa [lag] using hl0
      · simpa [lag] using hl1

/-! ## PolynomialRun -/


private theorem poly_run_aux (a b c : Int) (side : Nat → Int) :
    ∀ (n step idx : Nat),
      restore predict side idx
          [a * ((step : Int) - 1)^2 + b * ((step : Int) - 1) + c,
           a * ((step : Int) - 2)^2 + b * ((step : Int) - 2) + c,
           a * ((step : Int) - 3)^2 + b * ((step : Int) - 3) + c]
          (List.replicate n 0) =
        (List.range n).map
          (fun (k : Nat) => a * ((step : Int) + (k : Int))^2 + b * ((step : Int) + (k : Int)) + c) := by
  intro n
  induction n with
  | zero =>
      intro step idx
      simp [restore]
  | succ n ih =>
      intro step idx
      simp only [List.replicate_succ, restore]
      have hpred :
          predict idx
            [a * ((step : Int) - 1)^2 + b * ((step : Int) - 1) + c,
             a * ((step : Int) - 2)^2 + b * ((step : Int) - 2) + c,
             a * ((step : Int) - 3)^2 + b * ((step : Int) - 3) + c] side =
          a * (step : Int)^2 + b * (step : Int) + c := by
        simp [predict, lag]
        grind
      rw [hpred]
      have hz : unzig 0 = 0 := by simp [unzig]
      rw [hz]
      simp only [Int.add_zero]
      have hstep1 : ((step + 1 : Nat) : Int) = (step : Int) + 1 := by omega
      have hnext :
          [a * (step : Int)^2 + b * (step : Int) + c,
           a * ((step : Int) - 1)^2 + b * ((step : Int) - 1) + c,
           a * ((step : Int) - 2)^2 + b * ((step : Int) - 2) + c] =
          [a * (((step + 1 : Nat) : Int) - 1)^2 + b * (((step + 1 : Nat) : Int) - 1) + c,
           a * (((step + 1 : Nat) : Int) - 2)^2 + b * (((step + 1 : Nat) : Int) - 2) + c,
           a * (((step + 1 : Nat) : Int) - 3)^2 + b * (((step + 1 : Nat) : Int) - 3) + c] := by
        rw [hstep1]
        have e1 : (step : Int) + 1 - 1 = (step : Int) := by omega
        have e2 : (step : Int) + 1 - 2 = (step : Int) - 1 := by omega
        have e3 : (step : Int) + 1 - 3 = (step : Int) - 2 := by omega
        rw [e1, e2, e3]
      -- restore pushes the new value on the history, so drop the stale fourth
      -- entry (the predictor only reads the newest three).
      have hdrop :
          restore predict side (idx + 1)
            [a * (step : Int)^2 + b * (step : Int) + c,
             a * ((step : Int) - 1)^2 + b * ((step : Int) - 1) + c,
             a * ((step : Int) - 2)^2 + b * ((step : Int) - 2) + c,
             a * ((step : Int) - 3)^2 + b * ((step : Int) - 3) + c]
            (List.replicate n 0) =
          restore predict side (idx + 1)
            [a * (((step + 1 : Nat) : Int) - 1)^2 + b * (((step + 1 : Nat) : Int) - 1) + c,
             a * (((step + 1 : Nat) : Int) - 2)^2 + b * (((step + 1 : Nat) : Int) - 2) + c,
             a * (((step + 1 : Nat) : Int) - 3)^2 + b * (((step + 1 : Nat) : Int) - 3) + c]
            (List.replicate n 0) := by
        rw [← hnext]
        apply restore_eq_of_lag3
        · simp [lag]
        · simp [lag]
        · simp [lag]
      rw [hdrop]
      rw [ih (step + 1) (idx + 1)]
      rw [range_succ_cons]
      simp only [List.map_cons, List.map_map]
      apply congrArg (List.cons (a * (step : Int)^2 + b * (step : Int) + c))
      apply List.map_congr_left
      intro k hk
      have hk1 : ((k + 1 : Nat) : Int) = (k : Int) + 1 := by omega
      change a * (((step + 1 : Nat) : Int) + (k : Int))^2 + b * (((step + 1 : Nat) : Int) + (k : Int)) + c =
        a * ((step : Int) + ((k + 1 : Nat) : Int))^2 + b * ((step : Int) + ((k + 1 : Nat) : Int)) + c
      rw [hstep1, hk1]
      have hidx : (step : Int) + 1 + (k : Int) = (step : Int) + ((k : Int) + 1) := by omega
      rw [hidx]

theorem sound_PolynomialRun : PolynomialRun.Goal := by
  intro a b c n side i
  dsimp
  have h := poly_run_aux a b c side n 0 i
  simpa using h

end TinylambOpt.ResearchProofs.Compression.Predictors.Quadratic
