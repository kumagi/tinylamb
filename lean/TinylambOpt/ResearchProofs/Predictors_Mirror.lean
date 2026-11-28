import TinylambOpt.ResearchProofs.SharedPairs.Pair_0014f88861
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchProofs.SharedPairs.Sig_59f6bbf559

/-!
The modeled encoding and decoding contracts support compressed columns without changing
the values observed by SQL scans.

Proved

- `Mirror.AlternatingRun` — `∀ v n side i, restore predict side i [-v] (List.replicate
  n 0) = (List.range n).map (fun j => (-1:Int)^j*v)`
- `Mirror.ByteBudget` — `∀ side i h xs w extra oldBytes, certificate predict side i h
  xs w → extra + quote xs.length w < oldBytes → extra + (frame (encode predict side i
  h xs)).length < oldBytes`
- `Mirror.ResidualRoundTrip` — `∀ side i h xs, restore predict side i h (encode predict
  side i h xs) = xs`
- `Mirror.RestartSeed` — `∀ side i h xs, encode predict side i (h.take (1)) xs = encode
  predict side i h xs`
-/

namespace TinylambOpt.ResearchProofs.Compression.Predictors.Mirror
open TinylambOpt.ResearchProofs.SharedPairs.Sig_59f6bbf559.V1 (unzig_zig)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0014f88861.V1 (byteCount_mono encode_length lt_two_pow_width max?_some_of_ne_nil ubytes_le_iff ubytes_mono ubytes_pos uleb_len_le_iff uleb_len_le_one uleb_len_le_succ uleb_len_le_ubytes uleb_len_pos uleb_len_succ width_eq width_le_iff width_peak_le_of_bound)

open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Predictors.Mirror
open TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 0

/-! ## zig / encode / restore helpers -/


/-- Any predictor round-trips: `zig`/`unzig` are inverse and encoder and
    decoder prepend the reconstructed value to the history in lockstep. -/
private theorem residual_roundtrip (p : Predict) :
    ∀ (side : Nat → Int) (i : Nat) (h xs : List Int),
      restore p side i h (encode p side i h xs) = xs
  | side, i, h, [] => rfl
  | side, i, h, x :: xs => by
      simp only [encode, restore]
      have hx : p i h side + unzig (zig (x - p i h side)) = x := by
        rw [unzig_zig]
        omega
      rw [hx]
      exact congrArg (fun ys => x :: ys) (residual_roundtrip p side (i+1) (x :: h) xs)


/-! ## wire arithmetic helpers -/
















/-! ## Mirror-specific helpers -/

/-- The mirror predictor reads only the newest history entry: this is used for
    both the restart-seed and the byte-budget argument. -/
private theorem predict_eq (h : List Int) (side : Nat → Int) (i : Nat) :
    Mirror.predict i h side = -(lag h 0) := by
  rfl

/-- Two seeds with the same newest value produce identical residual streams. -/
private theorem encode_of_same_head {h₁ h₂ : List Int} (hh : lag h₁ 0 = lag h₂ 0) :
    ∀ (side : Nat → Int) (i : Nat) (xs : List Int),
      encode Mirror.predict side i h₁ xs = encode Mirror.predict side i h₂ xs
  | side, i, [] => rfl
  | side, i, x :: xs => by
      simp only [encode]
      rw [predict_eq, predict_eq, hh]
      rw [encode_of_same_head (h₁ := x :: h₁) (h₂ := x :: h₂) (by simp [lag]) side (i+1) xs]

private theorem encode_bounded (side : Nat → Int) (i : Nat) (h : List Int)
    (xs : List Int) (w : Nat)
    (hcert : ∀ j < xs.length,
      zig ((xs[j]?.getD 0) - Mirror.predict (i+j) ((xs.take j).reverse ++ h) side) < 2 ^ w) :
    ∀ e ∈ encode Mirror.predict side i h xs, e < 2 ^ w := by
  induction xs generalizing i h with
  | nil => simp [encode]
  | cons x xs ih =>
      intro e he
      simp only [encode, List.mem_cons] at he
      rcases he with rfl | he
      · simpa using hcert 0 (by simp)
      · apply ih (i := i + 1) (h := x :: h)
        · intro j hj
          have hc := hcert (j + 1) (Nat.succ_lt_succ hj)
          simpa [Nat.add_assoc, Nat.add_comm, Nat.add_left_comm, List.reverse_cons,
            List.append_assoc] using hc
        · exact he

private theorem frame_length_le_quote (es : List Nat) (n w : Nat) (hlen : es.length = n)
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

/-! ## goals -/

theorem sound_ResidualRoundTrip : Mirror.ResidualRoundTrip.Goal := by
  intro side i h xs
  exact residual_roundtrip Mirror.predict side i h xs

theorem sound_ByteBudget : Mirror.ByteBudget.Goal := by
  intro side i h xs w extra oldBytes hcert hlt
  let es := encode Mirror.predict side i h xs
  have hcert' : ∀ j < xs.length,
      zig ((xs[j]?.getD 0) - Mirror.predict (i+j) ((xs.take j).reverse ++ h) side) < 2 ^ w := by
    intro j hj
    simpa [certificate] using hcert j hj
  have hb : ∀ e ∈ es, e < 2 ^ w := by
    dsimp [es]
    exact encode_bounded side i h xs w hcert'
  have hw : width (peak es) ≤ w := width_peak_le_of_bound hb
  have hlen : es.length = xs.length := by
    dsimp [es]
    exact encode_length Mirror.predict side i h xs
  have hf : (frame es).length ≤ quote xs.length w := frame_length_le_quote es xs.length w hlen hw
  have hsum : extra + (frame es).length ≤ extra + quote xs.length w := Nat.add_le_add_left hf extra
  simpa [es] using Nat.lt_of_le_of_lt hsum hlt

theorem sound_RestartSeed : Mirror.RestartSeed.Goal := by
  intro side i h xs
  apply encode_of_same_head
  cases h with
  | nil => simp [lag]
  | cons a as => simp [lag]

/-- An alternating zero-residual run: after each step the newest history entry
    is the negation of the previous one. -/
private theorem neg_one_pow_succ_mul (a : Int) (j : Nat) :
    (-1 : Int)^(j+1) * (-a) = (-1)^j * a := by
  rw [show j+1 = Nat.succ j by omega, Int.pow_succ]
  grind

private theorem restore_zeros (side : Nat → Int) (i n : Nat) (h : List Int) :
    restore Mirror.predict side i h (List.replicate n 0) =
      (List.range n).map (fun j => (-1 : Int)^j * (-(lag h 0))) := by
  induction n generalizing i h with
  | zero => rfl
  | succ n ih =>
      simp only [List.replicate_succ, restore]
      have hz : unzig 0 = 0 := by simp [unzig]
      rw [hz]
      rw [predict_eq]
      rw [ih]
      rw [List.range_succ_eq_map, List.map_cons, List.map_map]
      congr 1
      · simp
      · apply List.map_congr_left
        intro j hj
        simp [lag]
        symm
        exact neg_one_pow_succ_mul (lag h 0) j

theorem sound_AlternatingRun : Mirror.AlternatingRun.Goal := by
  intro v n side i
  rw [restore_zeros]
  simp [lag]

end TinylambOpt.ResearchProofs.Compression.Predictors.Mirror
