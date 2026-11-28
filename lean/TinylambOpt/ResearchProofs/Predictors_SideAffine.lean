import TinylambOpt.ResearchProofs.SharedPairs.Pair_0014f88861
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchProofs.SharedPairs.Sig_59f6bbf559

/-!
The modeled encoding and decoding contracts support compressed columns without changing
the values observed by SQL scans.

Proved

- `SideAffine.ByteBudget` — `∀ base slope side i h xs w extra oldBytes, certificate
  (predict base slope) side i h xs w → extra + quote xs.length w < oldBytes → extra +
  (frame (encode (predict base slope) side i h xs)).length < oldBytes`
- `SideAffine.ProportionalColumns` — `∀ base slope side i n, encode (predict base
  slope) side i [] ((List.range n).map (fun j => base+slope*side (i+j))) =
  List.replicate n 0`
- `SideAffine.ResidualRoundTrip` — `∀ base slope side i h xs, restore (predict base
  slope) side i h (encode (predict base slope) side i h xs) = xs`
- `SideAffine.RestartSeed` — `∀ base slope side i h xs, encode (predict base slope)
  side i (h.take (0)) xs = encode (predict base slope) side i h xs`
-/

namespace TinylambOpt.ResearchProofs.Compression.Predictors.SideAffine
open TinylambOpt.ResearchProofs.SharedPairs.Sig_59f6bbf559.V1 (unzig_zig)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0014f88861.V1 (byteCount_mono encode_length lt_two_pow_width max?_some_of_ne_nil ubytes_le_iff ubytes_mono ubytes_pos uleb_len_le_iff uleb_len_le_one uleb_len_le_succ uleb_len_le_ubytes uleb_len_pos uleb_len_succ width_eq width_le_iff width_peak_le_of_bound)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Predictors.SideAffine

set_option maxHeartbeats 0
set_option maxRecDepth 10000

/-! ## zig / encode / restore helpers -/



private theorem restore_encode (p : Predict) (side : Nat → Int) :
    ∀ (i : Nat) (h xs : List Int), restore p side i h (encode p side i h xs) = xs
  | _, _, [] => by simp [encode, restore]
  | i, h, x :: xs => by
      simp only [encode, restore]
      rw [unzig_zig]
      have hx : p i h side + (x - p i h side) = x := by omega
      rw [hx]
      rw [restore_encode p side (i + 1) (x :: h) xs]

/-! ## wire arithmetic helpers -/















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


/-! ## SideAffine-specific helpers -/

private theorem encode_history_irrelevant (base slope : Int) (side : Nat → Int) :
    ∀ (i : Nat) (h h' : List Int) (xs : List Int),
      encode (predict base slope) side i h xs = encode (predict base slope) side i h' xs
  | _, _, _, [] => by simp [encode]
  | i, h, h', x :: xs => by
      simp only [encode]
      simp [predict]
      rw [encode_history_irrelevant base slope side (i + 1) (x :: h) (x :: h') xs]

private theorem encode_append_affine (base slope : Int) (side : Nat → Int) :
    ∀ (i : Nat) (xs ys : List Int),
      encode (predict base slope) side i [] (xs ++ ys) =
        encode (predict base slope) side i [] xs ++
          encode (predict base slope) side (i + xs.length) [] ys
  | i, [], ys => by simp [encode]
  | i, x :: xs, ys => by
      simp only [List.cons_append, encode, List.length_cons]
      rw [encode_history_irrelevant base slope side (i + 1) [x] [] (xs ++ ys)]
      rw [encode_history_irrelevant base slope side (i + 1) [x] [] xs]
      rw [encode_append_affine base slope side (i + 1) xs ys]
      simp [Nat.add_comm, Nat.add_left_comm]

private theorem encode_bounded (base slope : Int) (side : Nat → Int) (i : Nat) (h : List Int)
    (xs : List Int) (w : Nat)
    (hcert : ∀ j < xs.length, zig ((xs[j]?.getD 0) - (base + slope * side (i + j))) < 2 ^ w) :
    ∀ e ∈ encode (predict base slope) side i h xs, e < 2 ^ w := by
  induction xs generalizing i h with
  | nil => simp [encode]
  | cons x xs ih =>
      intro e he
      simp only [encode, List.mem_cons] at he
      rcases he with rfl | he
      · simpa [predict] using hcert 0 (by simp)
      · apply (ih (i := i + 1) (h := x :: h))
        · intro j hj
          have hc := hcert (j + 1) (by simpa using Nat.succ_lt_succ hj)
          simpa [predict, Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using hc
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
  rw [hlen] at h1 ⊢
  simp only [List.length_append]
  rw [h3]
  omega

private theorem replicate_succ_append (n : Nat) (a : Nat) :
    List.replicate n a ++ [a] = List.replicate (n + 1) a := by
  induction n with
  | zero => simp
  | succ n ih => simp [List.replicate_succ, ih]

/-! ## goals -/

theorem sound_ResidualRoundTrip :
    TinylambOpt.ResearchGoals.Compression.Predictors.SideAffine.ResidualRoundTrip.Goal := by
  intro base slope side i h xs
  exact restore_encode (predict base slope) side i h xs

theorem sound_ByteBudget :
    TinylambOpt.ResearchGoals.Compression.Predictors.SideAffine.ByteBudget.Goal := by
  intro base slope side i h xs w extra oldBytes hcert hlt
  let es := encode (predict base slope) side i h xs
  have hcert' : ∀ j < xs.length,
      zig ((xs[j]?.getD 0) - (base + slope * side (i + j))) < 2 ^ w := by
    intro j hj
    simpa [certificate, predict] using hcert j hj
  have hb : ∀ e ∈ es, e < 2 ^ w := by
    dsimp [es]
    exact encode_bounded base slope side i h xs w hcert'
  have hw : width (peak es) ≤ w := width_peak_le_of_bound hb
  have hlen : es.length = xs.length := by
    dsimp [es]
    exact encode_length (predict base slope) side i h xs
  have hf : (frame es).length ≤ quote xs.length w := frame_length_le_quote es xs.length w hlen hw
  have hsum : extra + (frame es).length ≤ extra + quote xs.length w := Nat.add_le_add_left hf extra
  simpa [es] using Nat.lt_of_le_of_lt hsum hlt

theorem sound_RestartSeed :
    TinylambOpt.ResearchGoals.Compression.Predictors.SideAffine.RestartSeed.Goal := by
  intro base slope side i h xs
  exact encode_history_irrelevant base slope side i (h.take 0) h xs

theorem sound_ProportionalColumns :
    TinylambOpt.ResearchGoals.Compression.Predictors.SideAffine.ProportionalColumns.Goal := by
  intro base slope side i n
  induction n generalizing i with
  | zero => simp [encode]
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.map_singleton]
      rw [encode_append_affine base slope side i
        ((List.range n).map (fun j => base + slope * side (i + j)))
        [base + slope * side (i + n)]]
      simp only [List.length_map, List.length_range]
      rw [ih i]
      have hzero : encode (predict base slope) side (i + n) []
          [base + slope * side (i + n)] = [0] := by
        simp [encode, predict, zig]
      rw [hzero]
      exact replicate_succ_append n 0

end TinylambOpt.ResearchProofs.Compression.Predictors.SideAffine
