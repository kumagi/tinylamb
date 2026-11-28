import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f62bad6a9
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchProofs.SharedPairs.Sig_e81f145ae6

/-!
The modeled encoding and decoding contracts support compressed columns without changing
the values observed by SQL scans.

Proved

- `Previous.ByteBudget` — `∀ side i h xs w extra oldBytes, certificate predict side i h
  xs w → extra + quote xs.length w < oldBytes → extra + (frame (encode predict side i
  h xs)).length < oldBytes`
- `Previous.FlatRun` — `∀ v n side i, encode predict side i [v] (List.replicate n v) =
  List.replicate n 0`
- `Previous.ResidualRoundTrip` — `∀ side i h xs, restore predict side i h (encode
  predict side i h xs) = xs`
- `Previous.RestartSeed` — `∀ side i h xs, encode predict side i (h.take (1)) xs =
  encode predict side i h xs`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Compression.Predictors.Previous
open TinylambOpt.ResearchProofs.SharedPairs.Sig_e81f145ae6.V1 (lt_two_pow_width ubytes_le_iff uleb_len_le uleb_len_le_one uleb_len_le_succ uleb_len_pos uleb_len_succ unzig_zig width_eq width_le_iff)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f62bad6a9.V1 (lag_take_one max?_some_of_ne_nil)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Predictors

/-! Local wire-level facts ( specialised copies of the corresponding lemmas in
`ResearchProofs.Compression.Wire`) so this file verifies independently. -/










private theorem uleb_len (n : Nat) : (uleb n).length = ubytes n := by
  have hlenpos : 0 < (uleb n).length := uleb_len_pos n
  have hubpos : 0 < ubytes n := by unfold ubytes; omega
  apply Nat.le_antisymm
  · exact (uleb_len_le n (ubytes n) hubpos).mpr
      ((ubytes_le_iff n (ubytes n) hubpos).mp (Nat.le_refl _))
  · exact (ubytes_le_iff n (uleb n).length hlenpos).mpr
      ((uleb_len_le n (uleb n).length hlenpos).mp (Nat.le_refl _))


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

private theorem byteCount_mono' {a b : Nat} (hab : a ≤ b) : byteCount a ≤ byteCount b := by
  unfold byteCount
  exact Nat.div_le_div_right (by omega)



private theorem encode_eq_of_lag_eq (side : Nat → Int) (i : Nat) (h₁ h₂ : List Int) (xs : List Int)
    (hlag : lag h₁ 0 = lag h₂ 0) :
    encode Previous.predict side i h₁ xs = encode Previous.predict side i h₂ xs := by
  induction xs generalizing i h₁ h₂ with
  | nil => simp [encode]
  | cons x xs ih =>
      simp only [encode]
      have hp : Previous.predict i h₁ side = Previous.predict i h₂ side := by
        dsimp [Previous.predict]
        rw [hlag]
      rw [hp]
      congr 1
      apply ih
      simp [lag]

private theorem encode_length (side : Nat → Int) (i : Nat) (h xs : List Int) :
    (encode Previous.predict side i h xs).length = xs.length := by
  induction xs generalizing i h with
  | nil => simp [encode]
  | cons x xs ih => simp [encode, ih]

private theorem flat_encode (v : Int) (n : Nat) (side : Nat → Int) (i : Nat) (h : List Int)
    (hlag : lag h 0 = v) :
    encode Previous.predict side i h (List.replicate n v) = List.replicate n 0 := by
  induction n generalizing i h with
  | zero => simp [encode]
  | succ n ih =>
      simp only [List.replicate_succ, encode]
      have hp : Previous.predict i h side = v := by
        dsimp [Previous.predict]
        exact hlag
      rw [hp]
      simp [zig]
      have hlag' : lag (v :: h) 0 = v := by simp [lag]
      rw [ih (i + 1) (v :: h) hlag']

private theorem encode_residuals_lt (side : Nat → Int) (i : Nat) (h xs : List Int) (w : Nat)
    (hcert : certificate Previous.predict side i h xs w) :
    ∀ e ∈ encode Previous.predict side i h xs, e < 2 ^ w := by
  induction xs generalizing i h with
  | nil => simp [encode]
  | cons x xs ih =>
      have hhead : zig (x - Previous.predict i h side) < 2 ^ w := by
        have h0 := hcert 0 (by simp)
        simpa [Previous.predict, lag] using h0
      have htailcert : certificate Previous.predict side (i + 1) (x :: h) xs w := by
        intro j hj
        have hj' : j + 1 < (x :: xs).length := by simp; omega
        have hc := hcert (j + 1) hj'
        simpa [Previous.predict, lag, List.take_succ_cons, List.reverse_cons,
          List.append_assoc, Nat.add_assoc, Nat.add_comm, Nat.add_left_comm] using hc
      have htail := ih (i + 1) (x :: h) htailcert
      intro e he
      simp only [encode, List.mem_cons] at he
      rcases he with rfl | he
      · exact hhead
      · exact htail e he

theorem sound_ResidualRoundTrip : Previous.ResidualRoundTrip.Goal := by
  intro side i h xs
  induction xs generalizing i h with
  | nil => simp [encode, restore]
  | cons x xs ih =>
      simp only [encode, restore]
      rw [unzig_zig]
      have hx : Previous.predict i h side + (x - Previous.predict i h side) = x := by omega
      rw [hx]
      congr 1
      exact ih (i + 1) (x :: h)

theorem sound_ByteBudget : Previous.ByteBudget.Goal := by
  intro side i h xs w extra oldBytes hcert hlt
  let es := encode Previous.predict side i h xs
  have hes_bound : ∀ e ∈ es, e < 2 ^ w := by
    dsimp [es]
    exact encode_residuals_lt side i h xs w hcert
  have hw_le : width (peak es) ≤ w := by
    by_cases hes : es = []
    · rw [hes]
      simp [peak, width]
    · obtain ⟨m, hm⟩ := max?_some_of_ne_nil hes
      have hmprops := List.max?_eq_some_iff.mp hm
      have hm_lt : m < 2 ^ w := hes_bound m hmprops.1
      have hp : peak es = m := by simp [peak, hm]
      rw [hp]
      by_cases hm0 : m = 0
      · simp [hm0, width]
      · exact (width_le_iff m w hm0).mpr hm_lt
  have hlen_es : es.length = xs.length := by
    dsimp [es]
    exact encode_length side i h xs
  have hubpos : 0 < ubytes w := by unfold ubytes; omega
  have hwlt : w < 128 ^ ubytes w := (ubytes_le_iff w (ubytes w) hubpos).mp (Nat.le_refl _)
  have hw'lt : width (peak es) < 128 ^ ubytes w := Nat.lt_of_le_of_lt hw_le hwlt
  have hub_le : ubytes (width (peak es)) ≤ ubytes w :=
    (ubytes_le_iff (width (peak es)) (ubytes w) hubpos).mpr hw'lt
  have hbc_le : byteCount (es.length * width (peak es)) ≤ byteCount (xs.length * w) := by
    apply byteCount_mono'
    rw [hlen_es]
    exact Nat.mul_le_mul_left xs.length hw_le
  have hpack_len : (pack (width (peak es)) es).length =
      byteCount (es.length * width (peak es)) := by
    simp [pack, little]
  have hframe_len : (frame es).length =
      1 + ubytes es.length + ubytes (width (peak es)) + byteCount (es.length * width (peak es)) := by
    simp [frame, uleb_len, hpack_len]
    omega
  rw [hlen_es] at hbc_le
  have hframe_le : (frame es).length ≤ quote xs.length w := by
    rw [hframe_len]
    dsimp [quote]
    rw [hlen_es]
    omega
  change extra + (frame es).length < oldBytes
  omega

theorem sound_RestartSeed : Previous.RestartSeed.Goal := by
  intro side i h xs
  exact encode_eq_of_lag_eq side i (h.take 1) h xs (lag_take_one h)

theorem sound_FlatRun : Previous.FlatRun.Goal := by
  intro v n side i
  exact flat_encode v n side i [v] (by simp [lag])

end TinylambOpt.ResearchProofs.Compression.Predictors.Previous
