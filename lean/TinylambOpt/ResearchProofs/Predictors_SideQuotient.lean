import TinylambOpt.ResearchProofs.SharedPairs.Pair_aba13dc4c9
import TinylambOpt.ResearchGoals.Compression.Predictors
import TinylambOpt.ResearchProofs.SharedPairs.Sig_e81f145ae6

/-!
The modeled encoding and decoding contracts support compressed columns without changing
the values observed by SQL scans.

Proved

- `SideQuotient.ByteBudget` — `∀ period side i h xs w extra oldBytes, certificate
  (predict period) side i h xs w → extra + quote xs.length w < oldBytes → extra +
  (frame (encode (predict period) side i h xs)).length < oldBytes`
- `SideQuotient.DateProjection` — `∀ period side i n, restore (predict period) side i
  [] (List.replicate n 0) = (List.range n).map (fun j => side (i+j)/(period+1:Nat))`
- `SideQuotient.ResidualRoundTrip` — `∀ period side i h xs, restore (predict period)
  side i h (encode (predict period) side i h xs) = xs`
- `SideQuotient.RestartSeed` — `∀ period side i h xs, encode (predict period) side i
  (h.take (0)) xs = encode (predict period) side i h xs`
-/

namespace TinylambOpt.ResearchProofs.Compression.Predictors.SideQuotient
open TinylambOpt.ResearchProofs.SharedPairs.Sig_e81f145ae6.V1 (lt_two_pow_width ubytes_le_iff uleb_len_le uleb_len_le_one uleb_len_le_succ uleb_len_pos uleb_len_succ unzig_zig width_le_iff)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_aba13dc4c9.V1 (encode_length max?_some_of_ne_nil pack_length ubytes_pos width_eq)

open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.Compression.Predictors
open TinylambOpt.ResearchGoals.Compression.Predictors.SideQuotient

set_option maxHeartbeats 0
set_option maxRecDepth 10000

abbrev P := TinylambOpt.ResearchGoals.Compression.Predictors.SideQuotient.predict

/-! ## generic encode/restore helpers -/


private theorem encode_restore (p : Predict) (side : Nat → Int) (i : Nat) (h : List Int) :
    ∀ xs, restore p side i h (encode p side i h xs) = xs := by
  intro xs
  induction xs generalizing i h with
  | nil => simp [encode, restore]
  | cons x xs ih =>
      simp only [encode, restore]
      have hfirst : p i h side + unzig (zig (x - p i h side)) = x := by
        rw [unzig_zig]
        omega
      rw [hfirst]
      rw [ih]



private theorem peak_mem {xs : List Nat} (hne : xs ≠ []) : peak xs ∈ xs := by
  obtain ⟨m, hm⟩ := max?_some_of_ne_nil hne
  have hmprops := List.max?_eq_some_iff.mp hm
  have hp : peak xs = m := by simp [peak, hm]
  rw [hp]
  exact hmprops.1

private theorem encode_lt_of_certificate (p : Predict) (side : Nat → Int) (i : Nat)
    (h : List Int) (xs : List Int) (w : Nat) (hc : certificate p side i h xs w) :
    ∀ e ∈ encode p side i h xs, e < 2 ^ w := by
  induction xs generalizing i h with
  | nil => simp [encode]
  | cons x xs ih =>
      dsimp [certificate] at hc
      have hhead : zig (x - p i h side) < 2 ^ w := by
        have hh := hc 0 (by simp)
        simpa using hh
      have hctail : certificate p side (i + 1) (x :: h) xs w := by
        intro j hj
        have hc1 := hc (j + 1) (by simpa using Nat.succ_lt_succ hj)
        rw [show i + (j + 1) = i + (1 + j) by omega] at hc1
        simpa [Nat.add_assoc, List.take_succ_cons, List.reverse_cons, List.append_assoc] using hc1
      have htail := ih (i + 1) (x :: h) hctail
      simp only [encode, List.mem_cons]
      intro e he
      rcases he with rfl | he
      · exact hhead
      · exact htail e he

private theorem history_irrelevant (p : Predict) (side : Nat → Int)
    (hind : ∀ i h, p i h side = p i [] side) :
    ∀ (i : Nat) (h h' : List Int) (xs : List Int),
      encode p side i h xs = encode p side i h' xs ∧
      ∀ es, restore p side i h es = restore p side i h' es := by
  intro i h h' xs
  constructor
  · induction xs generalizing i h h' with
    | nil => simp [encode]
    | cons x xs ih =>
        simp only [encode]
        rw [hind i h, hind i h']
        rw [ih (i + 1) (x :: h) (x :: h')]
  · intro es
    induction es generalizing i h h' with
    | nil => simp [restore]
    | cons e es ih =>
        simp only [restore]
        rw [hind i h, hind i h']
        rw [ih (i + 1) ((p i [] side + unzig e) :: h) ((p i [] side + unzig e) :: h')]

/-! ## wire arithmetic helpers (local, so this file is self-contained) -/




private theorem width_le_of_lt_pow {n w : Nat} (h : n < 2 ^ w) : width n ≤ w := by
  by_cases hn : n = 0
  · subst n
    simp [width]
  · exact (width_le_iff n w hn).mpr h









private theorem byteCount_mono {a b : Nat} (h : a ≤ b) : byteCount a ≤ byteCount b := by
  unfold byteCount
  exact Nat.div_le_div_right (Nat.add_le_add_right h 7)

private theorem range_map_shift (f : Nat → Int) (i n : Nat) :
    (List.range (n + 1)).map (fun j => f (i + j)) =
      f i :: (List.range n).map (fun j => f ((i + 1) + j)) := by
  apply List.ext_getElem
  · simp
  · intro k hk1 hk2
    cases k with
    | zero => simp
    | succ k =>
        simp only [List.getElem_cons_succ, List.getElem_map, List.getElem_range]
        congr 1
        omega

/-! ## the four SideQuotient goals -/

theorem sound_ResidualRoundTrip :
    TinylambOpt.ResearchGoals.Compression.Predictors.SideQuotient.ResidualRoundTrip.Goal := by
  intro period side i h xs
  exact encode_restore (P period) side i h xs

theorem sound_ByteBudget :
    TinylambOpt.ResearchGoals.Compression.Predictors.SideQuotient.ByteBudget.Goal := by
  intro period side i h xs w extra oldBytes hc hlt
  let p := P period
  let es := encode p side i h xs
  have hall : ∀ e ∈ es, e < 2 ^ w := by
    dsimp [es]
    exact encode_lt_of_certificate p side i h xs w (by simpa [p] using hc)
  have hwle : width (peak es) ≤ w := by
    by_cases he : es = []
    · rw [he]
      simp [peak, width]
    · have hp : peak es < 2 ^ w := hall (peak es) (peak_mem he)
      exact width_le_of_lt_pow hp
  have hlen : es.length = xs.length := by
    dsimp [es]
    exact encode_length p side i h xs
  have hframe : (frame es).length ≤ quote xs.length w := by
    simp only [frame, quote, List.length_append, List.length_cons, List.length_nil, Nat.zero_add]
    have hposw : 0 < ubytes w := ubytes_pos w
    have hwlt : w < 128 ^ ubytes w :=
      (ubytes_le_iff w (ubytes w) hposw).mp (by omega)
    have hulebN : (uleb es.length).length ≤ ubytes es.length := by
      apply (uleb_len_le es.length (ubytes es.length) (ubytes_pos es.length)).mpr
      exact (ubytes_le_iff es.length (ubytes es.length) (ubytes_pos es.length)).mp (by omega)
    have hulebW : (uleb (width (peak es))).length ≤ ubytes w := by
      apply (uleb_len_le (width (peak es)) (ubytes w) hposw).mpr
      exact Nat.lt_of_le_of_lt hwle hwlt
    rw [pack_length]
    rw [hlen] at hulebN ⊢
    have hmul : xs.length * width (peak es) ≤ xs.length * w := Nat.mul_le_mul_left _ hwle
    have hbc := byteCount_mono hmul
    omega
  have hres : extra + (frame es).length < oldBytes := by omega
  simpa [es] using hres

theorem sound_RestartSeed :
    TinylambOpt.ResearchGoals.Compression.Predictors.SideQuotient.RestartSeed.Goal := by
  intro period side i h xs
  have hind : ∀ j (hh : List Int), P period j hh side = P period j [] side := by
    intro j hh
    rfl
  exact (history_irrelevant (P period) side hind i (h.take 0) h xs).1

theorem sound_DateProjection :
    TinylambOpt.ResearchGoals.Compression.Predictors.SideQuotient.DateProjection.Goal := by
  intro period side i n
  have aux : ∀ (j : Nat) (hh : List Int) (m : Nat),
      restore (P period) side j hh (List.replicate m 0) =
        (List.range m).map (fun t => side (j + t) / ((period : Int) + 1)) := by
    intro j hh m
    induction m generalizing j hh with
    | zero => simp [restore]
    | succ m ih =>
        simp only [restore, List.replicate_succ]
        simp [TinylambOpt.ResearchGoals.Compression.Predictors.SideQuotient.predict, unzig]
        rw [ih (j + 1) ((side j / ((period : Int) + 1)) :: hh)]
        rw [range_map_shift (fun k => side k / ((period : Int) + 1)) j m]
  simpa using aux i [] n

end TinylambOpt.ResearchProofs.Compression.Predictors.SideQuotient
