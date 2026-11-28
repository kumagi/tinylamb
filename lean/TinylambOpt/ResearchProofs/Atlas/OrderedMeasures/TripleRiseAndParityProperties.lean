import TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e
import TinylambOpt.ResearchProofs.SharedPairs.Pair_0b747c6982
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved (8 claims, including the following)

- `AlternatingBalance.BackwardPhase` — `∀ x, measure x.reverse =
  (-1:Int)^(x.length-1)*measure x`
- `AlternatingBalance.DuplicateCancellation` — `∀ x n, measure (x.flatMap (repeated n))
  = if n%2 == 0 then 0 else measure x`
- `AlternatingBalance.ParityCarry` — `∀ x y, measure (x++y) = measure x +
  (-1:Int)^x.length*measure y`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.OrderedMeasures.TripleRiseAndParityProperties
open TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e.V1 (alt alt_append alt_cons alt_shift measure_alt measure_cons measure_repeated measure_singleton neg_one_pow_even neg_one_pow_mod neg_one_pow_odd neg_one_pow_succ)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0b747c6982.V1 (cart_cons cart_countP cart_countP_repeated countP_false countP_flatMap countP_flatMap_repeated countP_map_comp countP_repeated measureNat measureNat_cons measureNat_eq_midSum measureNat_expand midSum midSum_cons natCast_prod_sum_map natCast_sum_map pairs_cons pairs_countP_append pairs_countP_eq pairs_countP_left pairs_expand_countP pairs_fst_mem pairs_mem_rising pairs_prepend_block_countP pairs_repeated_countP prepend_block_measureNat sum_map_add sum_replicate_nat triples_cons zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.TripleRise
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.AlternatingBalance
open TinylambOpt.ResearchGoals.PairAggregates (choose2)

/-! Proofs for the eight assigned Atlas goals:
    TripleRise.MiddlePivot / StrictPage / StableExpand and
    AlternatingBalance.ParityCarry / BackwardPhase / PeriodicParity /
    DuplicateCancellation / ShiftResidue.
    Brute-force checks over all lists of length <= 4 over [-2,2] (and n <= 4)
    found no counterexample for any of the eight statements. -/

/-! ### Generic list helpers (TripleRise) -/









/-! ### Pair / triple enumeration helpers -/








/-! ### Binomial coefficient recurrences -/

private theorem choose2_step (n : Nat) :
    choose2 (n + 2) = choose2 (n + 1) + (n + 1) := by
  unfold choose2
  simp only [show n + 2 - 1 = n + 1 by omega, show n + 1 - 1 = n by omega]
  rw [show (n + 2) * (n + 1) = (n + 1) * n + 2 * (n + 1) by grind,
    Nat.mul_comm 2 (n + 1), Nat.add_mul_div_right _ _ (by decide)]

private theorem choose2_succ (n : Nat) : choose2 (n + 1) = choose2 n + n := by
  cases n with
  | zero => rfl
  | succ n => exact choose2_step n

private theorem pairs_length (x : Series) : (pairs x).length = choose2 x.length := by
  induction x with
  | nil => rfl
  | cons a xs ih =>
      rw [pairs_cons, List.length_append, List.length_map, ih]
      simp only [List.length_cons]
      rw [choose2_succ]
      omega

private theorem choose3_step (n : Nat) :
    choose3 (n + 3) = choose3 (n + 2) + choose2 (n + 2) := by
  unfold choose3 choose2
  simp only [show n + 3 - 1 = n + 2 by omega,
    show n + 3 - 2 = n + 1 by omega, show n + 2 - 1 = n + 1 by omega,
    show n + 2 - 2 = n by omega]
  have hb : 2 ∣ (n + 2) * (n + 1) := by
    rcases Nat.mod_two_eq_zero_or_one n with h | h
    · have hd : 2 ∣ n + 2 := by omega
      exact Nat.dvd_mul_right_of_dvd hd (n + 1)
    · have hd : 2 ∣ n + 1 := by omega
      exact Nat.dvd_mul_left_of_dvd hd (n + 2)
  have h2 : 2 ∣ (n + 2) * (n + 1) * n := Nat.dvd_mul_right_of_dvd hb n
  have h3 : 3 ∣ (n + 2) * (n + 1) * n := by
    have hm := Nat.mod_lt n (by decide : 0 < 3)
    rcases (show n % 3 = 0 ∨ n % 3 = 1 ∨ n % 3 = 2 by omega) with h | h | h
    · have hd : 3 ∣ n := Nat.dvd_of_mod_eq_zero h
      simpa [Nat.mul_assoc, Nat.mul_comm] using
        Nat.dvd_mul_right_of_dvd hd ((n + 2) * (n + 1))
    · have hd : 3 ∣ n + 2 := by
        apply Nat.dvd_iff_mod_eq_zero.mpr
        omega
      simpa [Nat.mul_assoc, Nat.mul_comm] using
        Nat.dvd_mul_right_of_dvd hd ((n + 1) * n)
    · have hd : 3 ∣ n + 1 := by
        apply Nat.dvd_iff_mod_eq_zero.mpr
        omega
      simpa [Nat.mul_assoc, Nat.mul_comm, Nat.mul_left_comm] using
        Nat.dvd_mul_left_of_dvd hd ((n + 2) * n)
  have hc : 6 ∣ (n + 2) * (n + 1) * n :=
    (by decide : Nat.Coprime 2 3).mul_dvd_of_dvd_of_dvd h2 h3
  have h3B : 6 ∣ 3 * ((n + 2) * (n + 1)) := by
    rcases hb with ⟨k, hk⟩
    refine ⟨k, ?_⟩
    rw [hk]
    simp [Nat.mul_assoc, Nat.mul_comm]
  have hAC : (n + 3) * (n + 2) * (n + 1) =
      (n + 2) * (n + 1) * n + 3 * ((n + 2) * (n + 1)) := by grind
  rw [hAC, Nat.add_div (by decide),
    Nat.mod_eq_zero_of_dvd hc, Nat.mod_eq_zero_of_dvd h3B]
  simp only [Nat.add_zero]
  rcases hb with ⟨k, hk⟩
  rw [hk]
  simp [Nat.mul_assoc, Nat.mul_comm]

private theorem choose3_succ (n : Nat) : choose3 (n + 1) = choose3 n + choose2 n := by
  cases n with
  | zero => rfl
  | succ n =>
      cases n with
      | zero => rfl
      | succ n => exact choose3_step n

/-! ### MiddlePivot -/









theorem sound_TripleRise_MiddlePivot :
    TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.TripleRise.MiddlePivot.Goal := by
  intro x
  unfold TripleRise.measure
  rw [← natCast_prod_sum_map
    (fun p : Int × Nat => (x.take p.2).countP (fun a => a < p.1))
    (fun p : Int × Nat => (x.drop (p.2 + 1)).countP (fun c => p.1 < c)) x.zipIdx]
  exact_mod_cast measureNat_eq_midSum x

/-! ### StrictPage -/

private theorem pairs_countP_rising_pairwise (xs : Series) (h : xs.Pairwise (· < ·)) :
    (pairs xs).countP rising = choose2 xs.length := by
  rw [← pairs_length xs]
  rw [List.countP_eq_length_filter]
  apply congrArg List.length
  apply List.filter_eq_self.mpr
  intro p hp
  exact pairs_mem_rising xs h p hp

theorem sound_TripleRise_StrictPage :
    TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.TripleRise.StrictPage.Goal := by
  intro x hx
  induction x with
  | nil => simp [TripleRise.measure, triples, choose3]
  | cons a xs ih =>
      rw [List.pairwise_cons] at hx
      have hxs : xs.Pairwise (· < ·) := hx.2
      have ha : ∀ b ∈ xs, a < b := hx.1
      have hfirst : (pairs xs).countP (fun p : Int × Int => a < p.1 && p.1 < p.2) =
          (pairs xs).countP rising := by
        rw [List.countP_eq_length_filter, List.countP_eq_length_filter]
        apply congrArg List.length
        apply List.filter_congr
        intro p hp
        rcases p with ⟨b, c⟩
        have hbmem : b ∈ xs := pairs_fst_mem hp
        have hab : a < b := ha b hbmem
        simp [rising, hab]
      have hm : measureNat (a :: xs) = (pairs xs).countP rising + measureNat xs := by
        rw [measureNat_cons, hfirst]
      have ih' : (measureNat xs : Int) = (choose3 xs.length : Int) := by
        simpa [TripleRise.measure, measureNat] using ih hxs
      change (measureNat (a :: xs) : Int) = (choose3 (xs.length + 1) : Int)
      rw [hm, Int.natCast_add, ih', pairs_countP_rising_pairwise xs hxs]
      have hc : (choose3 (xs.length + 1) : Int) =
          (choose3 xs.length : Int) + (choose2 xs.length : Int) := by
        exact_mod_cast (choose3_succ xs.length)
      rw [hc]
      grind

/-! ### StableExpand -/








theorem sound_TripleRise_StableExpand :
    TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.TripleRise.StableExpand.Goal := by
  intro x n
  unfold TripleRise.measure
  change (measureNat (x.flatMap (repeated n)) : Int) = (n : Int) ^ 3 * (measureNat x : Int)
  rw [measureNat_expand]
  rw [Int.natCast_mul, Int.natCast_pow]


/-! ### Alternating-balance helpers and goals (AlternatingBalance) -/













/-! #### Goals -/

theorem sound_AlternatingBalance_ParityCarry :
    TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.AlternatingBalance.ParityCarry.Goal := by
  intro x y
  rw [measure_alt, measure_alt, measure_alt]
  rw [alt_append]
  simp only [Nat.zero_add]
  rw [alt_shift (x.length) y]

theorem sound_AlternatingBalance_BackwardPhase :
    TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.AlternatingBalance.BackwardPhase.Goal := by
  intro x
  induction x with
  | nil => simp [AlternatingBalance.measure]
  | cons a xs ih =>
      rw [List.reverse_cons]
      rw [sound_AlternatingBalance_ParityCarry]
      rw [measure_singleton]
      rw [List.length_reverse]
      rw [ih]
      rw [measure_cons]
      cases xs with
      | nil => simp [AlternatingBalance.measure]
      | cons b bs =>
          simp only [List.length_cons, Nat.add_sub_cancel_right]
          rw [measure_cons]
          rw [neg_one_pow_succ]
          grind

theorem sound_AlternatingBalance_PeriodicParity :
    TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.AlternatingBalance.PeriodicParity.Goal := by
  intro x n
  induction n with
  | zero => simp [AlternatingBalance.measure]
  | succ n ih =>
      rw [List.replicate_succ, List.flatten_cons]
      rw [sound_AlternatingBalance_ParityCarry, ih]
      by_cases hl : x.length % 2 == 0
      · have hpow : (-1 : Int) ^ x.length = 1 := by
          rw [neg_one_pow_mod, ite_eq_left hl]
        rw [ite_eq_left hl] at ih ⊢
        rw [hpow]
        grind
      · have hpow : (-1 : Int) ^ x.length = -1 := by
          rw [neg_one_pow_mod, ite_eq_right hl]
        rw [ite_eq_right hl] at ih ⊢
        rw [hpow]
        by_cases hn : n % 2 == 0
        · have hlt : n % 2 < 2 := Nat.mod_lt _ (by decide)
          have h0 : n % 2 = 0 := by simpa using hn
          have h1 : (n + 1) % 2 = 1 := by omega
          rw [h0, h1]
          grind
        · have hlt : n % 2 < 2 := Nat.mod_lt _ (by decide)
          have hn0 : ¬ n % 2 = 0 := by simpa using hn
          have h0 : n % 2 = 1 := by omega
          have h1 : (n + 1) % 2 = 0 := by omega
          rw [h0, h1]
          grind

theorem sound_AlternatingBalance_DuplicateCancellation :
    TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.AlternatingBalance.DuplicateCancellation.Goal := by
  intro x n
  induction x with
  | nil => simp [AlternatingBalance.measure]
  | cons a xs ih =>
      rw [List.flatMap_cons]
      rw [sound_AlternatingBalance_ParityCarry]
      rw [measure_repeated]
      rw [ih]
      rw [measure_cons]
      rw [show (repeated n a).length = n by simp [repeated]]
      by_cases h : n % 2 == 0
      · have hpow : (-1 : Int) ^ n = 1 := by rw [neg_one_pow_mod, ite_eq_left h]
        rw [ite_eq_left h, hpow]
        have h0 : n % 2 = 0 := by simpa using h
        rw [h0]
        grind
      · have hpow : (-1 : Int) ^ n = -1 := by rw [neg_one_pow_mod, ite_eq_right h]
        rw [ite_eq_right h, hpow]
        have hlt : n % 2 < 2 := Nat.mod_lt _ (by decide)
        have hn0 : ¬ n % 2 = 0 := by simpa using h
        have h0 : n % 2 = 1 := by omega
        rw [h0]
        grind

theorem sound_AlternatingBalance_ShiftResidue :
    TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.AlternatingBalance.ShiftResidue.Goal := by
  intro b x
  induction x with
  | nil => simp [AlternatingBalance.measure, shifted]
  | cons a xs ih =>
      change AlternatingBalance.measure ((a + b) :: shifted b xs) =
        AlternatingBalance.measure (a :: xs) + (((xs.length + 1) % 2 : Nat) : Int) * b
      rw [measure_cons, measure_cons, ih]
      by_cases h : xs.length % 2 == 0
      · have hlt : xs.length % 2 < 2 := Nat.mod_lt _ (by decide)
        have h0 : xs.length % 2 = 0 := by simpa using h
        have h1 : (xs.length + 1) % 2 = 1 := by omega
        rw [h0, h1]
        grind
      · have hlt : xs.length % 2 < 2 := Nat.mod_lt _ (by decide)
        have hn0 : ¬ xs.length % 2 = 0 := by simpa using h
        have h0 : xs.length % 2 = 1 := by omega
        have h1 : (xs.length + 1) % 2 = 0 := by omega
        rw [h0, h1]
        grind


end TinylambOpt.ResearchProofs.Atlas.OrderedMeasures.TripleRiseAndParityProperties
