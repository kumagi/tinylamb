import TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `AlternatingBalance.BackwardPhase` — `∀ x, measure x.reverse =
  (-1:Int)^(x.length-1)*measure x`
- `AlternatingBalance.DuplicateCancellation` — `∀ x n, measure (x.flatMap (repeated n))
  = if n%2 == 0 then 0 else measure x`
- `AlternatingBalance.ParityCarry` — `∀ x y, measure (x++y) = measure x +
  (-1:Int)^x.length*measure y`
- `AlternatingBalance.PeriodicParity` — `∀ x n, measure ((List.replicate n x).flatten)
  = if x.length%2 == 0 then (n:Int)*measure x else ((n%2:Nat):Int)*measure x`
- `AlternatingBalance.ShiftResidue` — `∀ b x, measure (shifted b x) = measure x +
  ((x.length%2:Nat):Int)*b`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.OrderedMeasures.AlternatingBalance
open TinylambOpt.ResearchProofs.SharedPairs.Pair_445dfd664e.V1 (alt alt_append alt_cons alt_shift measure_alt measure_cons measure_repeated measure_singleton neg_one_pow_even neg_one_pow_mod neg_one_pow_odd neg_one_pow_succ)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.AlternatingBalance

/-! #### Alternating (parity-weighted) sum helpers -/













/-! #### Goals -/

theorem sound_ParityCarry : ParityCarry.Goal := by
  intro x y
  rw [measure_alt, measure_alt, measure_alt]
  rw [alt_append]
  simp only [Nat.zero_add]
  rw [alt_shift (x.length) y]

theorem sound_BackwardPhase : BackwardPhase.Goal := by
  intro x
  induction x with
  | nil => simp [AlternatingBalance.measure]
  | cons a xs ih =>
      rw [List.reverse_cons]
      rw [sound_ParityCarry]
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

theorem sound_PeriodicParity : PeriodicParity.Goal := by
  intro x n
  induction n with
  | zero => simp [AlternatingBalance.measure]
  | succ n ih =>
      rw [List.replicate_succ, List.flatten_cons]
      rw [sound_ParityCarry, ih]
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

theorem sound_DuplicateCancellation : DuplicateCancellation.Goal := by
  intro x n
  induction x with
  | nil => simp [AlternatingBalance.measure]
  | cons a xs ih =>
      rw [List.flatMap_cons]
      rw [sound_ParityCarry]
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

theorem sound_ShiftResidue : ShiftResidue.Goal := by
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

end TinylambOpt.ResearchProofs.Atlas.OrderedMeasures.AlternatingBalance
