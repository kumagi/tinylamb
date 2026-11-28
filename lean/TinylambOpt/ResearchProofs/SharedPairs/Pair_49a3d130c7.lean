import TinylambOpt.ResearchGoals.Atlas.TextExecution

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_49a3d130c7
open TinylambOpt.ResearchGoals.Atlas.TextExecution
open TinylambOpt.ResearchGoals.Atlas.TextExecution.Grammar

namespace V1
theorem take_eq_of_getElem?_eq (xs ys : Word) (m : Nat)
    (h : ∀ k, k < m → xs[k]? = ys[k]?) : xs.take m = ys.take m := by
  induction m with
  | zero => simp
  | succ m ih =>
      rw [List.take_add_one, List.take_add_one]
      rw [ih (fun k hk => h k (by omega))]
      rw [h m (by omega)]

theorem probe_period_bound (s p : Word) (hs : s ≠ []) :
    p.length + s.length ≤
      (p.length / s.length + 2) * s.length := by
  have hL : 0 < s.length := by
    cases s with
    | nil => simp at hs
    | cons x xs => simp
  have hq : (p.length / s.length + 2) * s.length =
      (p.length / s.length) * s.length + s.length + s.length := by
    rw [Nat.add_mul]
    rw [show 2 * s.length = s.length + s.length by omega]
    omega
  rw [hq]
  have hlt := Nat.lt_div_mul_add (a := p.length) hL
  omega

theorem countP_eq_sum_map (l : List Nat) (P : Nat → Bool) :
    l.countP P = (l.map (fun i => if P i then 1 else 0)).sum := by
  induction l with
  | nil => simp
  | cons i is ih =>
      by_cases h : P i = true <;> simp [h, ih, Nat.add_comm]

theorem sum_map_add (xs : List Nat) (f g : Nat → Nat) :
    (xs.map (fun i => f i + g i)).sum = (xs.map f).sum + (xs.map g).sum := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
      simp [ih, Nat.add_assoc, Nat.add_left_comm, Nat.add_comm]

theorem countP_range_succ (n : Nat) (Q : Nat → Bool) :
    (List.range (n + 1)).countP Q = (List.range n).countP Q + (if Q n then 1 else 0) := by
  rw [List.range_succ, List.countP_append]
  by_cases h : Q n = true <;> simp [h]

theorem countP_le_range (c n : Nat) (hc : c < n) :
    (List.range n).countP (fun k => decide (k ≤ c)) = c + 1 := by
  induction n with
  | zero => omega
  | succ n ih =>
      rw [countP_range_succ]
      by_cases hcn : c = n
      · subst c
        have hall0 : (List.range n).countP (fun k => decide (k ≤ n)) = (List.range n).length := by
          apply List.countP_eq_length.mpr
          intro k hk
          simp only [List.mem_range] at hk
          simp [hk]
          omega
        have hall : (List.range n).countP (fun k => decide (k ≤ n)) = n := by
          simpa using hall0
        rw [hall]
        simp
      · have hc' : c < n := by omega
        rw [ih hc']
        have hfalse : (decide (n ≤ c)) = false := by simp; omega
        simp [hfalse]

theorem sum_map_zero (xs : List Nat) : (xs.map fun _ => 0).sum = 0 := by
  induction xs with
  | nil => simp
  | cons x xs ih => simp [ih]

theorem countP_range_mul (n L : Nat) (P : Nat → Bool) :
    (List.range (n * L)).countP P =
      ((List.range L).map (fun i => (List.range n).countP (fun k => P (i + k * L)))).sum := by
  induction n with
  | zero =>
      simp [sum_map_zero]
  | succ n ih =>
      rw [Nat.succ_mul, List.range_add, List.countP_append, List.countP_map, ih]
      have hnew :
          (List.range L).countP (P ∘ fun x => n * L + x) =
            ((List.range L).map (fun i => if P (i + n * L) then 1 else 0)).sum := by
        rw [countP_eq_sum_map]
        apply congrArg List.sum
        apply List.map_congr_left
        intro i hi
        simp only [Function.comp_apply]
        simp [Nat.add_comm]
      rw [hnew]
      have hsum :
          ((List.range L).map
              (fun i => (List.range (n + 1)).countP (fun k => P (i + k * L)))).sum =
            ((List.range L).map (fun i => (List.range n).countP (fun k => P (i + k * L)))).sum +
              ((List.range L).map (fun i => if P (i + n * L) then 1 else 0)).sum := by
        rw [← sum_map_add]
        apply congrArg List.sum
        apply List.map_congr_left
        intro i hi
        rw [countP_range_succ]
      rw [hsum]

theorem count_steps (n L i m : Nat) (hL : 0 < L) (hi : i < L) (hm : 0 < m) :
    (List.range n).countP (fun k => decide (i + k * L + m ≤ n * L)) =
      if i + m ≤ n * L then (n * L - i - m) / L + 1 else 0 := by
  by_cases hle : i + m ≤ n * L
  · simp [hle]
    let T := n * L - i - m
    have hTlt : T < n * L := by
      dsimp [T]
      omega
    have hTdiv : T / L < n := (Nat.div_lt_iff_lt_mul hL).mpr hTlt
    have hcount := countP_le_range (T / L) n hTdiv
    rw [← hcount]
    apply List.countP_congr
    intro k hk
    have hklt : k < n := by simpa [List.mem_range] using hk
    have hiff : (i + k * L + m ≤ n * L) ↔ k ≤ T / L := by
      constructor
      · intro h
        apply (Nat.le_div_iff_mul_le hL).mpr
        dsimp [T]
        omega
      · intro h
        have hmul : k * L ≤ T := (Nat.le_div_iff_mul_le hL).mp h
        dsimp [T] at hmul
        omega
    by_cases hcond : i + k * L + m ≤ n * L
    · have hkle : k ≤ T / L := hiff.mp hcond
      simp [hcond, hkle]
    · have hkle : ¬ k ≤ T / L := by
        intro hk'
        exact hcond (hiff.mpr hk')
      simp [hcond, hkle]
  · simp [hle]
    intro a ha
    have halt : a < n := by simpa using ha
    simp
    omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_49a3d130c7
