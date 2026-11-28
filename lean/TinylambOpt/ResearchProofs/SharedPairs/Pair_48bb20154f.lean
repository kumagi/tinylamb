import TinylambOpt.ResearchGoals.Atlas.TextExecution

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_48bb20154f
open TinylambOpt.ResearchGoals.Atlas.TextExecution
open TinylambOpt.ResearchGoals.Atlas.TextExecution.Wavelet

namespace V1
theorem filter_eq_self_of_all {α} (p : α → Bool) (l : List α)
    (h : ∀ x ∈ l, p x = true) : l.filter p = l := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      have hx : p x = true := h x (by simp)
      have ht : ∀ y ∈ xs, p y = true := by intro y hy; exact h y (by simp [hy])
      simp [hx, ih ht]

theorem filter_eq_nil_of_all {α} (p : α → Bool) (l : List α)
    (h : ∀ x ∈ l, p x = false) : l.filter p = [] := by
  induction l with
  | nil => simp
  | cons x xs ih =>
      have hx : p x = false := h x (by simp)
      have ht : ∀ y ∈ xs, p y = false := by intro y hy; exact h y (by simp [hy])
      simp [hx, ih ht]

theorem two_pow_pos (n : Nat) : 0 < 2^n := Nat.pow_pos (by decide)

theorem lt_two_pow_of_testBit_false {d x : Nat} (h : x < 2^(d+1))
    (hb : x.testBit d = false) : x < 2^d := by
  have hdiv2 : x / 2^d < 2 := by
    rw [Nat.div_lt_iff_lt_mul (two_pow_pos d)]
    have hp : 2^(d+1) = 2*2^d := by rw [Nat.pow_succ, Nat.mul_comm]
    rw [hp] at h
    exact h
  have hb' : (x / 2^d).testBit 0 = false := by
    rw [← Nat.testBit_add]
    simpa using hb
  have hqle : x / 2^d ≤ 1 := Nat.le_of_lt_succ hdiv2
  have hq0 : x / 2^d = 0 := by
    rcases Nat.le_one_iff_eq_zero_or_eq_one.mp hqle with hq0 | hq1
    · exact hq0
    · have htb : (x / 2^d).testBit 0 = true := by simp [Nat.testBit_zero, hq1]
      rw [hb'] at htb
      cases htb
  have hlt1 : x / 2^d < 1 := by rw [hq0]; decide
  simpa using (Nat.div_lt_iff_lt_mul (two_pow_pos d)).mp hlt1

theorem testBit_true_of_upper {d y : Nat} (hlo : 2^d ≤ y) (hhi : y < 2^(d+1)) :
    y.testBit d = true := by
  by_cases ht : y.testBit d = true
  · exact ht
  · have hf : y.testBit d = false := Bool.eq_false_of_ne_true ht
    have hylt : y < 2^d := lt_two_pow_of_testBit_false (by simpa [Nat.pow_succ] using hhi) hf
    exact False.elim (by omega)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_48bb20154f
