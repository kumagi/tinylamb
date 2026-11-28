
set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7167765382
open List

namespace V1
theorem boolNe {b : Bool} (h1 : b = true) (h2 : b = false) : False := by
  rw [h2] at h1
  exact absurd h1 (by decide)

theorem intCmp_lt {x y : Int} : (compare x y = Ordering.lt) ↔ (x < y) := by
  show (compareOfLessAndEq x y = Ordering.lt) ↔ (x < y)
  by_cases h : x < y
  · rw [compareOfLessAndEq, if_pos h]
    exact ⟨fun _ => h, fun _ => rfl⟩
  · rw [compareOfLessAndEq, if_neg h]
    by_cases h' : x = y
    · rw [if_pos h']
      exact ⟨fun he => absurd he (by decide), fun hyx => absurd hyx h⟩
    · rw [if_neg h']
      exact ⟨fun he => absurd he (by decide), fun hyx => absurd hyx h⟩

theorem intCmp_eq {x y : Int} : (compare x y = Ordering.eq) ↔ (x = y) := by
  show (compareOfLessAndEq x y = Ordering.eq) ↔ (x = y)
  by_cases h : x < y
  · rw [compareOfLessAndEq, if_pos h]
    exact ⟨fun he => absurd he (by decide), fun hyx => absurd (hyx ▸ h) (Int.lt_irrefl x)⟩
  · rw [compareOfLessAndEq, if_neg h]
    by_cases h' : x = y
    · rw [if_pos h']
      exact ⟨fun _ => h', fun _ => rfl⟩
    · rw [if_neg h']
      exact ⟨fun he => absurd he (by decide), fun hyx => absurd hyx h'⟩

theorem intCmp_gt {x y : Int} : (compare x y = Ordering.gt) ↔ (y < x) := by
  show (compareOfLessAndEq x y = Ordering.gt) ↔ (y < x)
  by_cases h : x < y
  · rw [compareOfLessAndEq, if_pos h]
    exact ⟨fun he => absurd he (by decide), fun hyx => absurd h (Int.lt_asymm hyx)⟩
  · rw [compareOfLessAndEq, if_neg h]
    by_cases h' : x = y
    · rw [if_pos h']
      exact ⟨fun he => absurd he (by decide),
        fun hyx => absurd (by rw [h'] at hyx; exact hyx) (Int.lt_irrefl y)⟩
    · rw [if_neg h']
      refine ⟨fun _ => ?_, fun _ => rfl⟩
      rcases Int.lt_trichotomy x y with h1 | h1 | h1
      · exact absurd h1 h
      · exact absurd h1 h'
      · exact h1

theorem intCmp_swap {x y : Int} : compare y x = (compare x y).swap := by
  rcases Int.lt_trichotomy x y with h | h | h
  · rw [intCmp_lt.mpr h, intCmp_gt.mpr h]
    rfl
  · subst h
    have hc : compare x x = Ordering.eq := intCmp_eq.mpr rfl
    rw [hc]
    rfl
  · rw [intCmp_gt.mpr h, intCmp_lt.mpr h]
    rfl

theorem boolEqFalse {b : Bool} (h : ¬(b = true)) : b = false := by
  cases b <;> simp_all

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7167765382
