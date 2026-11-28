import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_4dec190d36
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.TileTranspose

namespace V1
theorem tile_nonoverlap : ∀ n w i j a b, i < n → j < n → a < w → b < w →
    layout.bit n w i a = layout.bit n w j b → i = j ∧ a = b := by
  intro n w i j a b hi hj ha hb h
  simp only [layout] at h
  have hmod8_i : ((i / 8) * 8 * w + a * 8 + i % 8) % 8 = i % 8 := by
    have h1 : (i / 8) * 8 * w + a * 8 = 8 * ((i / 8) * w + a) := by
      simp [Nat.mul_add, Nat.add_mul, Nat.mul_assoc, Nat.mul_comm, Nat.mul_left_comm]
    rw [h1, Nat.add_comm, Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt (Nat.mod_lt i (by decide))]
  have hmod8_j : ((j / 8) * 8 * w + b * 8 + j % 8) % 8 = j % 8 := by
    have h1 : (j / 8) * 8 * w + b * 8 = 8 * ((j / 8) * w + b) := by
      simp [Nat.mul_add, Nat.add_mul, Nat.mul_assoc, Nat.mul_comm, Nat.mul_left_comm]
    rw [h1, Nat.add_comm, Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt (Nat.mod_lt j (by decide))]
  have hij8 : i % 8 = j % 8 := by
    have hh := congrArg (· % 8) h
    simpa [hmod8_i, hmod8_j] using hh
  have hdiv : (i / 8) * w + a = (j / 8) * w + b := by
    have h1 : (i / 8) * 8 * w + a * 8 + i % 8 = 8 * ((i / 8) * w + a) + i % 8 := by
      simp [Nat.mul_add, Nat.add_mul, Nat.mul_assoc, Nat.mul_comm, Nat.mul_left_comm]
    have h2 : (j / 8) * 8 * w + b * 8 + j % 8 = 8 * ((j / 8) * w + b) + j % 8 := by
      simp [Nat.mul_add, Nat.add_mul, Nat.mul_assoc, Nat.mul_comm, Nat.mul_left_comm]
    rw [h1, h2, hij8] at h
    omega
  have hw : 0 < w := by omega
  have hab : a = b := by
    have hh := congrArg (· % w) hdiv
    simpa [Nat.add_mod, Nat.mul_mod_left, Nat.mod_eq_of_lt ha, Nat.mod_eq_of_lt hb] using hh
  subst hab
  have ht : i / 8 = j / 8 := Nat.eq_of_mul_eq_mul_right hw (Nat.add_right_cancel hdiv)
  have hi_eq : i = j := by
    have h1 := Nat.div_add_mod i 8
    have h2 := Nat.div_add_mod j 8
    omega
  exact ⟨hi_eq, rfl⟩

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_4dec190d36
