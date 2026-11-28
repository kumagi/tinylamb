import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1

/-!
SQL column readers can work with packed bits when lookup and filtering preserve the
represented values and row positions.

Proved

- `RotatedPlane.Nonoverlap` — A writer may fill distinct bit cells concurrently.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_RotatedPlane_Nonoverlap
open TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1.V1 (rot_mod_injective)

open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.RotatedPlane

/-- Equal rotated offsets in the same plane force equal source rows. -/

theorem sound_Nonoverlap : RotatedPlane.Nonoverlap.Goal := by
  intro n w i j a b hi hj ha hb
  constructor
  · intro h
    simp only [layout] at h
    have hn : 0 < n := by omega
    have hr1 : (i + a) % n < n := Nat.mod_lt _ hn
    have hr2 : (j + b) % n < n := Nat.mod_lt _ hn
    have hab : a = b := by
      apply Nat.le_antisymm
      · apply Nat.le_of_not_gt
        intro hba
        have hmul : (b + 1) * n ≤ a * n := Nat.mul_le_mul_right n (by omega)
        have hmul' : b * n + n ≤ a * n := by
          simpa [Nat.add_mul] using hmul
        omega
      · apply Nat.le_of_not_gt
        intro hab'
        have hmul : (a + 1) * n ≤ b * n := Nat.mul_le_mul_right n (by omega)
        have hmul' : a * n + n ≤ b * n := by
          simpa [Nat.add_mul] using hmul
        omega
    subst b
    have hmod : (i + a) % n = (j + a) % n := by omega
    exact ⟨rot_mod_injective n i j a hi hj hmod, rfl⟩
  · intro h
    rcases h with ⟨rfl, rfl⟩
    rfl

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BitLayouts_RotatedPlane_Nonoverlap
