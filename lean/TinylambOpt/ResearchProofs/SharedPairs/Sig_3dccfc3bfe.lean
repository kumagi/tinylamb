import TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901
import TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_3dccfc3bfe
open TinylambOpt.ResearchProofs.SharedPairs.Pair_00294d9901.V1 (mem_lanes)
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts
open TinylambOpt.ResearchGoals.StorageExecution.BitLayouts.RotatedPlane

namespace V1
theorem rotated_bound : ∀ n w i b, i < n → b < w →
    layout.bit n w i b < 8 * byteCount (layout.capacity n w) := by
  intro n w i b hi hb
  have hn : 0 < n := by omega
  have hr : (i + b) % n < n := Nat.mod_lt _ hn
  have hmul : (b + 1) * n ≤ w * n := Nat.mul_le_mul_right n (by omega)
  have hceil : n * w ≤ 8 * byteCount (n * w) := by
    unfold byteCount
    omega
  simp only [layout, Nat.succ_mul] at hmul ⊢
  rw [Nat.mul_comm w n] at hmul
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_3dccfc3bfe
