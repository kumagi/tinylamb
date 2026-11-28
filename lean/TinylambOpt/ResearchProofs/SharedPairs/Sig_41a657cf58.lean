import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_41a657cf58
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
theorem little_bytes (n k : Nat) : ∀ b ∈ little n k, b < 256 := by
  intro b hb
  simp [little] at hb
  obtain ⟨i, hi, rfl⟩ := hb
  exact Nat.mod_lt _ (by decide : 0 < 256)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_41a657cf58
