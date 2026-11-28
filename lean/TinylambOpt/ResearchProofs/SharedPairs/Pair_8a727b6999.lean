import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
import TinylambOpt.ResearchProofs.Compression.Wire
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_8a727b6999
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchProofs.Compression.Wire

namespace V1
theorem lg_lt_two_pow_width (n : Nat) : n < 2 ^ width n := by
  unfold width
  by_cases h : n == 0
  · simp at h
    subst h
    decide
  · simp [h]
    have hn : 0 < n := Nat.pos_of_ne_zero (by simpa using h)
    have h1 : n < 2 ^ (n.log2 + 1) := Nat.lt_log2_self
    simpa [Nat.pow_succ, Nat.mul_comm, Nat.mul_left_comm] using h1

theorem lg_pack_bytes_lt (w : Nat) (xs : List Nat) :
    ∀ b ∈ pack w xs, b < 256 := by
  intro b hb
  unfold pack little at hb
  simp only [List.mem_map, List.mem_range] at hb
  obtain ⟨i, _, rfl⟩ := hb
  exact Nat.mod_lt _ (by decide)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_8a727b6999
