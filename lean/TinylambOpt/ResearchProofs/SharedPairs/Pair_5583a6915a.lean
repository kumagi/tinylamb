import TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
import TinylambOpt.ResearchGoals.Compression.Wire

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_5583a6915a
open TinylambOpt.ResearchGoals.ResourcePolicies.SharedVocabulary
open TinylambOpt.ResearchGoals.Compression.Wire

namespace V1
def wpay (s : Symbol) : Nat := ubytes s.length + s.length

theorem byteCount_add (x y : Nat) : byteCount (x + y) ≤ byteCount x + byteCount y := by
  unfold byteCount
  omega

theorem width_mono {u v : Nat} (h : u ≤ v) : width u ≤ width v := by
  show (if u == 0 then 0 else u.log2 + 1) ≤ (if v == 0 then 0 else v.log2 + 1)
  by_cases hu : u = 0
  · subst hu
    rw [if_pos (by simp)]
    exact Nat.zero_le _
  · have hv : ¬ (v = 0) := by
      intro heq
      subst heq
      exact hu (Nat.le_zero.mp h)
    rw [if_neg (by simpa using hu), if_neg (by simpa using hv)]
    have hl : u.log2 ≤ v.log2 :=
      (Nat.le_log2 (by simpa using hv)).mpr (Nat.le_trans (Nat.log2_self_le (by simpa using hu)) h)
    omega

theorem byteCount_mono {x y : Nat} (h : x ≤ y) : byteCount x ≤ byteCount y := by
  unfold byteCount
  omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_5583a6915a
