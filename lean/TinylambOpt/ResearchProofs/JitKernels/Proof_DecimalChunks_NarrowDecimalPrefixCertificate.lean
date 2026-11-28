import TinylambOpt.ResearchProofs.SharedPairs.Pair_f8ac93e6cd
import TinylambOpt.ResearchGoals.JitKernels.DecimalChunks

/-!
Appending decimal digits never decreases the accumulated magnitude, so any
prefix of a digit string has magnitude at most the whole string's magnitude.
If the full value fits under `2^w`, no intermediate multiply-add while
scanning the string can have overflowed a `w`-bit accumulator:
`magnitude s < 2^w → magnitude (s.take n) < 2^w`.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.JitKernels.DecimalChunks_NarrowDecimalPrefixCertificate
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f8ac93e6cd.V1 (mag_block mag_fold)
open TinylambOpt.ResearchGoals.JitKernels.DecimalChunks



private theorem mag_extend (a b : List Nat) : magnitude a ≤ magnitude (a ++ b) := by
  rw [mag_block]
  have hp : 0 < 10^b.length := by
    have h1 : 1 ≤ 10^b.length := Nat.one_le_pow _ _ (by decide)
    omega
  have h1 : magnitude a ≤ magnitude a * 10^b.length := Nat.le_mul_of_pos_right _ hp
  exact Nat.le_trans h1 (Nat.le_add_right _ _)

private theorem mag_take (s : List Nat) (n : Nat) : magnitude (s.take n) ≤ magnitude s := by
  have h := mag_extend (s.take n) (s.drop n)
  rw [List.take_append_drop] at h
  exact h

theorem sound : NarrowDecimalPrefixCertificate.Goal := by
  intro s w n hd hm
  exact Nat.lt_of_le_of_lt (mag_take s n) hm

end TinylambOpt.ResearchProofs.JitKernels.DecimalChunks_NarrowDecimalPrefixCertificate
