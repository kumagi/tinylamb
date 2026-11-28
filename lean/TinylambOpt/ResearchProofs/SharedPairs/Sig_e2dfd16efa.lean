import TinylambOpt.ResearchProofs.SharedPairs.Pair_3c2805f828
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_e2dfd16efa
open TinylambOpt.ResearchProofs.SharedPairs.Pair_3c2805f828.V1 (rsumN rsumN_succ)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
theorem rsumN_const_mul (n : Nat) (c : Nat) (f : Nat → Nat) :
    rsumN n (fun i => c * f i) = c * rsumN n f := by
  induction n with
  | zero => simp [rsumN]
  | succ n ih => rw [rsumN_succ, rsumN_succ, ih, Nat.mul_add]

theorem rsumN_mul_const (n : Nat) (f : Nat → Nat) (c : Nat) :
    rsumN n (fun i => f i * c) = rsumN n f * c := by
  induction n with
  | zero => simp [rsumN]
  | succ n ih => rw [rsumN_succ, rsumN_succ, ih, Nat.add_mul]

theorem rsumN_add (n : Nat) (f g : Nat → Nat) :
    rsumN n (fun i => f i + g i) = rsumN n f + rsumN n g := by
  induction n with
  | zero => simp [rsumN]
  | succ n ih => rw [rsumN_succ, rsumN_succ, rsumN_succ, ih]; omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_e2dfd16efa
