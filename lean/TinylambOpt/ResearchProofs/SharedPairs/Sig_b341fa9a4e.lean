import TinylambOpt.ResearchProofs.SharedPairs.Pair_5302bf05e6
import TinylambOpt.ResearchGoals.Atlas.JoinPlans

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_b341fa9a4e
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5302bf05e6.V1 (rsum rsum_add rsum_congr rsum_const_mul rsum_const_zero rsum_mul_const rsum_succ rsum_zero)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans

namespace V1
theorem rsum_product (n m : Nat) (f : Nat → Int) (g : Nat → Int) :
    rsum n (fun i => rsum m (fun j => f i * g j)) = rsum n f * rsum m g := by
  calc
    rsum n (fun i => rsum m (fun j => f i * g j)) = rsum n (fun i => f i * rsum m g) := by
      apply rsum_congr
      intro i hi
      rw [rsum_const_mul]
    _ = rsum n f * rsum m g := by rw [rsum_mul_const]

theorem rsum_neg (n : Nat) (f : Nat → Int) : rsum n (fun i => - f i) = - rsum n f := by
  simpa using (rsum_const_mul n (-1) f)

theorem rsum_sub (n : Nat) (f g : Nat → Int) :
    rsum n (fun i => f i - g i) = rsum n f - rsum n g := by
  simp only [Int.sub_eq_add_neg]
  rw [rsum_add, rsum_neg]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_b341fa9a4e
