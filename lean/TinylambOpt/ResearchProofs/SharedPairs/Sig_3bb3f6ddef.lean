import TinylambOpt.ResearchProofs.SharedPairs.Pair_4f71c16943
import TinylambOpt.ResearchGoals.Atlas.JoinPlans
import TinylambOpt.ResearchGoals.Frontiers.Contractions

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_3bb3f6ddef
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4f71c16943.V1 (rsum sum_add sum_congr sum_mul_left sum_mul_right sum_swap sum_zero)
open TinylambOpt.ResearchGoals.Atlas.JoinPlans
open TinylambOpt.ResearchGoals.Frontiers.Contractions (total)

namespace V1
theorem rsum_const_mul (n : Nat) (c : Int) (f : Nat → Int) :
    rsum n (fun i => c * f i) = c * rsum n f := sum_mul_left (List.range n) c f

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_3bb3f6ddef
