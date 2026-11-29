import TinylambOpt.ResearchGoals.ResourcePolicies.EvictionWriteback

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_0e1de931fe
open TinylambOpt.ResearchGoals.ResourcePolicies.EvictionWriteback

namespace V1
theorem mod_eq_of_diff_lt {m x y : Nat} (hm : 0 < m) (hle : x ≤ y)
    (hdiff : y - x < m) (hmod : y % m = x % m) : y = x := by
  let d := y - x
  have hy : y = x + d := by dsimp [d]; omega
  have hdlt : d < m := by simpa [d] using hdiff
  have hdmod : d % m = d := Nat.mod_eq_of_lt hdlt
  rw [hy, Nat.add_mod, hdmod] at hmod
  let r := x % m
  have hr : r < m := Nat.mod_lt x hm
  have hEq : (r + d) % m = r := by simpa [r] using hmod
  by_cases hlt : r + d < m
  · have hm1 : (r + d) % m = r + d := Nat.mod_eq_of_lt hlt
    rw [hm1] at hEq
    dsimp [d] at hy
    omega
  · have hge : r + d ≥ m := by omega
    have hsublt : r + d - m < m := by omega
    have hm2 : (r + d) % m = (r + d - m) % m := Nat.mod_eq_sub_mod hge
    rw [hm2, Nat.mod_eq_of_lt hsublt] at hEq
    dsimp [d] at hy
    omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_0e1de931fe
