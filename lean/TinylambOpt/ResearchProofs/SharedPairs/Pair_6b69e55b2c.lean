import TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_6b69e55b2c
open TinylambOpt.ResearchGoals.StorageExecution.DerivedZones

namespace V1
theorem gap_bounds {a b : Bounds} {x y : Nat}
    (hx : inside a x) (hy : inside b y) :
    gapMin a b ≤ gap x y ∧ gap x y ≤ gapMax a b := by
  simp only [inside] at hx hy
  simp only [gapMin, gapMax, gap]
  constructor <;> omega

theorem sum_bounds {lo hi : Nat} {vs : List Nat}
    (hv : ∀ v ∈ vs, lo ≤ v ∧ v ≤ hi) :
    vs.length * lo ≤ vs.sum ∧ vs.sum ≤ vs.length * hi := by
  induction vs with
  | nil => simp
  | cons v vs ih =>
    have hhead := hv v (by simp)
    have htail := ih (fun x hx => hv x (by simp [hx]))
    simp only [List.length_cons, List.sum_cons, Nat.add_mul]
    omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_6b69e55b2c
