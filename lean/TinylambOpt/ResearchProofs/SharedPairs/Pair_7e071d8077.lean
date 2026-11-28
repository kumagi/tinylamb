import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_7e071d8077
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem sum_map_sq_affine (c : Int) (xs : List Int) :
    (xs.map (fun v => (c + v) ^ 2)).sum =
      (xs.length : Int) * c ^ 2 + 2 * c * xs.sum + (xs.map (fun v => v ^ 2)).sum := by
  induction xs with
  | nil => simp
  | cons v xs ih =>
      simp only [List.map_cons, List.sum_cons, List.length_cons] at ih ⊢
      rw [ih]
      grind

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_7e071d8077
