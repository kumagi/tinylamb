import TinylambOpt.ResearchProofs.SharedPairs.Pair_5758344c96
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_ca65d5e3c6
open TinylambOpt.ResearchProofs.SharedPairs.Pair_5758344c96.V1 (prefs_cons)
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem prefs_append (xs ys : Series) :
    prefs (xs ++ ys) = prefs xs ++ (prefs ys).map (fun v => xs.sum + v) := by
  induction xs with
  | nil => simp [prefs]
  | cons a xs ih =>
      rw [List.cons_append, prefs_cons, prefs_cons, ih]
      simp only [List.map_append, List.cons_append, List.map_map,
        Function.comp_def, List.sum_cons]
      rw [show (prefs ys).map (fun v => a + (xs.sum + v)) =
          (prefs ys).map (fun v => a + xs.sum + v) by
        apply List.map_congr_left
        intro v hv
        grind]

theorem measure_append_singleton (xs : Series) (a : Int) :
    PrefixExposure.measure (xs ++ [a]) = PrefixExposure.measure xs + xs.sum + a := by
  unfold PrefixExposure.measure
  rw [prefs_append]
  simp [prefs]
  grind

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_ca65d5e3c6
