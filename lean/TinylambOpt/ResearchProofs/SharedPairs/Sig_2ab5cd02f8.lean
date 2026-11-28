import TinylambOpt.ResearchProofs.SharedPairs.Pair_37eedae050
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_2ab5cd02f8
open TinylambOpt.ResearchProofs.SharedPairs.Pair_37eedae050.V1 (countP_congr_bool countP_map_comp mem_pairs pairs_cons)
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem pairs_map (f : Int → Int) (x : Series) :
    pairs (x.map f) = (pairs x).map (fun p => (f p.1, f p.2)) := by
  induction x with
  | nil => rfl
  | cons a xs ih =>
      rw [List.map_cons, pairs_cons, pairs_cons, ih, List.map_append,
        List.map_map, List.map_map]
      rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_2ab5cd02f8
