import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_9fc00d9a77
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V1 (zipIdx_add)
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

namespace V1
theorem sum_map_add_const (xs : List Int) (f : Int → Int) (c : Int) :
    (xs.map (fun x => f x + c)).sum = (xs.map f).sum + (xs.length : Int) * c := by
  induction xs with
  | nil => simp
  | cons a xs ih => simp only [List.map_cons, List.sum_cons, List.length_cons, ih]; grind

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_9fc00d9a77
