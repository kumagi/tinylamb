import TinylambOpt.ResearchProofs.SharedPairs.Pair_f312251891
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_ff5e4d3db2
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f312251891.V1 (range_filterMap_all)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (filterMap_some_eq_map)
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
theorem countP_map_snd {α β : Type} [BEq β] (l : List α) (f : α → β) (v : β) :
    (l.map (fun x => (x, f x))).countP (fun r => r.2 == v) = l.countP (fun x => f x == v) := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [List.countP_cons, ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_ff5e4d3db2
