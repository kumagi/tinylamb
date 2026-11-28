import TinylambOpt.ResearchProofs.SharedPairs.Pair_da66cf90ad
import TinylambOpt.ResearchGoals.Atlas.SynopsisBounds
import TinylambOpt.ResearchProofs.SharedPairs.Sig_51490c4264

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_43e75c52e7
open TinylambOpt.ResearchProofs.SharedPairs.Sig_51490c4264.V1 (zip_map_rows)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_da66cf90ad.V1 (pc pc_eq_zip)
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds.Couplings

namespace V1
theorem cost_eq_pc (rs : Rows) :
    cost rs = pc (rs.map Prod.fst) (rs.map Prod.snd) := by
  rw [pc_eq_zip, zip_map_rows]
  rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_43e75c52e7
