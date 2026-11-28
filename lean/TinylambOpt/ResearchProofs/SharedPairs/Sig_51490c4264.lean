import TinylambOpt.ResearchProofs.SharedPairs.Pair_da66cf90ad
import TinylambOpt.ResearchGoals.Atlas.SynopsisBounds

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_51490c4264
open TinylambOpt.ResearchProofs.SharedPairs.Pair_da66cf90ad.V1 (pc pc_eq_zip)
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds
open TinylambOpt.ResearchGoals.Atlas.SynopsisBounds.Couplings

namespace V1
theorem zip_map_rows (rs : Rows) : (rs.map Prod.fst).zip (rs.map Prod.snd) = rs := by
  induction rs with
  | nil => simp
  | cons r rs ih => cases r <;> simp [ih]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_51490c4264
