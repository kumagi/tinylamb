import TinylambOpt.ResearchProofs.SharedPairs.Pair_2c786afd95
import TinylambOpt.ResearchGoals.DatabaseCorrectness.GroupingOutput
import TinylambOpt.ResearchProofs.QueryRewrites.KeyGrouping

/-! A real NULL key produces one detail row tagged false, while the synthetic
    NULL of the grand subtotal is tagged true; GROUPING can tell them apart. -/
set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_NullDetailAndSubtotalDistinct
open TinylambOpt.ResearchProofs.SharedPairs.Pair_2c786afd95.V1 (detail_key_isNone filter_detail_keys_none)

open TinylambOpt.ResearchGoals.DatabaseCorrectness.GroupingOutput
open TinylambOpt.ResearchProofs.QueryRewrites.KeyGrouping (nodup_eraseDups)



theorem sound : NullDetailAndSubtotalDistinct.Goal := by
  intro rs hmem
  have hkeysmem : none ∈ (rs.map Prod.fst).eraseDups := by simpa using hmem
  have hfilt := filter_detail_keys_none rs ((rs.map Prod.fst).eraseDups)
      (nodup_eraseDups _) hkeysmem
  simp [rollup, hfilt, grand, detail]

end TinylambOpt.ResearchProofs.DatabaseCorrectness.GroupingOutput.Goal_NullDetailAndSubtotalDistinct
