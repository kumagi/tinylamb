import TinylambOpt.ProposedGoals.QualifyPushdown
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0169b4dd68

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_035cd8be5e
open TinylambOpt.ProposedGoals.QualifyPushdown
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0169b4dd68.V1 (filter_filter_comm)

namespace V1
theorem partSum_filter_of_w (w : Row → Bool) (hw : PartitionOnly w)
    (rows : List Row) (r : Row) (hr : w r = true) :
    partSum (rows.filter w) r.1 = partSum rows r.1 := by
  simp only [partSum, List.filter_filter]
  apply congrArg (fun l : List Int => l.sum)
  apply congrArg (fun l : List Row => l.map fun r => r.2.1)
  apply List.filter_congr
  intro s hs
  by_cases hsk : s.1 == r.1
  · have hws : w s = true := by
      rw [hw s r hsk, hr]
    simp [hws, hsk]
  · simp [hsk]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_035cd8be5e
