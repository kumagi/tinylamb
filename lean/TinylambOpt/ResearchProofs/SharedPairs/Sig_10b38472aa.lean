import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_10b38472aa
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem min_add_sub_eq (a b : Nat) : min a b + (b - a) = b := by
  omega

theorem chosen_add_saved (f : Writer) (xs : List Nat) :
    chosen f xs + saved f xs = (raw xs).length := by
  unfold chosen saved
  simpa using min_add_sub_eq (frame f xs).length (raw xs).length

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_10b38472aa
