import TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_a50d125769
open TinylambOpt.ResearchGoals.StorageExecution.FrameSelection

namespace V1
theorem charge_add_saved (f : Writer) (fee : Nat) (ps : List (List Nat)) :
    charge f fee ps + (ps.map (saved f)).sum =
      (ps.map (fun p => fee + chosen f p + saved f p)).sum := by
  induction ps with
  | nil => simp [charge]
  | cons p ps ih =>
      have ih' := ih
      simp only [charge, List.map_cons, List.sum_cons] at ih' ⊢
      omega

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_a50d125769
