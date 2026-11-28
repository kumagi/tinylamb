import TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_58fd153cde
open TinylambOpt.ResearchGoals.ResourcePolicies.ClusteredPages

namespace V1
theorem readBytes_append (ps qs : List Page) (lo hi : Nat) :
    readBytes (ps ++ qs) lo hi = readBytes ps lo hi + readBytes qs lo hi := by
  unfold readBytes
  rw [List.filter_append, List.map_append, List.sum_append]

theorem score_append (ps qs : List Page) (workload : List (Nat × Nat)) :
    score (ps ++ qs) workload = score ps workload + score qs workload := by
  unfold score
  induction workload with
  | nil => simp
  | cons q qs ih =>
      simp only [List.map_cons, List.sum_cons]
      rw [readBytes_append, ih]
      ac_rfl

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_58fd153cde
