import TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09
import TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_f7ca54cd10
open TinylambOpt.ResearchProofs.SharedPairs.Pair_07c5bf8e09.V1 (edges_cons gen)
open TinylambOpt.ResearchGoals.StorageExecution.OrderedFooters

namespace V1
theorem edges_append_nonempty (a b : List Nat) (ha : a ≠ []) (hb : b ≠ []) :
    edges (a ++ b) = edges a ++ ((a.getLast?.getD 0, b.head?.getD 0) :: edges b) := by
  induction a with
  | nil => simp at ha
  | cons x xs ih =>
      cases xs with
      | nil =>
          cases b with
          | nil => simp at hb
          | cons y ys => simp [edges, List.getLast?_cons]
      | cons y ys =>
          have hne : (y :: ys) ++ b ≠ [] := by simp
          have hhead : (((y :: ys) ++ b).head?.getD 0) = y := by simp
          rw [show (x :: y :: ys) ++ b = x :: ((y :: ys) ++ b) by rfl]
          rw [edges_cons x ((y :: ys) ++ b) hne, hhead]
          rw [edges_cons x (y :: ys) (by simp)]
          rw [ih (by simp)]
          simp [List.getLast?_cons]

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_f7ca54cd10
