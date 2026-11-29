import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_acc105d602
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst

namespace V1
theorem perm_range (rs : List Row) : (perm key rs).Perm (List.range rs.length) := by
  unfold perm
  have h := List.mergeSort_perm (rs.zipIdx) (fun (x : Row × Nat) (y : Row × Nat) =>
    let a := key x.1; let b := key y.1
    a.1 < b.1 || (a.1 == b.1 && (a.2 < b.2 || (a.2 == b.2 && x.2 ≤ y.2))))
  have hm := h.map Prod.snd
  simpa [List.range_eq_range'] using hm

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_acc105d602
