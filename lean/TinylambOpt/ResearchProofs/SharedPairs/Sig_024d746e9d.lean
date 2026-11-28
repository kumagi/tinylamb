import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_024d746e9d
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

namespace V1
theorem perm_perm_range (key : Key) (rs : List Row) :
    (perm key rs).Perm (List.range rs.length) := by
  unfold perm
  have hmap := (List.mergeSort_perm rs.zipIdx (fun (x : Row × Nat) (y : Row × Nat) =>
    let a := key x.1
    let b := key y.1
    a.1 < b.1 || (a.1 == b.1 && (a.2 < b.2 || (a.2 == b.2 && x.2 ≤ y.2))))).map Prod.snd
  have hz : rs.zipIdx.map Prod.snd = List.range rs.length := by
    rw [List.zipIdx_map_snd]
    exact List.range_eq_range'.symm
  simpa [hz] using hmap

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_024d746e9d
