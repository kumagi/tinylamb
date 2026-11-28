import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f7224362c
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_c4290f5191
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f7224362c.V1 (tagLe tagLe_total tagLe_trans)
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic

namespace V1
theorem perm_perm_range (rs : List Row) : (perm id rs).Perm (List.range rs.length) := by
  unfold perm
  have hmap := (List.mergeSort_perm rs.zipIdx (fun (x : Row × Nat) (y : Row × Nat) =>
    let a := id x.1
    let b := id y.1
    a.1 < b.1 || (a.1 == b.1 && (a.2 < b.2 || (a.2 == b.2 && x.2 ≤ y.2))))).map Prod.snd
  have hz : rs.zipIdx.map Prod.snd = List.range rs.length := by
    rw [List.zipIdx_map_snd]
    exact List.range_eq_range'.symm
  simpa [hz] using hmap

theorem physical_perm (rs : List Row) : (physical id rs).Perm rs := by
  unfold physical
  have h1 := (perm_perm_range rs).map (fun i => rs[i]?.getD (0, 0))
  have h2 : (List.range rs.length).map (fun i => rs[i]?.getD (0, 0)) = rs := by
    symm
    apply List.ext_getElem
    · simp
    · intro i h1 h2
      simp only [List.length_map, List.length_range] at h2
      simp [List.getElem?_eq_getElem h2]
  simpa [h2] using h1

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_c4290f5191
