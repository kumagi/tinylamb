import TinylambOpt.ResearchProofs.SharedPairs.Pair_1e98cc6db2
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

/-!
Ordered SQL scans and limits depend on preserving key order and ties across physical
clusters.

Proved

- `Interleaved.PatchByOrdinal` — Apply an update to the old physical layout via the
  inverse permutation before reclustering.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_Interleaved_PatchByOrdinal
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1e98cc6db2.V1 (set_map_getD_of_mem)

open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved

/-! `patchByOrdinal` is generic in the clustering key: it only uses that `perm`
is a permutation of the original ordinals. The Lexicographic proof applies
unchanged to the Morton-ordered key. -/


private theorem perm_nodup_mem (rs : List Row) (i : Nat) (hi : i < rs.length) :
    (perm key rs).Nodup ∧ i ∈ perm key rs := by
  have hperm0 : (rs.zipIdx.mergeSort (fun (x : Row × Nat) (y : Row × Nat) =>
      let a := key x.1; let b := key y.1
      a.1 < b.1 || (a.1 == b.1 && (a.2 < b.2 || (a.2 == b.2 && x.2 ≤ y.2))))).Perm rs.zipIdx :=
    List.mergeSort_perm _ _
  have hperm1 := List.Perm.map Prod.snd hperm0
  have hperm : (perm key rs).Perm (List.range rs.length) := by
    unfold perm
    simpa [List.zipIdx_map_snd, List.range'_eq_map_range] using hperm1
  constructor
  · exact (hperm.nodup_iff).2 List.nodup_range
  · rw [hperm.mem_iff]
    simpa using hi

theorem sound_PatchByOrdinal : Interleaved.PatchByOrdinal.Goal := by
  intro rs i v hi
  have hndmem := perm_nodup_mem rs i hi
  unfold physical
  exact set_map_getD_of_mem (perm key rs) rs i v hi hndmem.1 hndmem.2

end TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_Interleaved_PatchByOrdinal
