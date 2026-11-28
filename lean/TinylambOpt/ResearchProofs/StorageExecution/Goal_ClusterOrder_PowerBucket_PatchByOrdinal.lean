import TinylambOpt.ResearchProofs.SharedPairs.Pair_1e98cc6db2
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

/-!
Ordered SQL scans and limits depend on preserving key order and ties across physical
clusters.

Proved

- `PowerBucket.PatchByOrdinal` — Apply an update to the old physical layout via the
  inverse permutation before reclustering.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_PowerBucket_PatchByOrdinal
open TinylambOpt.ResearchProofs.SharedPairs.Pair_1e98cc6db2.V1 (perm_nodup_mem set_map_getD_of_mem)

open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.PowerBucket

/-! `patchByOrdinal` is generic in the clustering key: it only needs the fact
    that `perm key rs` is a permutation of `List.range rs.length`, hence is
    nodup and contains every valid ordinal. The proof is therefore identical
    to the Lexicographic case and independent of the PowerBucket key. -/



theorem sound_PatchByOrdinal : PowerBucket.PatchByOrdinal.Goal := by
  intro rs i v hi
  have hndmem := perm_nodup_mem PowerBucket.key rs i hi
  unfold physical
  exact set_map_getD_of_mem (perm PowerBucket.key rs) rs i v hi hndmem.1 hndmem.2

end TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_PowerBucket_PatchByOrdinal
