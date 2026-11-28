import TinylambOpt.ResearchProofs.SharedPairs.Pair_92152d9642
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8a727b6999
import TinylambOpt.ResearchProofs.SharedPairs.Pair_acfc6cda02
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
import TinylambOpt.ResearchProofs.Compression.Wire

/-!
Ordered SQL scans and limits depend on preserving key order and ties across physical
clusters.

Proved

- `Interleaved.LateGather` — Restore the projected column through the serialized
  ordinal map.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_Interleaved_LateGather
open TinylambOpt.ResearchProofs.SharedPairs.Pair_92152d9642.V1 (lg_lateGather lg_ordinal_eq_getD lg_ordinal_eq_getElem lg_perm_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8a727b6999.V1 (lg_lt_two_pow_width lg_pack_bytes_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_acfc6cda02.V1 (lg_list_eq_map_range_getD lg_mem_perm_lt lg_pairwise_fst_le_antisymm lg_perm_length lg_perm_perm_range lg_range_tagged_fst_injective lg_range_tagged_pairwise)

open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchProofs.Compression.Wire

/-! Proof-specific helpers for the packed ordinal sidecar and stable gather.
    The `lateGather` property is generic in the clustering key, so the same
    argument used for the Lexicographic key applies to `Interleaved.key`. -/














theorem sound_LateGather : Interleaved.LateGather.Goal := by
  exact lg_lateGather Interleaved.key

end TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_Interleaved_LateGather
