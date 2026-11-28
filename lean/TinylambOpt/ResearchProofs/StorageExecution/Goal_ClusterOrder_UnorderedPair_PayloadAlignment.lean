import TinylambOpt.ResearchProofs.SharedPairs.Pair_8f8e17e107
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

/-!
Ordered SQL scans and limits depend on preserving key order and ties across physical
clusters.

Proved

- `UnorderedPair.PayloadAlignment` — Gather an independently stored late payload
  through the same permutation.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_UnorderedPair_PayloadAlignment
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8f8e17e107.V1 (map_getElemD_range perm_isPerm zip_map_self)

open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.UnorderedPair

-- Truth check on small inputs (including symmetric/tied pairs): zipping the
-- reordered rows with the payload gathered through the same permutation is a
-- permutation of the original row/payload pairs.
#eval (let rs : List Row := [(3,1),(1,2),(2,2),(1,1),(3,3),(2,1)]
       let payload : List Nat := [10,20,30,40,50,60]
       decide (((physical key rs).zip ((perm key rs).map (fun i => payload[i]?.getD 0))).Perm (rs.zip payload)))

-- Indexing a list by the full range reconstructs the list itself.

-- Zipping two maps over the same list pairs them pointwise.

-- mergeSort only reorders its input; hence the serialized ordinals are exactly
-- the range of original positions. This argument does not depend on the key.

theorem sound_PayloadAlignment : PayloadAlignment.Goal := by
  intro rs payload hlen
  unfold physical
  let ids := perm key rs
  change ((ids.map (fun i => rs[i]?.getD (0,0))).zip
    (ids.map (fun i => payload[i]?.getD 0))).Perm (rs.zip payload)
  rw [zip_map_self]
  have hp : ids.Perm (List.range rs.length) := by
    simpa [ids] using perm_isPerm key rs
  refine (hp.map (fun i => (rs[i]?.getD (0,0), payload[i]?.getD 0))).trans ?_
  rw [← zip_map_self]
  rw [map_getElemD_range (0,0) rs]
  rw [show List.range rs.length = List.range payload.length by rw [hlen]]
  rw [map_getElemD_range 0 payload]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_UnorderedPair_PayloadAlignment
