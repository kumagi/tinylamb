import TinylambOpt.ResearchProofs.SharedPairs.Pair_0bf4bf15ea
import TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac1c7dfca
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
import TinylambOpt.ResearchProofs.Compression.Wire

/-!
Ordered SQL scans and limits depend on preserving key order and ties across physical
clusters.

Proved

- `AttributeFirst.SharedDelete` — One packed ordinal sidecar applies a logical delete
  set to both reordered columns.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_AttributeFirst_SharedDelete
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0bf4bf15ea.V1 (lt_two_pow_width ordinal_eq_getD ordinal_eq_getElem pack_bytes_lt perm_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac1c7dfca.V1 (filter_zipIdx_map_offset list_eq_map_range_getD mem_perm_lt perm_length perm_perm_range)

open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchProofs.Compression.Wire











theorem sound_SharedDelete :
    TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst.SharedDelete.Goal := by
  intro rs ds
  let n := rs.length
  let p := perm key rs
  let g : Nat → Row := fun j => rs[j]?.getD (0,0)
  let f : Nat → Bool := fun j => !ds.contains j
  have hp : p.Perm (List.range n) := perm_perm_range key rs
  have hpn : p.length = n := perm_length key rs

  have hL0 : ((physical key rs).zipIdx.filter (fun (_, i) => f (ordinal key rs i))).map Prod.fst
      = ((p.map g).zipIdx.filter (fun (_, i) => f (p[i]?.getD 0))).map Prod.fst := by
    unfold physical
    apply congrArg (fun l : List (Row × Nat) => l.map Prod.fst)
    apply List.filter_congr
    intro z hz
    have hzlt : z.2 < (p.map g).length := by simpa [p, g] using (List.mem_zipIdx (α := Row) hz).2.1
    have hi : z.2 < rs.length := by simpa [p, g, hpn] using hzlt
    simp [f, p, ordinal_eq_getD key rs z.2 hi]
  have hL : ((physical key rs).zipIdx.filter (fun (_, i) => f (ordinal key rs i))).map Prod.fst
      = (p.filter f).map g := by
    rw [hL0]
    simpa using filter_zipIdx_map_offset p f g 0

  have hrs : rs = (List.range n).map g := by
    simpa [n, g] using (list_eq_map_range_getD rs (0,0))
  have hR0 : ((rs.zipIdx.filter (fun (_, i) => f i)).map Prod.fst)
      = ((((List.range n).map g).zipIdx.filter (fun (_, i) => f i)).map Prod.fst) := by
    rw [hrs]
  have hR1 : ((((List.range n).map g).zipIdx.filter (fun (_, i) => f (((List.range n)[i]?.getD 0)))).map Prod.fst)
      = ((((List.range n).map g).zipIdx.filter (fun (_, i) => f i)).map Prod.fst) := by
    apply congrArg (fun l : List (Row × Nat) => l.map Prod.fst)
    apply List.filter_congr
    intro z hz
    have hzlt : z.2 < ((List.range n).map g).length := by simpa using (List.mem_zipIdx (α := Row) hz).2.1
    have hi : z.2 < n := by simpa using hzlt
    simp [List.getElem?_range hi]
  have hR : ((rs.zipIdx.filter (fun (_, i) => f i)).map Prod.fst)
      = ((List.range n).filter f).map g := by
    rw [hR0]
    have hgen := filter_zipIdx_map_offset (List.range n) f g 0
    simp only [Nat.sub_zero] at hgen
    rw [hR1] at hgen
    exact hgen

  rw [hL, hR]
  exact (hp.filter f).map g

end TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_AttributeFirst_SharedDelete
