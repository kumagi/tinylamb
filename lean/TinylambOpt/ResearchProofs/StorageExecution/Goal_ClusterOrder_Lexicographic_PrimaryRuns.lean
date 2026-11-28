import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f7224362c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_65991073ff
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
import TinylambOpt.ResearchProofs.SharedPairs.Sig_c4290f5191

/-!
Ordered SQL scans and limits depend on preserving key order and ties across physical
clusters.

Proved

- `Lexicographic.PrimaryRuns` — `∀ rs, (rle ((physical key rs).map Prod.fst)).length =
  (rs.map Prod.fst).eraseDups.length`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_Lexicographic_PrimaryRuns
open TinylambOpt.ResearchProofs.SharedPairs.Sig_c4290f5191.V1 (perm_perm_range physical_perm)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f7224362c.V1 (tagLe tagLe_total tagLe_trans)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_65991073ff.V1 (eraseDups_length_swap perm_eraseDups_length rle_head_fst_of_cons rle_length_cons rle_length_cons_eq_of_eq rle_length_cons_ne_of_ne rowAt_of_mem_zipIdx sorted_rle_length)

open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Lexicographic







private theorem pairwise_of_tagLe {rs : List Row} {L : List (Row × Nat)}
    (hmem : ∀ x ∈ L, x ∈ rs.zipIdx)
    (hs : L.Pairwise (fun a b : Row × Nat => tagLe a b = true)) :
    L.Pairwise
      (fun a b : Row × Nat => (rs[a.2]?.getD (0, 0)).1 ≤ (rs[b.2]?.getD (0, 0)).1) := by
  induction hs with
  | nil => simp
  | @cons a l hhead htail ih =>
      apply List.Pairwise.cons
      · intro b hb
        have ht : tagLe a b = true := hhead b hb
        have ha_mem : a ∈ rs.zipIdx := hmem a List.mem_cons_self
        have hb_mem : b ∈ rs.zipIdx := hmem b (List.mem_cons_of_mem a hb)
        have hrowa := rowAt_of_mem_zipIdx ha_mem
        have hrowb := rowAt_of_mem_zipIdx hb_mem
        simp only [tagLe, decide_eq_true_eq, Bool.or_eq_true, Bool.and_eq_true, beq_iff_eq] at ht
        have hab : a.1.1 ≤ b.1.1 := by omega
        simpa [hrowa, hrowb] using hab
      · exact ih (fun x hx => hmem x (List.mem_cons_of_mem a hx))

private theorem sorted_merged_fst (rs : List Row) :
    ((rs.zipIdx.mergeSort tagLe).map (fun p : Row × Nat => (rs[p.2]?.getD (0, 0)).1)).Pairwise
      (fun a b : Nat => a ≤ b) := by
  rw [List.pairwise_map]
  exact pairwise_of_tagLe (rs := rs)
    (fun x hx => (List.mergeSort_perm rs.zipIdx tagLe).mem_iff.mp hx)
    (List.pairwise_mergeSort tagLe_trans tagLe_total rs.zipIdx)

private theorem col_pairwise (rs : List Row) :
    ((physical id rs).map Prod.fst).Pairwise (fun a b : Nat => a ≤ b) := by
  unfold physical perm
  rw [List.map_map, List.map_map]
  exact sorted_merged_fst rs








theorem sound_PrimaryRuns : PrimaryRuns.Goal := by
  intro rs
  let col := (physical id rs).map Prod.fst
  have hs : col.Pairwise (fun a b : Nat => a ≤ b) := by
    dsimp [col]
    exact col_pairwise rs
  have hp : col.Perm (rs.map Prod.fst) := by
    dsimp [col]
    exact (physical_perm rs).map Prod.fst
  calc
    (rle col).length = col.eraseDups.length := sorted_rle_length col hs
    _ = (rs.map Prod.fst).eraseDups.length := perm_eraseDups_length hp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_Lexicographic_PrimaryRuns
