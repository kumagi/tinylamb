import TinylambOpt.ResearchProofs.SharedPairs.Pair_65991073ff
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
import TinylambOpt.ResearchProofs.SharedPairs.Sig_024d746e9d

/-!
Ordered SQL scans and limits depend on preserving key order and ties across physical
clusters.

Proved

- `AttributeFirst.AttributeRuns` — `∀ rs, (rle ((physical key rs).map Prod.snd)).length
  = (rs.map Prod.snd).eraseDups.length`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_AttributeFirst_AttributeRuns
open TinylambOpt.ResearchProofs.SharedPairs.Sig_024d746e9d.V1 (perm_perm_range)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_65991073ff.V1 (eraseDups_length_swap perm_eraseDups_length rle_head_fst_of_cons rle_length_cons rle_length_cons_eq_of_eq rle_length_cons_ne_of_ne rowAt_of_mem_zipIdx sorted_rle_length)

open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.AttributeFirst

/-! ## Permutation helpers -/



private theorem physical_perm (key : Key) (rs : List Row) : (physical key rs).Perm rs := by
  unfold physical
  have h1 := (perm_perm_range key rs).map (fun i => rs[i]?.getD (0, 0))
  have h2 : (List.range rs.length).map (fun i => rs[i]?.getD (0, 0)) = rs := by
    symm
    apply List.ext_getElem
    · simp
    · intro i h1 h2
      simp only [List.length_map, List.length_range] at h2
      simp [List.getElem?_eq_getElem h2]
  simpa [h2] using h1

/-! ## Sortedness of the clustered second column -/

private def tagLe (x y : Row × Nat) : Bool :=
  x.1.2 < y.1.2 ||
    (x.1.2 == y.1.2 && (x.1.1 < y.1.1 || (x.1.1 == y.1.1 && x.2 ≤ y.2)))

private theorem tagLe_trans (x y z : Row × Nat) :
    tagLe x y = true → tagLe y z = true → tagLe x z = true := by
  intro h1 h2
  simp only [tagLe, decide_eq_true_eq, Bool.or_eq_true, Bool.and_eq_true, beq_iff_eq] at h1 h2 ⊢
  omega

private theorem tagLe_total (x y : Row × Nat) : (tagLe x y || tagLe y x) = true := by
  simp only [tagLe, decide_eq_true_eq, Bool.or_eq_true, Bool.and_eq_true, beq_iff_eq]
  omega

private theorem pairwise_of_tagLe {rs : List Row} {L : List (Row × Nat)}
    (hmem : ∀ x ∈ L, x ∈ rs.zipIdx)
    (hs : L.Pairwise (fun a b : Row × Nat => tagLe a b = true)) :
    L.Pairwise
      (fun a b : Row × Nat => (rs[a.2]?.getD (0, 0)).2 ≤ (rs[b.2]?.getD (0, 0)).2) := by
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
        have hab : a.1.2 ≤ b.1.2 := by omega
        simpa [hrowa, hrowb] using hab
      · exact ih (fun x hx => hmem x (List.mem_cons_of_mem a hx))

private theorem sorted_merged_snd (rs : List Row) :
    ((rs.zipIdx.mergeSort tagLe).map (fun p : Row × Nat => (rs[p.2]?.getD (0, 0)).2)).Pairwise
      (fun a b : Nat => a ≤ b) := by
  rw [List.pairwise_map]
  exact pairwise_of_tagLe (rs := rs)
    (fun x hx => (List.mergeSort_perm rs.zipIdx tagLe).mem_iff.mp hx)
    (List.pairwise_mergeSort tagLe_trans tagLe_total rs.zipIdx)

private theorem col_pairwise (rs : List Row) :
    ((physical AttributeFirst.key rs).map Prod.snd).Pairwise (fun a b : Nat => a ≤ b) := by
  unfold physical perm AttributeFirst.key
  rw [List.map_map, List.map_map]
  exact sorted_merged_snd rs

/-! ## RLE of a sorted list -/






/-! ## EraseDups length is permutation-invariant -/



/-! ## The goal -/

theorem sound_AttributeRuns : AttributeFirst.AttributeRuns.Goal := by
  intro rs
  let col := (physical AttributeFirst.key rs).map Prod.snd
  have hs : col.Pairwise (fun a b : Nat => a ≤ b) := by
    dsimp [col]
    exact col_pairwise rs
  have hp : col.Perm (rs.map Prod.snd) := by
    dsimp [col]
    exact (physical_perm AttributeFirst.key rs).map Prod.snd
  calc
    (rle col).length = col.eraseDups.length := sorted_rle_length col hs
    _ = (rs.map Prod.snd).eraseDups.length := perm_eraseDups_length hp

end TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_AttributeFirst_AttributeRuns
