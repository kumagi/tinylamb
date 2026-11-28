import TinylambOpt.ResearchProofs.SharedPairs.Pair_35ca3cf50d
import TinylambOpt.ResearchProofs.SharedPairs.Pair_de3888c9e1
import TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac9f7b0b6
import TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder

/-!
Ordered SQL scans and limits depend on preserving key order and ties across physical
clusters.

Proved

- `Interleaved.MergeShards` — A stable merge of independently clustered shards recovers
  the global physical order.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_Interleaved_MergeShards
open TinylambOpt.ResearchProofs.SharedPairs.Pair_35ca3cf50d.V1 (lt_two_pow_width morton_inj morton_testBit)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_de3888c9e1.V1 (Rw cons_append_perm getD_zipIdx map_fst_zipIdx)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9ac9f7b0b6.V1 (or_eq_add_of_and_eq_zero sum_testBit_of_disjoint term_testBit testBit_add_of_and_eq_zero testBit_sum_two_pow)

open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder
open TinylambOpt.ResearchGoals.StorageExecution.ClusterOrder.Interleaved
open TinylambOpt.ResearchGoals.Compression.Wire


--------------------------------------------------------------------------------
-- Morton encoding is injective (the key-dependent part of the argument).
-- The bit lemmas below mirror the established `Interleaved.SquareTile` proof.









--------------------------------------------------------------------------------
-- The remainder is key-independent: total-order sortedness + permutation.
-- (Same argument as the Lexicographic MergeShards proof.)

-- The merge comparator of `mergeShards`, specialized to this key:
-- `key (x,y) = (morton x y, 0)`, so the secondary component always ties.
private def leKey (x y : Rw) : Bool :=
  morton x.1 x.2 < morton y.1 y.2 || (morton x.1 x.2 == morton y.1 y.2)

-- The comparator used by `perm` for this key (ties by original ordinal).
private def cmpKey (ri rj : Rw × Nat) : Bool :=
  morton ri.1.1 ri.1.2 < morton rj.1.1 rj.1.2 ||
    (morton ri.1.1 ri.1.2 == morton rj.1.1 rj.1.2 && ri.2 ≤ rj.2)

private theorem leKey_trans : ∀ a b c : Rw, leKey a b = true → leKey b c = true → leKey a c = true := by
  intro a b c hab hbc
  simp [leKey] at hab hbc ⊢
  omega

private theorem leKey_total : ∀ a b : Rw, (leKey a b || leKey b a) = true := by
  intro a b
  simp [leKey]
  omega

private theorem leKey_antisymm {a b : Rw} (hab : leKey a b = true) (hba : leKey b a = true) : a = b := by
  simp [leKey] at hab hba
  have hm : morton a.1 a.2 = morton b.1 b.2 := by omega
  exact morton_inj hm

private theorem cmpKey_leKey {a b : Rw × Nat} (h : cmpKey a b = true) : leKey a.1 b.1 = true := by
  simp [cmpKey, leKey] at h ⊢
  omega

private theorem cmpKey_trans (a b c : Rw × Nat) (hab : cmpKey a b = true)
    (hbc : cmpKey b c = true) : cmpKey a c = true := by
  simp [cmpKey] at hab hbc ⊢
  omega

private theorem cmpKey_total (a b : Rw × Nat) : (cmpKey a b || cmpKey b a) = true := by
  simp [cmpKey]
  omega



private theorem physical_eq_map_fst (rs : List Rw) :
    physical key rs = (rs.zipIdx.mergeSort cmpKey).map Prod.fst := by
  unfold physical perm
  have hC : (fun (ri rj : Rw × Nat) =>
      let a := key ri.1
      let b := key rj.1
      a.1 < b.1 || (a.1 == b.1 && (a.2 < b.2 || (a.2 == b.2 && ri.2 ≤ rj.2)))) = cmpKey := by
    funext ri rj
    rcases ri with ⟨⟨x1, x2⟩, i⟩
    rcases rj with ⟨⟨y1, y2⟩, j⟩
    by_cases hlt : morton x1 x2 < morton y1 y2 <;>
      by_cases heq : morton x1 x2 = morton y1 y2 <;>
      by_cases hij : i ≤ j <;>
      simp [cmpKey, key, hlt, heq, hij, beq_iff_eq]
  rw [hC]
  simp only [List.map_map]
  apply List.map_congr_left
  intro ri hri
  exact getD_zipIdx rs ri ((List.mem_mergeSort (a := ri) (l := rs.zipIdx) (le := cmpKey)).1 hri)

private theorem physical_perm (rs : List Rw) : (physical key rs).Perm rs := by
  rw [physical_eq_map_fst]
  have h := (List.mergeSort_perm (rs.zipIdx) cmpKey).map Prod.fst
  simpa [map_fst_zipIdx] using h

private theorem physical_sorted (rs : List Rw) :
    (physical key rs).Pairwise (fun x y => leKey x y = true) := by
  rw [physical_eq_map_fst]
  have hs : (rs.zipIdx.mergeSort cmpKey).Pairwise (fun a b => leKey a.1 b.1 = true) := by
    apply (List.pairwise_mergeSort cmpKey_trans cmpKey_total (rs.zipIdx)).imp
    intro a b h
    exact cmpKey_leKey h
  exact hs.map Prod.fst (by intro a b h; exact h)


private theorem merge_perm_append : ∀ (l1 l2 : List Rw), (l1.merge l2 leKey).Perm (l1 ++ l2)
  | [], l2 => by simp
  | x :: xs, [] => by simp
  | x :: xs, y :: ys => by
      by_cases h : leKey x y = true
      · simp [h]
        exact merge_perm_append xs (y :: ys)
      · simp [h]
        exact (List.Perm.cons y (merge_perm_append (x :: xs) ys)).trans
          ((List.Perm.swap x y (xs ++ ys)).trans
            (List.Perm.cons x (cons_append_perm y xs ys)))

private theorem sorted_eq_of_perm : ∀ (l1 l2 : List Rw),
    l1.Pairwise (fun x y => leKey x y = true) →
    l2.Pairwise (fun x y => leKey x y = true) →
    l1.Perm l2 → l1 = l2
  | [], [], _, _, _ => rfl
  | [], _ :: _, _, _, hp => by simp at hp
  | _ :: _, [], _, _, hp => by simp at hp
  | x :: xs, z :: zs, h1, h2, hp => by
      have hpair1 : (∀ y ∈ xs, leKey x y = true) ∧ xs.Pairwise (fun a b => leKey a b = true) := by
        simpa using h1
      have hpair2 : (∀ y ∈ zs, leKey z y = true) ∧ zs.Pairwise (fun a b => leKey a b = true) := by
        simpa using h2
      have hxmem : x ∈ z :: zs := hp.mem_iff.mp (by simp)
      have hzmem : z ∈ x :: xs := hp.symm.mem_iff.mp (by simp)
      have hzx : leKey z x = true := by
        by_cases hz : z = x
        · simp [hz, leKey]
        · have hz' : x ≠ z := fun h => hz h.symm
          exact hpair2.1 x (by simpa [hz'] using hxmem)
      have hxz : leKey x z = true := by
        by_cases hz : z = x
        · simp [hz, leKey]
        · exact hpair1.1 z (by simpa [hz] using hzmem)
      have hzx' : z = x := leKey_antisymm hzx hxz
      subst z
      exact congrArg (List.cons x) (sorted_eq_of_perm xs zs hpair1.2 hpair2.2 (List.Perm.cons_inv hp))

-- Truth check on small inputs (all `true`).
private def checkOne (a b : List Rw) : Bool :=
  List.merge (physical key a) (physical key b) leKey == physical key (a ++ b)

#eval checkOne [(2, 1), (1, 1), (2, 0)] [(1, 1), (0, 5), (2, 0)]
#eval checkOne [(0, 0), (1, 1), (1, 2)] [(1, 1), (0, 0), (2, 3)]
#eval checkOne [] [(0, 0), (0, 0)]
#eval checkOne [(5, 1), (3, 1), (9, 1)] [(4, 1), (1, 1)]
#eval checkOne [(0, 3), (4, 0), (2, 2)] [(3, 3), (1, 0), (7, 7)]

private theorem goalComparator_eq (x y : Rw) :
    (let u := key x
     let v := key y
     u.1 < v.1 || (u.1 == v.1 && u.2 ≤ v.2)) = leKey x y := by
  rcases x with ⟨x1, x2⟩
  rcases y with ⟨y1, y2⟩
  by_cases hlt : morton x1 x2 < morton y1 y2 <;>
    by_cases heq : morton x1 x2 = morton y1 y2 <;>
    simp [leKey, key, hlt, heq, beq_iff_eq]

theorem sound_MergeShards : Interleaved.MergeShards.Goal := by
  intro a b
  have hmain : List.merge (physical key a) (physical key b) leKey = physical key (a ++ b) := by
    apply sorted_eq_of_perm
    · exact List.pairwise_merge leKey_trans leKey_total (physical key a) (physical key b)
        (physical_sorted a) (physical_sorted b)
    · exact physical_sorted (a ++ b)
    · exact (merge_perm_append (physical key a) (physical key b)).trans
        ((List.Perm.append (physical_perm a) (physical_perm b)).trans (physical_perm (a ++ b)).symm)
  change List.merge (physical key a) (physical key b)
    (fun x y => let u := key x; let v := key y; u.1 < v.1 || (u.1 == v.1 && u.2 ≤ v.2)) =
    physical key (a ++ b)
  simp only [goalComparator_eq]
  exact hmain

end TinylambOpt.ResearchProofs.StorageExecution.Goal_ClusterOrder_Interleaved_MergeShards
