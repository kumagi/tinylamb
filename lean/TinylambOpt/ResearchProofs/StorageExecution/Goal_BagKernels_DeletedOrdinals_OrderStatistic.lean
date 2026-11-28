import TinylambOpt.ResearchProofs.SharedPairs.Pair_343d7d5dc7
import TinylambOpt.ResearchProofs.SharedPairs.Pair_28d01a6775
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_1dd10f4715

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `DeletedOrdinals.OrderStatistic` — Find an order statistic with ties by cumulative
  multiplicity.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_OrderStatistic
open TinylambOpt.ResearchProofs.SharedPairs.Sig_1dd10f4715.V1 (countP_zipIdx_memD count_expand_eq_mass mass_zero_of_not_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_343d7d5dc7.V1 (countP_eq_sum_toNat sorted_mergeSort)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_28d01a6775.V1 (B mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (contains_eraseDups_eq countP_and_not countP_or_disjoint countP_zipIdx_single count_eq_one_of_mem_nodup count_eraseDups_le_one count_map_fst_eq_countP_fst dedup_weight_sum eraseDups_nodup sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_filter_eq_sum_ite sum_map_eq_count_head sum_map_filter_eq)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DeletedOrdinals


/-! ## Generic list lemmas -/

/-! ## Generic list lemmas -/










/-! ## Generic order-statistic lemmas -/



/-! ## DeletedOrdinals bag facts -/










private theorem below_eq_countP (xs ds : List Nat) (z : Nat) :
    below B (xs, ds) z = (B.expand (xs, ds)).countP (fun y => decide (y ≤ z)) := by
  let f : Nat → Nat := fun k => (decide (k ≤ z)).toNat
  change ((B.keys (xs, ds)).eraseDups.map (fun k => B.mass (xs, ds) k * f k)).sum = _
  have hL : ((B.keys (xs, ds)).eraseDups.map (fun k => B.mass (xs, ds) k * f k)).sum =
      ((B.expand (xs, ds)).eraseDups.map (fun k => B.mass (xs, ds) k * f k)).sum := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro d hd hdnot
      have hdnot' : d ∉ B.expand (xs, ds) := by
        intro hde
        exact hdnot (by rw [List.mem_eraseDups]; exact hde)
      have hm := mass_zero_of_not_mem_expand xs ds d hdnot'
      simp [hm]
    · intro d hd hdnot
      have hde : d ∈ B.expand (xs, ds) := by
        rw [List.mem_eraseDups] at hd
        exact hd
      exfalso
      apply hdnot
      rw [List.mem_eraseDups]
      exact mem_keys_of_mem_expand xs ds d hde
  have hR : ((B.expand (xs, ds)).eraseDups.map (fun k => B.mass (xs, ds) k * f k)).sum =
      ((B.expand (xs, ds)).map f).sum := by
    rw [← dedup_weight_sum f (B.expand (xs, ds))]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    rw [count_expand_eq_mass]
  rw [hL, hR]
  exact (countP_eq_sum_toNat (B.expand (xs, ds)) (fun y => decide (y ≤ z))).symm

theorem sound_OrderStatistic : OrderStatistic.Goal := by
  intro bp i
  rcases bp with ⟨xs, ds⟩
  let E := B.expand (xs, ds)
  let L := E.mergeSort
  let K := (live B (xs, ds)).mergeSort
  let p : Nat → Bool := fun x => i < below B (xs, ds) x
  change K.find? p = L[i]?
  have hpermLE : L.Perm E := by
    dsimp [L]
    exact List.mergeSort_perm E _
  have hbelow (x : Nat) : below B (xs, ds) x = L.countP (fun y => decide (y ≤ x)) := by
    rw [below_eq_countP]
    exact (hpermLE.countP_eq (fun y => decide (y ≤ x))).symm
  by_cases hi : i < L.length
  · have hget : L[i]? = some (L[i]) := List.getElem?_eq_getElem hi
    rw [hget]
    let v := L[i]
    have hvL : v ∈ L := by
      rw [List.mem_iff_getElem]
      exact ⟨i, hi, rfl⟩
    have hvE : v ∈ E := by
      simpa [L] using (List.mem_mergeSort.mp hvL)
    have hvmass : 0 < B.mass (xs, ds) v := by
      rw [← count_expand_eq_mass]
      exact List.count_pos_iff.mpr hvE
    have hvkeys : v ∈ B.keys (xs, ds) := mem_keys_of_mem_expand xs ds v hvE
    have hvlive : v ∈ live B (xs, ds) := by
      simp [live, List.mem_eraseDups, hvmass, hvkeys]
    have hvK : v ∈ K := by
      dsimp [K]
      exact List.mem_mergeSort.mpr hvlive
    let j := K.findIdx (fun y => y == v)
    have hjlt : j < K.length := by
      dsimp [j]
      apply List.findIdx_lt_length.mpr
      exact ⟨v, hvK, by simp⟩
    have hvKj : K[j] = v := by
      have hpj : (K[j] == v) = true := by
        simpa [j] using (List.findIdx_getElem (xs := K) (p := fun y => y == v)
          (w := by simpa [j] using hjlt))
      exact eq_of_beq hpj
    have hv_drop : v ∈ K.drop j := by
      rw [List.drop_eq_getElem_cons hjlt]
      simp [hvKj]
    have hv_drop_eq : L.drop i = v :: L.drop (i + 1) := by
      rw [List.drop_eq_getElem_cons hi]
    have hv_drop_L : v ∈ L.drop i := by
      rw [hv_drop_eq]
      simp
    have hsK : K.Pairwise (fun a b : Nat => a ≤ b) := by
      dsimp [K]
      exact sorted_mergeSort (live B (xs, ds))
    have hnone : (K.take j).find? p = none := by
      rw [List.find?_eq_none]
      intro a ha
      simp only [Bool.not_eq_true, p]
      have hale : a ≤ v := hsK.rel_of_mem_take_of_mem_drop ha hv_drop
      have hane : a ≠ v := by
        rcases List.mem_iff_getElem?.mp ha with ⟨t, ht⟩
        have htj : t < j := by
          have htlen : t < (K.take j).length := (List.getElem?_eq_some_iff.mp ht).1
          rw [List.length_take] at htlen
          omega
        have hta : K[t] = a := by
          have ht' : K[t]? = some a := by
            rwa [List.getElem?_take_of_lt htj] at ht
          exact (List.getElem?_eq_some_iff.mp ht').choose_spec
        have htf : (K[t] == v) = false := List.not_of_lt_findIdx htj
        intro heq
        subst heq
        rw [hta] at htf
        simp at htf
      have halt : a < v := by omega
      have hv_take : v ∈ L.take (i + 1) := by
        apply List.mem_iff_getElem?.mpr
        refine ⟨i, ?_⟩
        rw [List.getElem?_take_of_succ]
        change L[i]? = some L[i]
        exact List.getElem?_eq_getElem hi
      have hdrop_all : ∀ y ∈ L.drop i, ¬ y ≤ a := by
        intro y hy
        rw [hv_drop_eq] at hy
        simp only [List.mem_cons] at hy
        cases hy with
        | inl hy =>
          subst hy
          omega
        | inr hy =>
          have hvle : v ≤ y := (sorted_mergeSort E).rel_of_mem_take_of_mem_drop hv_take hy
          omega
      have hdrop_count : (L.drop i).countP (fun y => decide (y ≤ a)) = 0 := by
        rw [List.countP_eq_zero.mpr]
        intro y hy
        simpa using hdrop_all y hy
      rw [hbelow a]
      rw [decide_eq_false_iff_not]
      have hsplit : L.countP (fun y => decide (y ≤ a)) =
          (L.take i).countP (fun y => decide (y ≤ a)) := by
        calc
          L.countP (fun y => decide (y ≤ a)) =
              ((L.take i ++ L.drop i).countP (fun y => decide (y ≤ a))) := by
                rw [List.take_append_drop]
          _ = (L.take i).countP (fun y => decide (y ≤ a)) +
              (L.drop i).countP (fun y => decide (y ≤ a)) := by
                rw [List.countP_append]
          _ = (L.take i).countP (fun y => decide (y ≤ a)) := by
                rw [hdrop_count, Nat.add_zero]
      rw [hsplit]
      have hlen_take : (L.take i).length = i := by
        rw [List.length_take, Nat.min_eq_left (Nat.le_of_lt hi)]
      have hc := List.countP_le_length (p := fun y => decide (y ≤ a)) (l := L.take i)
      omega
    have hpv : p v = true := by
      simp only [p, hbelow, decide_eq_true_eq]
      have hsL := sorted_mergeSort E
      have hprefix : ∀ x ∈ L.take i, x ≤ v := by
        intro x hx
        exact hsL.rel_of_mem_take_of_mem_drop hx hv_drop_L
      have hcnt_take : (L.take i).countP (fun y => decide (y ≤ v)) = i := by
        rw [List.countP_eq_length.mpr]
        · rw [List.length_take, Nat.min_eq_left (Nat.le_of_lt hi)]
        · intro x hx
          simpa using hprefix x hx
      have htake_succ : L.take (i + 1) = L.take i ++ [v] := by
        rw [List.take_succ_eq_append_getElem hi]
      have hcnt_succ : (L.take (i + 1)).countP (fun y => decide (y ≤ v)) = i + 1 := by
        rw [htake_succ, List.countP_append, List.countP_singleton]
        simp [hcnt_take]
      have hle := (List.take_sublist (i + 1) L).countP_le
        (p := fun y => decide (y ≤ v))
      omega
    apply (List.find?_eq_some_iff_append).2
    refine ⟨hpv, K.take j, K.drop (j + 1), ?_, ?_⟩
    · calc
        K = K.take j ++ K.drop j := (List.take_append_drop j K).symm
        _ = K.take j ++ (K[j] :: K.drop (j + 1)) := by
          rw [List.drop_eq_getElem_cons hjlt]
        _ = K.take j ++ v :: K.drop (j + 1) := by rw [hvKj]
    · intro a ha
      have hna : ¬ p a = true := (List.find?_eq_none.mp hnone) a ha
      simpa [Bool.not_eq_true] using hna
  · rw [List.getElem?_eq_none (Nat.le_of_not_gt hi)]
    rw [List.find?_eq_none]
    intro x hx
    simp only [Bool.not_eq_true, p]
    rw [hbelow x]
    rw [decide_eq_false_iff_not]
    have hle := List.countP_le_length (p := fun y => decide (y ≤ x)) (l := L)
    have hlen : L.length ≤ i := Nat.le_of_not_gt hi
    omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DeletedOrdinals_OrderStatistic

