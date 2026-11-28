import TinylambOpt.ResearchProofs.SharedPairs.Pair_bd593aaec3
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0ab03f5e2f

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `DictionaryAliases.SelfPairs` — Count unordered equal-key pairs without materializing
  a self-join.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DictionaryAliases_SelfPairs
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0ab03f5e2f.V1 (B mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_bd593aaec3.V1 (left_cons pairs_generic sum_eq_of_mem_or_zero sum_map_eq_update)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V3 (count_eraseDups_le_one)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (comb_succ comb_zero count_eq_one_of_mem_nodup eraseDups_nodup pairCount pairCount_cons sum_eq_of_nodup_mem sum_map_congr sum_map_filter_eq zipIdx_offset)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DictionaryAliases


/-! ## Generic list lemmas -/









/-! ## Basic arithmetic on `comb` -/



/-! ## The generic pair-count identity -/






/-! ## DictionaryAliases bag facts -/

private def shiftIdx (ids : List Nat) : List Nat :=
  (ids.filter (fun i => decide (0 < i))).map (fun i => i - 1)

private theorem shiftIdx_zero (is : List Nat) : shiftIdx (0 :: is) = shiftIdx is := by
  simp [shiftIdx]

private theorem shiftIdx_succ (j : Nat) (is : List Nat) : shiftIdx (Nat.succ j :: is) = j :: shiftIdx is := by
  simp [shiftIdx]

private def F (d : List Nat) (ids : List Nat) (k : Nat) : Nat :=
  ids.countP (fun i => d[i]? == some k)

private def Goff (ds : List Nat) (off : Nat) (ids : List Nat) (k : Nat) : Nat :=
  (((ds.zipIdx off).filter (fun e => e.1 == k)).map (fun e => ids.count e.2)).sum

private def G (d : List Nat) (ids : List Nat) (k : Nat) : Nat := Goff d 0 ids k

private theorem count_shiftIdx (ids : List Nat) (j : Nat) : (shiftIdx ids).count j = ids.count (j + 1) := by
  induction ids with
  | nil => simp [shiftIdx]
  | cons i is ih =>
      cases i with
      | zero =>
          rw [shiftIdx_zero]
          simp [ih]
      | succ t =>
          rw [shiftIdx_succ]
          rw [List.count_cons, List.count_cons]
          simp [ih, Nat.succ_eq_add_one, Nat.add_comm, Nat.add_left_comm, Nat.add_assoc]

private theorem Goff_shift (ds : List Nat) (off : Nat) (ids : List Nat) (k : Nat) :
    Goff ds (off + 1) ids k = Goff ds off (shiftIdx ids) k := by
  induction ds generalizing off with
  | nil => simp [Goff]
  | cons b bs ih =>
      rw [show Goff (b :: bs) (off + 1) ids k =
          (if b == k then ids.count (off + 1) else 0) + Goff bs (off + 1 + 1) ids k by
            unfold Goff
            rw [List.zipIdx_cons]
            simp only [List.filter_cons, List.map_cons, List.sum_cons]
            by_cases hbk : b == k <;> simp [hbk]]
      rw [show Goff (b :: bs) off (shiftIdx ids) k =
          (if b == k then (shiftIdx ids).count off else 0) + Goff bs (off + 1) (shiftIdx ids) k by
            unfold Goff
            rw [List.zipIdx_cons]
            simp only [List.filter_cons, List.map_cons, List.sum_cons]
            by_cases hbk : b == k <;> simp [hbk]]
      rw [ih (off + 1)]
      by_cases hbk : b == k <;> simp [hbk, count_shiftIdx]

private theorem F_cons (a k : Nat) (ds ids : List Nat) :
    F (a :: ds) ids k = (if a == k then ids.count 0 else 0) + F ds (shiftIdx ids) k := by
  unfold F
  induction ids with
  | nil => simp [shiftIdx]
  | cons i is ih =>
      cases i with
      | zero =>
          rw [shiftIdx_zero]
          rw [List.countP_cons, List.count_cons]
          rw [ih]
          simp [List.getElem?_cons_zero]
          by_cases hak : a == k <;> simp_all <;> omega
      | succ j =>
          rw [shiftIdx_succ]
          rw [List.countP_cons, List.count_cons]
          rw [ih]
          rw [List.countP_cons]
          simp [List.getElem?_cons_succ]
          by_cases hak : a == k <;> simp_all <;> omega

private theorem G_cons (a k : Nat) (ds ids : List Nat) :
    G (a :: ds) ids k = (if a == k then ids.count 0 else 0) + G ds (shiftIdx ids) k := by
  unfold G
  rw [show Goff (a :: ds) 0 ids k = (if a == k then ids.count 0 else 0) + Goff ds 1 ids k by
    unfold Goff
    rw [List.zipIdx_cons]
    simp only [List.filter_cons, List.map_cons, List.sum_cons]
    by_cases hak : a == k <;> simp [hak]]
  rw [Goff_shift]

private theorem F_eq_G (d ids : List Nat) (k : Nat) : F d ids k = G d ids k := by
  induction d generalizing ids k with
  | nil => simp [F, G, Goff]
  | cons a ds ih =>
      rw [F_cons, G_cons]
      rw [ih]

private theorem mass_eq_count (d ids : List Nat) (k : Nat) :
    B.mass (d, ids) k = (B.expand (d, ids)).count k := by
  unfold B bag
  simp only
  rw [List.count_filterMap]
  exact (F_eq_G d ids k).symm


/-! ## Goal -/

theorem sound_SelfPairs : SelfPairs.Goal := by
  intro p
  rcases p with ⟨d, ids⟩
  have hmass : ∀ k, B.mass (d, ids) k = (B.expand (d, ids)).count k := by
    intro k
    exact mass_eq_count d ids k
  have hgeneric := pairs_generic (B.expand (d, ids))
  have hlive : (((live B (d, ids)).map fun k => comb (B.mass (d, ids) k)).sum) =
      (((B.keys (d, ids)).eraseDups.map fun k => comb (B.mass (d, ids) k)).sum) := by
    unfold live
    symm
    apply sum_map_filter_eq
    intro k hk hp
    have hzero : B.mass (d, ids) k = 0 := by
      by_cases h : B.mass (d, ids) k = 0
      · exact h
      · have hpos : 0 < B.mass (d, ids) k := Nat.pos_of_ne_zero h
        have ht : decide (0 < B.mass (d, ids) k) = true := by simp [hpos]
        simp [ht] at hp
    simpa [hzero] using comb_zero
  have hkeys : (((B.keys (d, ids)).eraseDups.map fun k => comb (B.mass (d, ids) k)).sum) =
      (((B.expand (d, ids)).eraseDups.map fun k => comb ((B.expand (d, ids)).count k)).sum) := by
    have hm : (((B.keys (d, ids)).eraseDups.map fun k => comb (B.mass (d, ids) k)).sum) =
        (((B.keys (d, ids)).eraseDups.map fun k => comb ((B.expand (d, ids)).count k)).sum) := by
      apply congrArg List.sum
      apply List.map_congr_left
      intro k hk
      rw [hmass]
    rw [hm]
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro q hq hqnot
      have hqnot' : q ∉ B.expand (d, ids) := by
        intro hqe
        exact hqnot (by rw [List.mem_eraseDups]; exact hqe)
      simp [List.count_eq_zero.mpr hqnot', comb_zero]
    · intro q hq hqnot
      exfalso
      apply hqnot
      rw [List.mem_eraseDups]
      exact mem_keys_of_mem_expand d ids q (List.mem_eraseDups.mp hq)
  rw [hlive, hkeys]
  simpa [pairCount] using hgeneric

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DictionaryAliases_SelfPairs
