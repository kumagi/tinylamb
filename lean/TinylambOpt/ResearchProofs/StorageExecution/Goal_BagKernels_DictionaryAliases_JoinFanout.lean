import TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959
import TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0
import TinylambOpt.ResearchGoals.StorageExecution.BagKernels
import TinylambOpt.ResearchProofs.SharedPairs.Sig_ba43e53c80

/-!
A grouped or join aggregate can operate on distinct keys and multiplicities instead of
expanded non-NULL rows when the weighted result agrees.

Proved

- `DictionaryAliases.JoinFanout` — Evaluate band join count from the two weighted
  supports.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DictionaryAliases_JoinFanout
open TinylambOpt.ResearchProofs.SharedPairs.Sig_ba43e53c80.V1 (mem_keys_of_mem_expand)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_29aabcf959.V1 (dedup_weight_sum)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V2 (eraseDups_nodup)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_21ca727fd0.V1 (count_eq_one_of_mem_nodup decide_le_toNat pairs_length_eq_sum sum_eq_of_mem_or_zero sum_eq_of_nodup_mem sum_indicator_eq_filter_length sum_ite_bool_eq_filter_length sum_map_add sum_map_eq_count_head sum_map_filter_eq sum_map_zero)

open TinylambOpt.ResearchGoals.StorageExecution.BagKernels
open TinylambOpt.ResearchGoals.StorageExecution.BagKernels.DictionaryAliases

/-! ## Generic list lemmas -/














/-! ## DictionaryAliases bag facts -/

private theorem zipIdx_count_below (d : List Nat) (n i k : Nat) (hi : i < n) :
    (((d.zipIdx n).filter (fun e => e.1 == k)).map (fun e => if i = e.2 then 1 else 0)).sum = 0 := by
  induction d generalizing n with
  | nil => simp
  | cons v ds ih =>
      rw [show (v :: ds).zipIdx n = (v, n) :: ds.zipIdx (n + 1) by simp [List.zipIdx]]
      simp only [List.filter_cons, List.map_cons, List.sum_cons]
      have hne : i ≠ n := Nat.ne_of_lt hi
      by_cases hv : v == k
      · simp [hv, hne]
        simpa using ih (n + 1) (by omega)
      · simp [hv]
        simpa using ih (n + 1) (by omega)

private theorem zipIdx_count_from (d : List Nat) (n r k : Nat) :
    (((d.zipIdx n).filter (fun e => e.1 == k)).map (fun e => if n + r = e.2 then 1 else 0)).sum =
      (if d[r]? = some k then 1 else 0) := by
  induction d generalizing n r with
  | nil => simp
  | cons v ds ih =>
      rw [show (v :: ds).zipIdx n = (v, n) :: ds.zipIdx (n + 1) by simp [List.zipIdx]]
      simp only [List.filter_cons, List.map_cons, List.sum_cons]
      by_cases hv : v == k
      · simp [hv]
        cases r with
        | zero =>
            have hv' : v = k := beq_iff_eq.mp hv
            simp only [Nat.add_zero]
            have htail : (((ds.zipIdx (n + 1)).filter (fun e => e.1 == k)).map
                (fun e => if n = e.2 then 1 else 0)).sum = 0 :=
              zipIdx_count_below ds (n + 1) n k (by omega)
            rw [htail]
            simp [hv']
        | succ r' =>
            have hidx : n + (r' + 1) = (n + 1) + r' := by omega
            rw [hidx, ih (n + 1) r']
            simp
      · simp [hv]
        cases r with
        | zero =>
            have hvne : v ≠ k := by intro h; exact hv (beq_iff_eq.mpr h)
            simp only [Nat.add_zero]
            have htail : (((ds.zipIdx (n + 1)).filter (fun e => e.1 == k)).map
                (fun e => if n = e.2 then 1 else 0)).sum = 0 :=
              zipIdx_count_below ds (n + 1) n k (by omega)
            rw [htail]
            simp [hvne]
        | succ r' =>
            have hidx : n + (r' + 1) = (n + 1) + r' := by omega
            rw [hidx, ih (n + 1) r']
            simp

private theorem mass_eq_indicator_sum (d ids : List Nat) (k : Nat) :
    bag.mass (d, ids) k = (ids.map (fun i => if d[i]? = some k then 1 else 0)).sum := by
  change ((d.zipIdx.filter (fun e => e.1 == k)).map (fun e => ids.count e.2)).sum =
    (ids.map (fun i => if d[i]? = some k then 1 else 0)).sum
  induction ids with
  | nil =>
      simpa using sum_map_zero (d.zipIdx.filter (fun e => e.1 == k))
  | cons i ids ih =>
      rw [List.map_cons, List.sum_cons]
      rw [show ((d.zipIdx.filter (fun e => e.1 == k)).map (fun e => (i :: ids).count e.2)) =
          ((d.zipIdx.filter (fun e => e.1 == k)).map (fun e => ids.count e.2 + (if i = e.2 then 1 else 0))) by
          apply List.map_congr_left
          intro e he
          simp [List.count_cons, Nat.add_comm]]
      rw [sum_map_add, ih]
      rw [show (((d.zipIdx.filter (fun e => e.1 == k)).map (fun e => if i = e.2 then 1 else 0)).sum) =
          (if d[i]? = some k then 1 else 0) by
          simpa using zipIdx_count_from d 0 i k]
      omega

private theorem count_filterMap_eq_indicator_sum (d ids : List Nat) (k : Nat) :
    (bag.expand (d, ids)).count k = (ids.map (fun i => if d[i]? = some k then 1 else 0)).sum := by
  change (ids.filterMap (fun i => d[i]?)).count k = _
  induction ids with
  | nil => simp
  | cons i ids ih =>
      cases hi : d[i]? with
      | none =>
          simpa [hi] using ih
      | some v =>
          rw [List.filterMap_cons, hi]
          rw [List.count_cons]
          by_cases hvk : v = k
          · have hopt : d[i]? = some k := by rw [hi]; simp [hvk]
            simp [hvk, hopt, ih, Nat.add_comm]
          · have hopt : d[i]? ≠ some k := by
              intro hcontra
              rw [hi] at hcontra
              cases hcontra
              exact hvk rfl
            simp [hvk, hopt, ih]

private theorem mass_eq_count (d ids : List Nat) (k : Nat) :
    bag.mass (d, ids) k = (bag.expand (d, ids)).count k := by
  exact (mass_eq_indicator_sum d ids k).trans (count_filterMap_eq_indicator_sum d ids k).symm


private theorem mass_zero_of_not_mem_expand (d ids : List Nat) (k : Nat)
    (h : k ∉ bag.expand (d, ids)) : bag.mass (d, ids) k = 0 := by
  rw [mass_eq_count]
  exact List.count_eq_zero.mpr h

private theorem weighted_eq_expand_sum (p : List Nat × List Nat) (f : Nat → Nat) :
    weighted bag p f = ((bag.expand p).map f).sum := by
  rcases p with ⟨d, ids⟩
  let m : Nat → Nat := fun k => bag.mass (d, ids) k
  change ((bag.keys (d, ids)).eraseDups.map fun k => m k * f k).sum =
    ((bag.expand (d, ids)).map f).sum
  have hL : ((bag.keys (d, ids)).eraseDups.map fun k => m k * f k).sum =
      ((bag.expand (d, ids)).eraseDups.map fun k => m k * f k).sum := by
    apply sum_eq_of_mem_or_zero
    · exact eraseDups_nodup _
    · exact eraseDups_nodup _
    · intro x hx hxnot
      have hxnot' : x ∉ bag.expand (d, ids) := by
        intro hxE
        apply hxnot
        rw [List.mem_eraseDups]
        exact hxE
      simp [m, mass_zero_of_not_mem_expand d ids x hxnot']
    · intro x hx hxnot
      exfalso
      apply hxnot
      rw [List.mem_eraseDups]
      rw [List.mem_eraseDups] at hx
      exact mem_keys_of_mem_expand d ids x hx
  have hR : ((bag.expand (d, ids)).eraseDups.map fun k => m k * f k).sum =
      ((bag.expand (d, ids)).map f).sum := by
    rw [← dedup_weight_sum f (bag.expand (d, ids))]
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    dsimp [m]
    rw [← mass_eq_count]
  exact hL.trans hR

/-! ## Goal -/

theorem sound_JoinFanout : JoinFanout.Goal := by
  intro a c slack
  calc
    weighted bag a (fun x => weighted bag c
        (fun y => (decide (x ≤ y ∧ y ≤ x + slack)).toNat))
        = ((bag.expand a).map (fun x => weighted bag c
            (fun y => (decide (x ≤ y ∧ y ≤ x + slack)).toNat))).sum := by
              rw [weighted_eq_expand_sum]
    _ = ((bag.expand a).map (fun x =>
          ((bag.expand c).filter (fun y => x ≤ y && y ≤ x + slack)).length)).sum := by
            apply congrArg List.sum
            apply List.map_congr_left
            intro x hx
            rw [weighted_eq_expand_sum]
            exact sum_indicator_eq_filter_length (bag.expand c) x slack
    _ = (pairs (bag.expand a) (bag.expand c) (fun x y => x ≤ y && y ≤ x + slack)).length := by
            rw [pairs_length_eq_sum]

end TinylambOpt.ResearchProofs.StorageExecution.Goal_BagKernels_DictionaryAliases_JoinFanout
