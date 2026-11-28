import TinylambOpt.ResearchProofs.SharedPairs.Pair_45e419a8db
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Following.MaskedJoin` — A point-delete bitmap on the right can subtract removed
  multiplicities from the offset count.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Following_MaskedJoin
open TinylambOpt.ResearchProofs.SharedPairs.Pair_45e419a8db.V1 (lower_cut lower_eq_filter_lt_length lower_interval searchBound_cut width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V6 (filter_lt_prefix_filter_lt)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (eraseDups_nodup)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut arr_getD countP_partition countP_zipIdx_aux deleted_count_eq getD_eq_getElem range_filter_shift zipIdx_filter_length_aux)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following

/-! Self-contained certificate for `Following.MaskedJoin`.

The binary lower bound cuts the sorted right-key column exactly at the filter
boundary, so the two-offset fan equals the number of matching keys.  Deleting
right positions by index subtracts exactly the matching deleted positions:
`eraseDups` turns the deletion list into a set, while `zipIdx` assigns every
right position a unique index. -/










private theorem test_iff_interval {u t x y : Nat} (hyu : y < u) :
    (search.test t x y = true) ↔ x + 1 ≤ y ∧ y < min u (x + t + 1) := by
  simp only [search, Bool.and_eq_true, decide_eq_true_eq]
  rw [Nat.lt_min]
  constructor
  · rintro ⟨hxy, hyt⟩
    exact ⟨by omega, hyu, by omega⟩
  · rintro ⟨hay, _, hylt⟩
    exact ⟨by omega, by omega⟩

private theorem fan_following {u t x : Nat} {ys : List Nat} (hv : valid u ys) :
    fan search u t x ys = ys.countP (search.test t x) := by
  have hs : ys.Pairwise (· ≤ ·) := hv.1
  unfold fan search
  by_cases h : x + 1 < min u (x + t + 1)
  · simp only [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h, ↓reduceIte,
      List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero]
    have hle : x + 1 ≤ min u (x + t + 1) := Nat.le_of_lt h
    rw [lower_interval hs hle]
    rw [List.countP_eq_length_filter]
    congr 1
    apply List.filter_congr
    intro y hy
    have hyu : y < u := hv.2 y hy
    have hiff := test_iff_interval (u := u) (t := t) (x := x) (y := y) hyu
    by_cases hp : x + 1 ≤ y ∧ y < min u (x + t + 1)
    · have ht : search.test t x y = true := hiff.mpr hp
      have hb : x < y ∧ y ≤ x + t := by
        simpa only [search, Bool.and_eq_true, decide_eq_true_eq] using ht
      simp [hp, hb.1, hb.2]
    · have hb : ¬ (x < y ∧ y ≤ x + t) := by
        intro h'
        exact hp (hiff.mp (by simpa only [search, Bool.and_eq_true, decide_eq_true_eq] using h'))
      simp [hp, hb]
      omega
  · simp only [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, h, ↓reduceIte,
      List.map_nil, List.sum_nil]
    rw [List.countP_eq_length_filter]
    have hnil : ys.filter (fun y => decide (x < y) && decide (y ≤ x + t)) = [] := by
      apply List.filter_eq_nil_iff.mpr
      intro y hy
      have hyu : y < u := hv.2 y hy
      have hiff := test_iff_interval (u := u) (t := t) (x := x) (y := y) hyu
      intro ht
      have hp := hiff.mp (by simpa only [search, Bool.and_eq_true, decide_eq_true_eq] using ht)
      have hminle : min u (x + t + 1) ≤ x + 1 := by omega
      omega
    simp [hnil]





private theorem masked_from_fan {u t x : Nat} {ys ds : List Nat} (p : Nat → Bool)
    (hfan : fan search u t x ys = ys.countP p) :
    fan search u t x ys - ds.eraseDups.countP (fun i => ys[i]?.any p) =
      ((ys.zipIdx.filter (fun q => !ds.contains q.2)).map Prod.fst).countP p := by
  rw [hfan]
  have hz : ys.countP p = ys.zipIdx.countP (fun q => p q.1) := by
    simpa using countP_zipIdx_aux ys p 0
  have hpart := countP_partition ys.zipIdx p ds
  have hdel : ds.eraseDups.countP (fun i => ys[i]?.any p) =
      (ys.zipIdx.filter (fun q => ds.contains q.2)).countP (fun q => p q.1) := by
    rw [deleted_count_eq]
    rw [List.countP_eq_length_filter]
    have hff :
        (ys.zipIdx.filter (fun q => ds.contains q.2)).filter (fun q => p q.1) =
          ys.zipIdx.filter (fun q => ds.contains q.2 && p q.1) := by
      rw [List.filter_filter]
      apply List.filter_congr
      intro q hq
      by_cases hp : p q.1 <;> simp [hp]
    rw [← hff]
  have hsurv :
      ((ys.zipIdx.filter (fun q => !ds.contains q.2)).map Prod.fst).countP p =
        (ys.zipIdx.filter (fun q => !ds.contains q.2)).countP (fun q => p q.1) := by
    rw [List.countP_map]
    rfl
  rw [hz, hdel, hsurv, hpart]
  omega

theorem sound_MaskedJoin :
    TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Following.MaskedJoin.Goal := by
  intro u t x ys ds hv
  exact masked_from_fan (search.test t x) (fan_following hv)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Following_MaskedJoin
