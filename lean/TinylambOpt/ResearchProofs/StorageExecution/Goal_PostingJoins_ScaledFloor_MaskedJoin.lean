import TinylambOpt.ResearchProofs.SharedPairs.Pair_d6a209583e
import TinylambOpt.ResearchProofs.SharedPairs.Pair_24b023efa4
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `ScaledFloor.MaskedJoin` — A point-delete bitmap on the right can subtract removed
  multiplicities from the offset count.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ScaledFloor_MaskedJoin
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d6a209583e.V1 (searchBound_cut)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_24b023efa4.V1 (width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (eraseDups_nodup getD_eq_getElem getD_toArray)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut countP_partition countP_zipIdx_aux deleted_count_eq filter_lt_prefix_filter_lt range_filter_shift zipIdx_filter_length_aux)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor
open TinylambOpt.ResearchGoals.Compression.Wire

/-! Self-contained certificate for `ScaledFloor.MaskedJoin`.

The binary lower bound cuts the sorted right-key column exactly at the
quotient interval `[t*(x+1), (t+1)*(x+1))` clipped to `[0,u)`, so the
two-offset fan equals the number of matching postings.  Deleting right
positions by index subtracts exactly the matching deleted positions:
`eraseDups` turns the deletion list into a set, while `zipIdx` assigns every
right position a unique index. -/






private theorem lower_cut {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    Cut ys v (lower ys v) ∧ lower ys v ≤ ys.length := by
  unfold lower
  have hf : ys.length - 0 < 2 ^ (width ys.length + 1) := by
    have := width_pow_bound ys.length
    omega
  have h := searchBound_cut (xs := ys.toArray) v (width ys.length + 1) 0 ys.length
    (Nat.zero_le _) (by simp) hf
    (by intro j hj; omega)
    (by
      intro j hj hjlen
      have hjl : j < ys.length := by simpa using hjlen
      omega)
    (by simpa using hs)
  simpa using h

private theorem lower_le_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    lower ys v ≤ ys.length := (lower_cut hs v).2

private theorem lower_lt_of_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) {i : Nat}
    (hi : i < lower ys v) : ys.getD i 0 < v := (lower_cut hs v).1.1 i hi

private theorem lower_le_of_ge {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) {i : Nat}
    (hj : lower ys v ≤ i) (hi : i < ys.length) : v ≤ ys.getD i 0 :=
  (lower_cut hs v).1.2 i hj hi

private theorem lower_mono {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {a b : Nat}
    (hab : a ≤ b) : lower ys a ≤ lower ys b := by
  apply Nat.le_of_not_gt
  intro h
  have hb := lower_lt_of_lt hs a h
  have ha := lower_le_of_ge hs b (Nat.le_refl _)
    (Nat.lt_of_lt_of_le h (lower_le_length hs a))
  omega

private theorem lower_eq_filter_lt_length {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (v : Nat) :
    lower ys v = (ys.filter (fun x => decide (x < v))).length := by
  have hle : lower ys v ≤ ys.length := lower_le_length hs v
  have htake : (ys.take (lower ys v)).filter (fun x => decide (x < v)) = ys.take (lower ys v) := by
    rw [List.filter_eq_self]
    intro x hx
    rw [List.mem_take_iff_getElem] at hx
    rcases hx with ⟨i, hi, rfl⟩
    simp only [decide_eq_true_eq, List.getElem_take]
    have hi' : i < lower ys v := by omega
    have hiys : i < ys.length := by omega
    have : ys.getD i 0 < v := lower_lt_of_lt hs v hi'
    rwa [getD_eq_getElem hiys] at this
  have hdrop : (ys.drop (lower ys v)).filter (fun x => decide (x < v)) = [] := by
    rw [List.filter_eq_nil_iff]
    intro x hx
    rw [List.mem_iff_getElem] at hx
    rcases hx with ⟨i, hi, rfl⟩
    simp only [List.getElem_drop]
    have hiys : lower ys v + i < ys.length := by
      have hlen : i < (ys.drop (lower ys v)).length := hi
      rw [List.length_drop] at hlen
      omega
    have hge := lower_le_of_ge hs v (Nat.le_add_right _ _) hiys
    rw [getD_eq_getElem hiys] at hge
    by_cases hxlt : ys[lower ys v + i] < v
    · omega
    · simp [hxlt]
  have hsplit := (List.take_append_drop (lower ys v) ys).symm
  calc
    lower ys v = (ys.take (lower ys v)).length := by
      rw [List.length_take, Nat.min_eq_left hle]
    _ = ((ys.take (lower ys v)).filter (fun x => decide (x < v))).length := by rw [htake]
    _ = ((ys.take (lower ys v)).filter (fun x => decide (x < v)) ++
          (ys.drop (lower ys v)).filter (fun x => decide (x < v))).length := by
        rw [hdrop, List.append_nil]
    _ = ((ys.take (lower ys v) ++ ys.drop (lower ys v)).filter (fun x => decide (x < v))).length := by
      rw [List.filter_append]
    _ = (ys.filter (fun x => decide (x < v))).length := by rw [← hsplit]


private theorem lower_interval {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) {a b : Nat}
    (hab : a ≤ b) :
    lower ys b - lower ys a = (ys.filter (fun y => decide (a ≤ y && y < b))).length := by
  rw [lower_eq_filter_lt_length hs b, lower_eq_filter_lt_length hs a]
  have hsplit := filter_lt_prefix_filter_lt hs (ys := ys) hab
  rw [hsplit, List.length_append]
  omega

private theorem fan_eq_lower_sub {u t x : Nat} {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) :
    fan search u t x ys =
      lower ys (min u ((t + 1) * (x + 1))) - lower ys (t * (x + 1)) := by
  by_cases hab : t * (x + 1) < min u ((t + 1) * (x + 1))
  · simp [fan, search, TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hab]
  · have hmono := lower_mono hs (Nat.le_of_not_gt hab)
    simp [fan, search, TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hab]
    omega

private theorem test_iff_interval {u t x y : Nat} (hyu : y < u) :
    (search.test t x y = true) ↔ t * (x + 1) ≤ y ∧ y < min u ((t + 1) * (x + 1)) := by
  let w := x + 1
  have hw : 0 < w := by omega
  constructor
  · intro ht
    have ht' : y / w = t := by
      apply beq_iff_eq.mp
      simpa [search, w] using ht
    constructor
    · rw [← ht']
      exact Nat.div_mul_le_self y w
    · have htmp : y < y / w * w + w := Nat.lt_div_mul_add hw
      rw [ht'] at htmp
      rw [Nat.lt_min]
      exact ⟨hyu, by simpa [w, Nat.add_mul] using htmp⟩
  · rintro ⟨hlo, hhi⟩
    have hiw : y < (t + 1) * w := Nat.lt_of_lt_of_le hhi (Nat.min_le_right _ _)
    have hdiv : y / w = t :=
      Nat.div_eq_of_lt_le (by simpa [w] using hlo) (by simpa [w] using hiw)
    apply beq_iff_eq.mpr
    simpa [search, w] using hdiv

private theorem fan_scaled {u t x : Nat} {ys : List Nat} (hv : valid u ys) :
    fan search u t x ys = ys.countP (search.test t x) := by
  have hs : ys.Pairwise (· ≤ ·) := hv.1
  rw [fan_eq_lower_sub hs]
  rw [List.countP_eq_length_filter]
  let w := x + 1
  let a := t * w
  let b := min u ((t + 1) * w)
  change lower ys b - lower ys a = (ys.filter (search.test t x)).length
  by_cases hab : a ≤ b
  · rw [lower_interval hs hab]
    apply congrArg List.length
    apply List.filter_congr
    intro y hy
    have hyu : y < u := hv.2 y hy
    have hiff := test_iff_interval (u := u) (t := t) (x := x) (y := y) hyu
    cases ht : search.test t x y
    · have hp : ¬ (a ≤ y ∧ y < b) := by
        intro hp
        have hp' : t * (x + 1) ≤ y ∧ y < min u ((t + 1) * (x + 1)) := by
          simpa [a, b, w] using hp
        have htrue : search.test t x y = true := hiff.mpr hp'
        simp [ht] at htrue
      simp [hp, ht]
    · have hp' : t * (x + 1) ≤ y ∧ y < min u ((t + 1) * (x + 1)) := hiff.mp (by simp [ht])
      have hp : a ≤ y ∧ y < b := by simpa [a, b, w] using hp'
      simp [hp.1, hp.2, ht]
  · have hba : b ≤ a := by omega
    have hmono : lower ys b ≤ lower ys a := lower_mono hs hba
    have hz : lower ys b - lower ys a = 0 := by omega
    rw [hz]
    have hnil : ys.filter (search.test t x) = [] := by
      apply List.filter_eq_nil_iff.mpr
      intro y hy htrue
      have hyu : y < u := hv.2 y hy
      have hp := (test_iff_interval (u := u) (t := t) (x := x) (y := y) hyu).mp htrue
      have hp' : a ≤ y ∧ y < b := by simpa [a, b, w] using hp
      omega
    rw [hnil]
    simp







private theorem masked_from_fan {s : Search} {u t x : Nat} {ys ds : List Nat} (p : Nat → Bool)
    (hfan : fan s u t x ys = ys.countP p) :
    fan s u t x ys - ds.eraseDups.countP (fun i => ys[i]?.any p) =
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

theorem sound_MaskedJoin : ScaledFloor.MaskedJoin.Goal := by
  intro u t x ys ds hv
  exact masked_from_fan (search.test t x) (fan_scaled hv)

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ScaledFloor_MaskedJoin
