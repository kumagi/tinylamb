import TinylambOpt.ResearchProofs.SharedPairs.Pair_d6a209583e
import TinylambOpt.ResearchProofs.SharedPairs.Pair_26fcaff4c5
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `ScaledFloor.PartitionDomain` — `∀ u x ys, valid u ys → ((List.range (u/(x+1)+1)).map
  (fun t => fan search u t x ys)).sum=ys.length`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ScaledFloor_PartitionDomain
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d6a209583e.V1 (searchBound_cut)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_26fcaff4c5.V1 (width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (getD_eq_getElem getD_toArray)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.ScaledFloor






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

private theorem lower_zero {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) : lower ys 0 = 0 := by
  apply Nat.eq_zero_of_not_pos
  intro hp
  have hlt : ys.getD 0 0 < 0 := lower_lt_of_lt hs 0 hp
  omega

private theorem lower_eq_length_of_all_lt {ys : List Nat} (hs : ys.Pairwise (· ≤ ·))
    {u : Nat} (hu : ∀ y ∈ ys, y < u) : lower ys u = ys.length := by
  have hle : lower ys u ≤ ys.length := lower_le_length hs u
  apply Nat.le_antisymm hle
  apply Nat.le_of_not_gt
  intro hnot
  have hi : lower ys u < ys.length := by omega
  have hge := lower_le_of_ge hs u (Nat.le_refl _) hi
  have hmem : ys.getD (lower ys u) 0 ∈ ys := by
    rw [getD_eq_getElem hi]
    exact List.getElem_mem hi
  have hylt := hu (ys.getD (lower ys u) 0) hmem
  omega

private theorem fan_eq_lower_sub {u t x : Nat} {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) :
    fan search u t x ys =
      lower ys (min u ((t + 1) * (x + 1))) - lower ys (t * (x + 1)) := by
  unfold fan
  change ((TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional
      (t * (x + 1)) (min u ((t + 1) * (x + 1)))).map
      (fun (a, b) => lower ys b - lower ys a)).sum =
    lower ys (min u ((t + 1) * (x + 1))) - lower ys (t * (x + 1))
  by_cases hab : t * (x + 1) < min u ((t + 1) * (x + 1))
  · simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hab]
  · have hmono := lower_mono hs (Nat.le_of_not_gt hab)
    simp [TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.optional, hab]
    omega

private theorem sum_range_telescope (h : Nat → Nat)
    (hm : ∀ {i j : Nat}, i ≤ j → h i ≤ h j) (n : Nat) :
    ((List.range n).map (fun i => h (i + 1) - h i)).sum = h n - h 0 := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.sum_append, ih]
      simp only [List.map_singleton, List.sum_singleton]
      have hmn : h n ≤ h (n + 1) := hm (Nat.le_succ n)
      have h0n : h 0 ≤ h n := hm (Nat.zero_le n)
      omega

theorem sound_PartitionDomain : ScaledFloor.PartitionDomain.Goal := by
  intro u x ys hv
  have hs : ys.Pairwise (· ≤ ·) := hv.1
  let w := x + 1
  have hw : 0 < w := by omega
  let q := u / w
  have hqmul : q * w ≤ u := by
    simpa [q] using Nat.div_mul_le_self u w
  have hmod : u % w < w := Nat.mod_lt u hw
  have hdecomp : q * w + u % w = u := by
    simpa [q, Nat.mul_comm] using Nat.div_add_mod u w
  have hqbound : u < (q + 1) * w := by
    rw [Nat.succ_mul]
    omega
  let h : Nat → Nat := fun i => lower ys (i * w)
  have hhmono : ∀ {i j : Nat}, i ≤ j → h i ≤ h j := by
    intro i j hij
    unfold h
    apply lower_mono hs
    exact Nat.mul_le_mul_right w hij
  have hfan_head : ∀ t, t < q → fan search u t x ys = h (t + 1) - h t := by
    intro t ht
    rw [fan_eq_lower_sub hs]
    have htq : t + 1 ≤ q := by omega
    have htmul : (t + 1) * w ≤ q * w := Nat.mul_le_mul_right w htq
    have htu : (t + 1) * w ≤ u := by omega
    rw [Nat.min_eq_right htu]
  have hfan_last : fan search u q x ys = lower ys u - h q := by
    rw [fan_eq_lower_sub hs]
    have hmin : min u ((q + 1) * w) = u := Nat.min_eq_left (Nat.le_of_lt hqbound)
    rw [hmin]
  have hrange : List.range (u / (x + 1) + 1) = List.range q ++ [q] := by
    simp [q, w, List.range_succ]
  rw [hrange, List.map_append, List.sum_append]
  simp only [List.map_singleton, List.sum_singleton]
  have hsumhead : ((List.range q).map (fun t => fan search u t x ys)).sum = h q - h 0 := by
    rw [show ((List.range q).map (fun t => fan search u t x ys)) =
        ((List.range q).map (fun t => h (t + 1) - h t)) by
      apply List.map_congr_left
      intro t ht
      exact hfan_head t (List.mem_range.mp ht)]
    exact sum_range_telescope h hhmono q
  rw [hsumhead, hfan_last]
  have hzero : h 0 = 0 := by
    unfold h
    simpa using lower_zero hs
  have hlast : lower ys u = ys.length := lower_eq_length_of_all_lt hs hv.2
  have hqle : h q ≤ ys.length := by
    unfold h
    exact lower_le_length hs (q * w)
  rw [hzero, hlast]
  omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_ScaledFloor_PartitionDomain
