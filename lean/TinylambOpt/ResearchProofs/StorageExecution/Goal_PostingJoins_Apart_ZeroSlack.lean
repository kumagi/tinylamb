import TinylambOpt.ResearchProofs.SharedPairs.Pair_51470e1668
import TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419
import TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
import TinylambOpt.ResearchProofs.SharedPairs.Sig_6ccd28be6d

/-!
Posting-list execution can use key and interval structure to reduce the rows it examines
while preserving the modeled join or count.

Proved

- `Apart.ZeroSlack` — `∀ u x ys, valid u ys → fan search u 0 x ys+ys.count x=ys.length`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Apart_ZeroSlack
open TinylambOpt.ResearchProofs.SharedPairs.Sig_6ccd28be6d.V1 (fan_right_part lower_domain lower_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_51470e1668.V1 (lower_cut lower_eq_filter_lt_length lower_le_length lower_le_of_ge lower_lt_of_lt lower_mono searchBound_cut width_pow_bound)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V2 (getD_eq_getElem getD_toArray optional_none optional_some)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_96a1c11419.V1 (Cut filter_lt_prefix_filter_lt)

open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins
open TinylambOpt.ResearchGoals.Compression.Wire
open TinylambOpt.ResearchGoals.StorageExecution.PostingJoins.Apart

















private theorem beq_succ_interval (x y : Nat) :
    decide (x ≤ y && y < x + 1) = (y == x) := by
  rw [Bool.eq_iff_iff]
  constructor
  · intro h
    have h' : x ≤ y ∧ y < x + 1 := by simpa [Bool.and_eq_true] using h
    have hyx : y = x := by omega
    simp [Nat.beq_eq, hyx]
  · intro h
    have hyx : y = x := by simpa [Nat.beq_eq] using h
    subst y
    simp

private theorem count_eq_lower_succ_sub {ys : List Nat} (hs : ys.Pairwise (· ≤ ·)) (x : Nat) :
    ys.count x = lower ys (x + 1) - lower ys x := by
  have hfil : ys.filter (fun y => decide (x ≤ y && y < x + 1)) =
      ys.filter (fun y => y == x) := by
    apply List.filter_congr
    intro y hy
    exact beq_succ_interval x y
  have hlen : (ys.filter (fun y => decide (y < x + 1))).length =
      (ys.filter (fun y => decide (y < x))).length + ys.count x := by
    rw [filter_lt_prefix_filter_lt hs (Nat.le_succ x), hfil, List.count_eq_length_filter]
    simp
  rw [lower_eq_filter_lt_length hs x, lower_eq_filter_lt_length hs (x + 1)]
  omega

private theorem fan_left_part {ys : List Nat} {u x : Nat} :
    ((optional 0 (min u x)).map (fun (a, b) => lower ys b - lower ys a)).sum =
      lower ys (min u x) - lower ys 0 := by
  by_cases h : 0 < min u x
  · rw [optional_some h]
    simp
  · have hz : min u x = 0 := by omega
    rw [optional_none h, hz]
    simp


theorem sound_ZeroSlack : Apart.ZeroSlack.Goal := by
  intro u x ys hv
  have hs : ys.Pairwise (· ≤ ·) := hv.1
  unfold fan
  simp only [search, Nat.sub_zero, Nat.add_zero]
  rw [List.map_append, List.sum_append]
  rw [fan_left_part, fan_right_part hs]
  rw [lower_zero hs, lower_domain hs hv.2, count_eq_lower_succ_sub hs x]
  have hxl : lower ys x ≤ lower ys (x + 1) := lower_mono hs (Nat.le_succ x)
  have hxlen : lower ys (x + 1) ≤ ys.length := lower_le_length hs (x + 1)
  have hlu_dom : lower ys u = ys.length := lower_domain hs hv.2
  by_cases hux : u ≤ x
  · have hmin : min u x = u := Nat.min_eq_left hux
    rw [hmin, hlu_dom]
    have hxsucc : lower ys (x + 1) = ys.length := by
      have hmono : lower ys u ≤ lower ys (x + 1) := lower_mono hs (by omega)
      rw [hlu_dom] at hmono
      exact Nat.le_antisymm hxlen hmono
    rw [hxsucc]
    have hxlow : lower ys x = ys.length := by
      have hmono : lower ys u ≤ lower ys x := lower_mono hs hux
      rw [hlu_dom] at hmono
      exact Nat.le_antisymm (lower_le_length hs x) hmono
    rw [hxlow]
    omega
  · have hxu : x < u := by omega
    have hmin : min u x = x := Nat.min_eq_right (Nat.le_of_lt hxu)
    rw [hmin]
    omega

end TinylambOpt.ResearchProofs.StorageExecution.Goal_PostingJoins_Apart_ZeroSlack
