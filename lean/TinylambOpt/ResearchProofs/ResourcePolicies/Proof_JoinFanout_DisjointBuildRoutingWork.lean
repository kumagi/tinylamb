import TinylambOpt.ResearchProofs.SharedPairs.Pair_57ed02b923
import TinylambOpt.ResearchProofs.SharedPairs.Pair_7f67fd5ad0
import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout

/-!
Proof contribution for ResourcePolicies_JoinFanout_DisjointBuildRoutingWork. The theorem below
records a planning or execution decision that preserves the modeled
SQL result, or an explicit counterexample when the proposed rewrite is
unsound.
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedVariables false
set_option linter.unnecessarySimpa false
set_option linter.unusedSimpArgs false
set_option linter.deprecated false
namespace TinylambOpt.ResearchProofs.ResourcePolicies.JoinFanout.Goal_DisjointBuildRoutingWork
open TinylambOpt.ResearchProofs.SharedPairs.Pair_57ed02b923.V1 (any_hit_iff_count_pos count_le_maxFreq filter_hit_none filter_hit_some key_left_outer route_indicator_add)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7f67fd5ad0.V2 (sum_map_add)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7f67fd5ad0.V1 (count_cons_eq_add count_cons_filter count_filter_route_eq count_some_eq_filterMap_count entry_le_maxFreq indicator_sum length_filter_eq_sum_indicator map_count_eq sum_count_eq_sum_count sum_filter_eq_map_indicator sum_le_card_mul_max sum_map_filter_ne sum_zero)

open TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout

open TinylambOpt.ResearchGoals.QueryRewrites




private theorem sum_group (f : Nat → Nat) : ∀ (xs : List Nat),
    ((frequency xs).map (fun (k, n) => n * f k)).sum = (xs.map f).sum
  | [] => by simp [frequency]
  | a :: as => by
      let r := as.filter (fun b => !(b == a))
      have ih_r := sum_group f r
      have hcons : (a :: as).count a = as.count a + 1 := by simp
      have hfreq : frequency (a :: as) = (a, (a :: as).count a) :: frequency r := by
        dsimp [r]
        unfold frequency
        rw [List.eraseDups_cons]
        simp only [List.map_cons]
        rw [map_count_eq a as (List.filter (fun b => !(b == a)) as).eraseDups
          (fun x hx => (List.mem_eraseDups).1 hx)]
      rw [hfreq]
      simp only [List.map_cons, List.sum_cons]
      rw [hcons, ih_r, sum_map_filter_ne f a as]
      change (as.count a + 1) * f a + ((as.filter (fun b => !(b == a))).map f).sum =
        f a + (as.count a * f a + ((as.filter (fun b => !(b == a))).map f).sum)
      rw [Nat.add_mul]
      omega
termination_by xs => xs.length
decreasing_by
  exact Nat.lt_of_le_of_lt (by simpa [r] using List.length_filter_le (fun b => !(b == a)) as) (by simp)

private theorem product_eq_sum_count (a b : Keys) :
    product a b = ((a.filterMap id).map (fun k => b.count (some k))).sum := by
  unfold product hist
  exact sum_group (fun k => b.count (some k)) (a.filterMap id)







private theorem product_comm (a b : Keys) : product a b = product b a := by
  rw [product_eq_sum_count, product_eq_sum_count]
  simp [count_some_eq_filterMap_count]
  exact sum_count_eq_sum_count (a.filterMap id) (b.filterMap id)







private theorem product_as_row_counts (a b : Keys) :
    product a b = (a.map (fun k => (b.filter (hit k)).length)).sum := by
  rw [product_eq_sum_count]
  induction a with
  | nil => simp
  | cons k ks ih =>
      cases k with
      | none => simp [filter_hit_none, ih]
      | some k =>
          simp [filter_hit_some, ih]







private theorem product_side_route (a b : Keys) (route : Nat → Bool) (flag : Bool) :
    product (a.filter (fun k => k.any (fun x => route x == flag)))
      (b.filter (fun k => k.any (fun x => route x == flag))) =
        (a.map (fun k => if k.any (fun x => route x == flag) then (b.filter (hit k)).length else 0)).sum := by
  rw [product_as_row_counts]
  have hmap :
      ((a.filter (fun k => k.any (fun x => route x == flag))).map
        (fun k => ((b.filter (fun j => j.any (fun x => route x == flag))).filter (hit k)).length)) =
      ((a.filter (fun k => k.any (fun x => route x == flag))).map (fun k => (b.filter (hit k)).length)) := by
    apply List.map_congr_left
    intro k hk
    have hkflag : k.any (fun x => route x == flag) = true := (List.mem_filter.mp hk).2
    cases k with
    | none => simp at hkflag
    | some k =>
        have hkroute : (route k == flag) = true := by simpa using hkflag
        rw [filter_hit_some, filter_hit_some]
        exact count_filter_route_eq b (some k) route flag hkflag
  rw [hmap]
  exact sum_filter_eq_map_indicator (fun k : Option Nat => k.any (fun x => route x == flag))
    (fun k => (b.filter (hit k)).length) a


theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout.DisjointBuildRoutingWork.Goal := by
  intro a b route
  dsimp only
  rw [product_side_route, product_side_route, product_as_row_counts]
  rw [← sum_map_add]
  apply congrArg List.sum
  apply List.map_congr_left
  intro k hk
  exact route_indicator_add k b route

end TinylambOpt.ResearchProofs.ResourcePolicies.JoinFanout.Goal_DisjointBuildRoutingWork
