import TinylambOpt.ResearchProofs.SharedPairs.Pair_7f67fd5ad0
import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout

/-!
Proof contribution for ResourcePolicies_JoinFanout_PartitionSynopsisCollisionTax. The theorem below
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
namespace TinylambOpt.ResearchProofs.ResourcePolicies.JoinFanout.Goal_PartitionSynopsisCollisionTax
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7f67fd5ad0.V1 (count_cons_eq_add count_cons_filter count_some_eq_filterMap_count count_some_map_route entry_le_maxFreq filterMap_map_route indicator_sum map_count_eq sum_count_eq_sum_count sum_le_card_mul_max sum_map_add sum_map_filter_ne sum_zero)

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


private theorem count_le_maxFreq (b : Keys) (k : Nat) :
    b.count (some k) ≤ ((hist b).map Prod.snd).max?.getD 0 := by
  by_cases hk : k ∈ b.filterMap id
  · have hentry : (k, (b.filterMap id).count k) ∈ hist b := by
      unfold hist frequency
      exact List.mem_map.mpr ⟨k, (List.mem_eraseDups).mpr hk, rfl⟩
    have hb := entry_le_maxFreq b k ((b.filterMap id).count k) hentry
    rw [count_some_eq_filterMap_count]
    exact hb
  · rw [count_some_eq_filterMap_count]
    rw [List.count_eq_countP, List.countP_eq_length_filter]
    have hf : List.filter (fun x => x == k) (b.filterMap id) = [] := by
      apply (List.filter_eq_nil_iff).mpr
      intro x hx hxk
      apply hk
      have hxeq : x = k := by simpa using hxk
      simpa [hxeq] using hx
    rw [hf]
    simp





theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout.PartitionSynopsisCollisionTax.Goal := by
  intro a b route
  rw [product_eq_sum_count, product_eq_sum_count]
  rw [filterMap_map_route]
  rw [List.map_map]
  change ((a.filterMap id).map (fun k => (b.map (Option.map route)).count (some (route k)))).sum =
    ((a.filterMap id).map (fun k => b.count (some k))).sum +
      ((a.filterMap id).map (fun k =>
        ((b.filterMap id).filter (fun j => k != j && route k == route j)).length)).sum
  have hsum :
      ((a.filterMap id).map (fun k => (b.map (Option.map route)).count (some (route k)))).sum =
        ((a.filterMap id).map (fun k =>
          b.count (some k) + ((b.filterMap id).filter (fun j => k != j && route k == route j)).length)).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro k hk
    exact count_some_map_route b k route
  rw [hsum, sum_map_add]

end TinylambOpt.ResearchProofs.ResourcePolicies.JoinFanout.Goal_PartitionSynopsisCollisionTax
