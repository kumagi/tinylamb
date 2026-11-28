import TinylambOpt.ResearchProofs.SharedPairs.Pair_90d7aa3ef1
import TinylambOpt.ResearchProofs.SharedPairs.Pair_7f67fd5ad0
import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout

/-!
Proof contribution for ResourcePolicies_JoinFanout_NullableUniqueBuildFanout. The theorem below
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
namespace TinylambOpt.ResearchProofs.ResourcePolicies.JoinFanout.Goal_NullableUniqueBuildFanout
open TinylambOpt.ResearchProofs.SharedPairs.Pair_90d7aa3ef1.V1 (count_le_maxFreq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_7f67fd5ad0.V1 (count_cons_eq_add count_cons_filter count_some_eq_filterMap_count entry_le_maxFreq indicator_sum map_count_eq sum_count_eq_sum_count sum_le_card_mul_max sum_map_add sum_map_filter_ne sum_zero unique_count_le_one)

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






theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout.NullableUniqueBuildFanout.Goal := by
  intro a b huniq
  rw [product_eq_sum_count]
  have hle := sum_le_card_mul_max ((a.filterMap id).map (fun k => b.count (some k))) 1 (by
    intro v hv
    rcases List.mem_map.mp hv with ⟨k, hk, rfl⟩
    rw [count_some_eq_filterMap_count]
    exact unique_count_le_one huniq k)
  simpa using hle

end TinylambOpt.ResearchProofs.ResourcePolicies.JoinFanout.Goal_NullableUniqueBuildFanout
