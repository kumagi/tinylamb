import TinylambOpt.ResearchProofs.SharedPairs.Pair_651d3f679a
import TinylambOpt.ResearchProofs.SharedPairs.Pair_a21aa89fb4
import TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout

/-!
Proof contribution for ResourcePolicies_JoinFanout_NullAwareFanoutReservation. The theorem below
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
namespace TinylambOpt.ResearchProofs.ResourcePolicies.JoinFanout.Goal_NullAwareFanoutReservation
open TinylambOpt.ResearchProofs.SharedPairs.Pair_651d3f679a.V1 (filter_hit_none filter_hit_some)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a21aa89fb4.V1 (count_cons_filter map_count_eq sum_map_filter_ne)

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



theorem sound : TinylambOpt.ResearchGoals.ResourcePolicies.JoinFanout.NullAwareFanoutReservation.Goal := by
  intro a b
  rw [product_eq_sum_count]
  unfold pairs
  rw [List.length_flatMap]
  induction a with
  | nil => simp
  | cons k ks ih =>
      cases k with
      | none => simp [filter_hit_none, ih]
      | some k =>
          simp only [List.filterMap_cons, id_eq, List.map_cons, List.sum_cons]
          rw [ih, filter_hit_some]

end TinylambOpt.ResearchProofs.ResourcePolicies.JoinFanout.Goal_NullAwareFanoutReservation
