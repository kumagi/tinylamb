import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `ContainsTick.PrefixIndex` — `∀ b p rs, (∀ r ∈ rs, bounded b r.1) → indexed shape b p
  (prefixMass rs) = scan shape p rs`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ContainsTick_PrefixIndex
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V2 (prefixMass_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (boxIn corners_box_empty corners_box_one prefixMass_box sum_filter_eq_sum_if sum_map_zero_of_all_zero)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.ContainsTick








/-- On a bounded row the tick-containment predicate is the same as membership
    in the (nonempty) stencil rectangle: `v.x < p.x+1` is `v.x ≤ p.x` and
    `p.x+1 ≤ v.y` is `p.x < v.y`. -/
private theorem box_iff_qualifies (b : Int) (p v : Point) (hv : bounded b v)
    (_hx : -b < p.x + 1) (_hy : p.x + 1 < b + 1) :
    boxIn (box (-b) (p.x + 1) (p.x + 1) (b + 1)) v = shape.qualifies p v := by
  unfold bounded at hv
  unfold boxIn box shape
  apply Bool.eq_iff_iff.mpr
  simp only [Bool.and_eq_true, decide_eq_true_eq]
  constructor <;> intro h <;> omega

theorem sound_ContainsTick_PrefixIndex : PrefixIndex.Goal := by
  intro b p rs hb
  simp [indexed, scan, shape]
  by_cases hrect : (-b < p.x + 1 && p.x + 1 < b + 1) = true
  · have hconj : -b < p.x + 1 ∧ p.x + 1 < b + 1 := by
      simpa only [Bool.and_eq_true, decide_eq_true_eq] using hrect
    rw [corners_box_one (-b) (p.x + 1) (p.x + 1) (b + 1) rs hconj.1 hconj.2]
    rw [sum_filter_eq_sum_if, sum_filter_eq_sum_if]
    apply congrArg List.sum
    apply List.map_congr_left
    intro r hr
    rw [box_iff_qualifies b p r.1 (hb r hr) hconj.1 hconj.2]
    dsimp [shape]
    rfl
  · have hn : ¬(-b < p.x + 1 ∧ p.x + 1 < b + 1) := by
      intro h
      apply hrect
      simpa only [Bool.and_eq_true, decide_eq_true_eq] using h
    rw [corners_box_empty (-b) (p.x + 1) (p.x + 1) (b + 1) rs hn]
    symm
    rw [sum_filter_eq_sum_if]
    apply sum_map_zero_of_all_zero
    intro r hr
    have hqfalse : (decide (r.1.x ≤ p.x) && decide (p.x < r.1.y)) = false := by
      apply Bool.eq_false_of_ne_true
      intro ht
      have hv := hb r hr
      unfold bounded at hv
      simp only [Bool.and_eq_true, decide_eq_true_eq] at ht
      have hdisj : p.x + 1 ≤ -b ∨ b + 1 ≤ p.x + 1 := by omega
      rcases hdisj with h1 | h1 <;> omega
    simp [hqfalse]

end TinylambOpt.ResearchProofs.Atlas.Goal_ContainsTick_PrefixIndex
