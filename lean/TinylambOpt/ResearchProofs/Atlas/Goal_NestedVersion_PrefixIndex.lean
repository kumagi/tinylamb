import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `NestedVersion.PrefixIndex` — `∀ b p rs, (∀ r ∈ rs, bounded b r.1) → indexed shape b
  p (prefixMass rs) = scan shape p rs`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_NestedVersion_PrefixIndex
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V2 (prefixMass_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (boxIn corners_box_empty corners_box_one prefixMass_box sum_filter_eq_sum_if sum_map_zero_of_all_zero)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.NestedVersion








/-- On a bounded build row, membership in the stencil rectangle is exactly
    containment of the build version in the probe interval: the upper bounds
    `p.x < b+1` and `-b < p.y+1` make the two truncation clauses vacuous. -/
private theorem box_iff_qualifies (b : Int) (p v : Point) (hv : bounded b v)
    (_hx : p.x < b + 1) (_hy : -b < p.y + 1) :
    boxIn (box p.x (b + 1) (-b) (p.y + 1)) v = shape.qualifies p v := by
  unfold bounded at hv
  unfold boxIn box shape
  apply Bool.eq_iff_iff.mpr
  simp only [Bool.and_eq_true, decide_eq_true_eq]
  constructor <;> intro h <;> omega

theorem sound_NestedVersion_PrefixIndex : PrefixIndex.Goal := by
  intro b p rs hb
  simp [indexed, scan, shape]
  by_cases hrect : (p.x < b + 1 && -b < p.y + 1) = true
  · have hconj : p.x < b + 1 ∧ -b < p.y + 1 := by
      simpa only [Bool.and_eq_true, decide_eq_true_eq] using hrect
    rw [corners_box_one p.x (b + 1) (-b) (p.y + 1) rs hconj.1 hconj.2]
    rw [sum_filter_eq_sum_if, sum_filter_eq_sum_if]
    apply congrArg List.sum
    apply List.map_congr_left
    intro r hr
    rw [box_iff_qualifies b p r.1 (hb r hr) hconj.1 hconj.2]
    dsimp [shape]
    rfl
  · have hn : ¬(p.x < b + 1 ∧ -b < p.y + 1) := by
      intro h
      apply hrect
      simpa only [Bool.and_eq_true, decide_eq_true_eq] using h
    rw [corners_box_empty p.x (b + 1) (-b) (p.y + 1) rs hn]
    symm
    rw [sum_filter_eq_sum_if]
    apply sum_map_zero_of_all_zero
    intro r hr
    have hqfalse : (decide (p.x ≤ r.1.x) && decide (r.1.y ≤ p.y)) = false := by
      apply Bool.eq_false_of_ne_true
      intro ht
      have hv := hb r hr
      unfold bounded at hv
      simp only [Bool.and_eq_true, decide_eq_true_eq] at ht
      have hdisj : b + 1 ≤ p.x ∨ p.y + 1 ≤ -b := by omega
      rcases hdisj with h1 | h1 <;> omega
    simp [hqfalse]

end TinylambOpt.ResearchProofs.Atlas.Goal_NestedVersion_PrefixIndex
