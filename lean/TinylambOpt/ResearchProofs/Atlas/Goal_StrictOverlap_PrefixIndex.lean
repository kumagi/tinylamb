import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `StrictOverlap.PrefixIndex` — `∀ b p rs, (∀ r ∈ rs, bounded b r.1 ∧ r.1.x < r.1.y) →
  indexed shape b p (prefixMass rs) = scan shape p rs`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_StrictOverlap_PrefixIndex
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V2 (prefixMass_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (boxIn corners_box_empty corners_box_one prefixMass_box sum_filter_eq_sum_if sum_map_zero_of_all_zero)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.StrictOverlap








/-- On a bounded nonempty build row with a nonempty probe interval, membership
    in the stencil rectangle is exactly strict overlap of the two intervals. -/
private theorem box_iff_qualifies (b : Int) (p v : Point) (hv : bounded b v)
    (hvx : v.x < v.y) (hp : p.x < p.y)
    (_hx : -b < p.y) (_hy : p.x + 1 < b + 1) :
    boxIn (box (-b) p.y (p.x + 1) (b + 1)) v = shape.qualifies p v := by
  unfold bounded at hv
  unfold boxIn box shape
  apply Bool.eq_iff_iff.mpr
  simp only [decide_eq_true_eq]
  constructor <;> intro h <;> omega

theorem sound_StrictOverlap_PrefixIndex : PrefixIndex.Goal := by
  intro b p rs hb
  by_cases hp : p.x < p.y
  · simp [indexed, scan, shape, hp]
    by_cases hrect : (-b < p.y && p.x + 1 < b + 1) = true
    · have hconj : -b < p.y ∧ p.x + 1 < b + 1 := by
        simpa only [Bool.and_eq_true, decide_eq_true_eq] using hrect
      rw [corners_box_one (-b) (p.y) (p.x + 1) (b + 1) rs hconj.1 hconj.2]
      rw [sum_filter_eq_sum_if, sum_filter_eq_sum_if]
      apply congrArg List.sum
      apply List.map_congr_left
      intro r hr
      rw [box_iff_qualifies b p r.1 (hb r hr).1 (hb r hr).2 hp hconj.1 hconj.2]
      dsimp [shape]
      rfl
    · have hn : ¬(-b < p.y ∧ p.x + 1 < b + 1) := by
        intro h
        apply hrect
        simpa only [Bool.and_eq_true, decide_eq_true_eq] using h
      rw [corners_box_empty (-b) (p.y) (p.x + 1) (b + 1) rs hn]
      symm
      rw [sum_filter_eq_sum_if]
      apply sum_map_zero_of_all_zero
      intro r hr
      have hqfalse : (decide (max p.x r.1.x < min p.y r.1.y)) = false := by
        apply Bool.eq_false_of_ne_true
        intro ht
        have ht' : max p.x r.1.x < min p.y r.1.y := by simpa using ht
        have hv := (hb r hr).1
        unfold bounded at hv
        omega
      simp [hqfalse]
  · simp [indexed, scan, shape, hp]
    symm
    rw [sum_filter_eq_sum_if]
    apply sum_map_zero_of_all_zero
    intro r hr
    have hqfalse : (decide (max p.x r.1.x < min p.y r.1.y)) = false := by
      apply Bool.eq_false_of_ne_true
      intro ht
      have ht' : max p.x r.1.x < min p.y r.1.y := by simpa using ht
      omega
    simp [hqfalse]

end TinylambOpt.ResearchProofs.Atlas.Goal_StrictOverlap_PrefixIndex
