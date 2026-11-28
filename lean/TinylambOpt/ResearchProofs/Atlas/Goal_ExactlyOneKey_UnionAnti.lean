import TinylambOpt.ResearchProofs.SharedPairs.Pair_53ad11da2c
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `ExactlyOneKey.UnionAnti` — `∀ b (ps : List Point) (rs : Rows), (∀ r ∈ rs, bounded b
  r.1) → let es := compile shape b (ps.map (fun p => (p,1))) rs.filter (fun r =>
  !covered shape ps r.1) = rs.filter (fun r => atPoint es r.1 == 0)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ExactlyOneKey_UnionAnti
open TinylambOpt.ResearchProofs.SharedPairs.Pair_53ad11da2c.V1 (atPoint_append atPoint_compile atPoint_events atPoint_flatMap_events inBox inBox_iff prefixMass_append prefixMass_cons stencilWeight stencilWeight_scale sum_indicator_any_zero sum_indicator_nonneg unionAnti_sound)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.ExactlyOneKey

/-! The compiled probe events form a signed tiling.  For a bounded build row,
the ExactlyOneKey stencil's weight is exactly the indicator of the XOR of the
two key equalities, so the sum over all probes counts how many probes cover
the row; this sum is zero exactly when the row is uncovered. -/














private theorem qual_eq (p v : Point) :
    shape.qualifies p v = decide ((v.x = p.x ∧ v.y ≠ p.y) ∨ (v.x ≠ p.x ∧ v.y = p.y)) := by
  by_cases hx : v.x = p.x
  · by_cases hy : v.y = p.y
    · simp [shape, hx, hy]
    · have hby : (v.y == p.y) = false := beq_eq_false_iff_ne.mpr hy
      simp [shape, hx, hy, hby]
  · by_cases hy : v.y = p.y
    · have hbx : (v.x == p.x) = false := beq_eq_false_iff_ne.mpr hx
      simp [shape, hx, hy, hbx]
    · have hbx : (v.x == p.x) = false := beq_eq_false_iff_ne.mpr hx
      have hby : (v.y == p.y) = false := beq_eq_false_iff_ne.mpr hy
      simp [shape, hx, hy, hbx, hby]

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    ((shape.stencil b p).map (fun q => if inBox q v then q.coeff else 0)).sum =
      if shape.qualifies p v then (1 : Int) else 0 := by
  rw [qual_eq p v]
  simp only [decide_eq_true_eq]
  by_cases hx : v.x = p.x <;> by_cases hy : v.y = p.y <;>
    simp [shape, box, inBox, bounded, hx, hy] at hv ⊢ <;> omega

theorem sound_ExactlyOneKey_UnionAnti : ExactlyOneKey.UnionAnti.Goal := by
  intro b ps rs hb
  exact unionAnti_sound shape b ps rs hb (fun p v hv => stencil_id b p v hv)

end TinylambOpt.ResearchProofs.Atlas.Goal_ExactlyOneKey_UnionAnti
