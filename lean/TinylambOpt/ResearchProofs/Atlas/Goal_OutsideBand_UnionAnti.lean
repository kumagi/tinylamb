import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `OutsideBand.UnionAnti` — `∀ b (ps : List Point) (rs : Rows), (∀ r ∈ rs, bounded b
  r.1) → let es := compile shape b (ps.map (fun p => (p,1))) rs.filter (fun r =>
  !covered shape ps r.1) = rs.filter (fun r => atPoint es r.1 == 0)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_OutsideBand_UnionAnti
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (atPoint_append atPoint_events boxIn coord okRow prefixMass_append prefixMass_cons probeSets pts rows1 sum_indicator_any_zero sum_indicator_nonneg)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.OutsideBand

/-! Scratch exhaustive check on small inputs: build rows bounded by b = 2,
    probes (including ones outside the bound) drawn from a small grid. -/




private def goalHolds (b : Int) (ps : List Point) (rs : Rows) : Bool :=
  rs.all (okRow b) →
    let es := compile shape b (ps.map (fun p => (p, 1)))
    rs.filter (fun r => !covered shape ps r.1) == rs.filter (fun r => atPoint es r.1 == 0)

#eval probeSets.all (fun ps => rows1.all (fun r => goalHolds 2 ps [r]))

/-! Event-transposition lemmas. A signed corner event batch evaluates, at a
    build row, to the signed coefficient exactly when the row lies in the
    half-open box. -/





/-! The wide box contains every bounded build row. -/
private theorem whole_box_in (b : Int) (v : Point) (hv : bounded b v) :
    boxIn (box (-b) (b + 1) (-b) (b + 1)) v = true := by
  unfold bounded at hv
  unfold boxIn box
  simp only [decide_eq_true_eq]
  omega

/-! The inner box is exactly the complement of the outside-band predicate:
    |v.x - p.x| ≤ 2 and |v.y - p.y| ≤ 4. -/
private theorem inner_iff_not_qualifies (p v : Point) :
    boxIn (box (p.x - 2) (p.x + 3) (p.y - 4) (p.y + 5) (-1)) v =
      !shape.qualifies p v := by
  apply Bool.eq_iff_iff.mpr
  unfold boxIn box shape
  simp only
  by_cases hx : (v.x - p.x).natAbs > 2 <;> by_cases hy : (v.y - p.y).natAbs > 4 <;>
    simp [hx, hy] <;> omega

/-! One probe contributes +1 for the wide box and -1 when the row falls in
    the inner box, i.e. exactly the indicator of the outside-band predicate. -/
private theorem atPoint_probe (b : Int) (p v : Point) (hv : bounded b v) :
    atPoint ((shape.stencil b p).flatMap (fun q => events q (1 : Int))) v =
      if shape.qualifies p v then (1 : Int) else 0 := by
  have hsingle : (shape.stencil b p).flatMap (fun q => events q (1 : Int)) =
      events (box (-b) (b + 1) (-b) (b + 1)) 1 ++
        events (box (p.x - 2) (p.x + 3) (p.y - 4) (p.y + 5) (-1)) 1 := by
    simp [shape]
  rw [hsingle, atPoint_append, atPoint_events, atPoint_events]
  rw [whole_box_in b v hv, inner_iff_not_qualifies p v]
  by_cases hq : shape.qualifies p v = true
  · simp [hq, box]
  · have hqf : shape.qualifies p v = false := Bool.eq_false_of_ne_true hq
    simp [hqf, box]

private theorem atPoint_compile_units (b : Int) (ps : List Point) (v : Point)
    (hv : bounded b v) :
    atPoint (compile shape b (ps.map (fun p => (p, (1 : Int))))) v =
      (ps.map (fun p => if shape.qualifies p v then (1 : Int) else 0)).sum := by
  unfold compile
  induction ps with
  | nil => simp [atPoint, prefixMass]
  | cons p ps ih =>
      simp only [List.map_cons, List.flatMap_cons]
      rw [atPoint_append, ih, atPoint_probe b p v hv]
      simp [List.sum_cons]



theorem sound_OutsideBand_UnionAnti : UnionAnti.Goal := by
  intro b ps rs hb
  dsimp only
  apply List.filter_congr
  intro r hr
  have hv := hb r hr
  rw [atPoint_compile_units b ps r.1 hv]
  rw [sum_indicator_any_zero]
  rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_OutsideBand_UnionAnti
