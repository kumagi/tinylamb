import TinylambOpt.ResearchProofs.SharedPairs.Pair_34f2c1da43
import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `StrictOverlap.UnionAnti` — `∀ b (ps : List Point) (rs : Rows), (∀ r ∈ rs, bounded b
  r.1 ∧ r.1.x < r.1.y) → let es := compile shape b (ps.map (fun p => (p,1)))
  rs.filter (fun r => !covered shape ps r.1) = rs.filter (fun r => atPoint es r.1 ==
  0)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_StrictOverlap_UnionAnti
open TinylambOpt.ResearchProofs.SharedPairs.Pair_34f2c1da43.V1 (probeSets)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V2 (coord)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (atPoint_append atPoint_events boxIn prefixMass_append prefixMass_cons pts sum_indicator_any_zero sum_indicator_nonneg)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.StrictOverlap

/-! Scratch exhaustive check on small inputs (build rows bounded by b = 2). -/

private def rows1 : List (Point × Int) :=
  (pts.filter (fun p => decide (p.x < p.y))).flatMap (fun p => [(p, -1), (p, 0), (p, 1)])


private def okRow (b : Int) (r : Point × Int) : Bool :=
  -b ≤ r.1.x && r.1.x ≤ b && -b ≤ r.1.y && r.1.y ≤ b && decide (r.1.x < r.1.y)

private def goalHolds (b : Int) (ps : List Point) (rs : Rows) : Bool :=
  rs.all (okRow b) →
    let es := compile shape b (ps.map (fun p => (p, 1)))
    rs.filter (fun r => !covered shape ps r.1) == rs.filter (fun r => atPoint es r.1 == 0)

#eval probeSets.all (fun ps => rows1.all (fun r => goalHolds 2 ps [r]) &&
  (rows1.take 12).all (fun r => (rows1.take 12).all (fun s => goalHolds 2 ps [r, s])))

/-! Event-transposition lemmas. A signed corner event batch evaluates, at a
    build row, to the signed coefficient exactly when the row lies in the
    half-open box. -/





/-! For a bounded nonempty build row and a nonempty probe interval, the
    stencil box membership is exactly strict overlap of the two intervals. -/
private theorem box_iff_qualifies (b : Int) (p v : Point) (hv : bounded b v)
    (hvx : v.x < v.y) (hp : p.x < p.y) :
    boxIn (box (-b) p.y (p.x + 1) (b + 1)) v = shape.qualifies p v := by
  unfold bounded at hv
  unfold boxIn box shape
  apply Bool.eq_iff_iff.mpr
  simp only [decide_eq_true_eq]
  by_cases hpx : p.x ≤ v.x <;> by_cases hpy : p.y ≤ v.y <;>
    simp [max, min, hpx, hpy] <;> omega

private theorem atPoint_compile_units (b : Int) (ps : List Point) (v : Point)
    (hv : bounded b v) (hvx : v.x < v.y) :
    atPoint (compile shape b (ps.map (fun p => (p, (1 : Int))))) v =
      (ps.map (fun p => if shape.qualifies p v then (1 : Int) else 0)).sum := by
  unfold compile
  induction ps with
  | nil => simp [atPoint, prefixMass]
  | cons p ps ih =>
      simp only [List.map_cons, List.flatMap_cons]
      rw [atPoint_append, ih]
      by_cases hp : p.x < p.y
      · have hsingle : (shape.stencil b p).flatMap (fun q => events q (1 : Int)) =
            events (box (-b) p.y (p.x + 1) (b + 1)) 1 := by
          simp [shape, hp]
        rw [hsingle, atPoint_events, box_iff_qualifies b p v hv hvx hp]
        simp [box]
      · have hempty : (shape.stencil b p).flatMap (fun q => events q (1 : Int)) = [] := by
          simp [shape, hp]
        have hqfalse : shape.qualifies p v = false := by
          apply Bool.eq_false_of_ne_true
          intro h
          have h' : max p.x v.x < min p.y v.y := by
            simpa [shape] using h
          omega
        rw [hempty, hqfalse]
        simp [atPoint, prefixMass]



theorem sound_StrictOverlap_UnionAnti : StrictOverlap.UnionAnti.Goal := by
  intro b ps rs hb
  dsimp only
  apply List.filter_congr
  intro r hr
  have hv := (hb r hr).1
  have hvx := (hb r hr).2
  rw [atPoint_compile_units b ps r.1 hv hvx]
  rw [sum_indicator_any_zero]
  rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_StrictOverlap_UnionAnti
