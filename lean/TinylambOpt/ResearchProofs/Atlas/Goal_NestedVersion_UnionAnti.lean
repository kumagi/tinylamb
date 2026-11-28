import TinylambOpt.ResearchProofs.SharedPairs.Pair_34f2c1da43
import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `NestedVersion.UnionAnti` — `∀ b (ps : List Point) (rs : Rows), (∀ r ∈ rs, bounded b
  r.1) → let es := compile shape b (ps.map (fun p => (p,1))) rs.filter (fun r =>
  !covered shape ps r.1) = rs.filter (fun r => atPoint es r.1 == 0)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_NestedVersion_UnionAnti
open TinylambOpt.ResearchProofs.SharedPairs.Pair_34f2c1da43.V1 (probeSets)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V2 (coord)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (atPoint_append atPoint_events boxIn prefixMass_append prefixMass_cons pts sum_indicator_any_zero sum_indicator_nonneg)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.NestedVersion

/-! Scratch exhaustive check on small inputs (build rows bounded by b = 2). -/
private def goalHolds (b : Int) (ps : List Point) (rs : Rows) : Bool :=
  rs.all (fun r => -b ≤ r.1.x && r.1.x ≤ b && -b ≤ r.1.y && r.1.y ≤ b) →
    let es := compile shape b (ps.map (fun p => (p, 1)))
    rs.filter (fun r => !covered shape ps r.1) == rs.filter (fun r => atPoint es r.1 == 0)

#eval probeSets.all (fun ps => pts.all (fun p => ([-1, 0, 1].all (fun w => goalHolds 2 ps [(p, w)]))))
#eval probeSets.all (fun ps => (pts.take 9).all (fun p => (pts.take 9).all (fun q =>
  goalHolds 2 ps [(p, 1), (q, 2), (⟨0, 0⟩, -1)])))

/-! Event-transposition lemmas: a batch of signed corner events evaluates at a
    build row to the signed coefficient exactly when the row is in the box. -/





/-! For a bounded build row, stencil box membership is exactly the
    containment test, even when the probe lies outside the bound. -/
private theorem box_iff_qualifies (b : Int) (p v : Point) (hv : bounded b v) :
    boxIn (box p.x (b + 1) (-b) (p.y + 1)) v = shape.qualifies p v := by
  unfold bounded at hv
  unfold boxIn box shape
  apply Bool.eq_iff_iff.mpr
  simp only [Bool.and_eq_true, decide_eq_true_eq]
  constructor <;> intro h <;> omega

private theorem atPoint_compile_units (b : Int) (ps : List Point) (v : Point)
    (hv : bounded b v) :
    atPoint (compile shape b (ps.map (fun p => (p, (1 : Int))))) v =
      (ps.map (fun p => if shape.qualifies p v then (1 : Int) else 0)).sum := by
  unfold compile
  induction ps with
  | nil => simp [atPoint, prefixMass]
  | cons p ps ih =>
      simp only [List.map_cons, List.flatMap_cons]
      rw [atPoint_append, ih]
      have hsingle : (shape.stencil b p).flatMap (fun q => events q (1 : Int)) =
          events (box p.x (b + 1) (-b) (p.y + 1)) 1 := by
        simp [shape]
      rw [hsingle, atPoint_events, box_iff_qualifies b p v hv]
      simp [box]



theorem sound_NestedVersion_UnionAnti : NestedVersion.UnionAnti.Goal := by
  intro b ps rs hb
  dsimp only
  apply List.filter_congr
  intro r hr
  have hv := hb r hr
  rw [atPoint_compile_units b ps r.1 hv]
  rw [sum_indicator_any_zero]
  rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_NestedVersion_UnionAnti
