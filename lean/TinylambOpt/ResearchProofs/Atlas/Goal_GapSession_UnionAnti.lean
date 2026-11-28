import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `GapSession.UnionAnti` — `∀ b (ps : List Point) (rs : Rows), (∀ r ∈ rs, bounded b
  r.1) → let es := compile shape b (ps.map (fun p => (p,1))) rs.filter (fun r =>
  !covered shape ps r.1) = rs.filter (fun r => atPoint es r.1 == 0)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_GapSession_UnionAnti
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (atPoint_append atPoint_events boxIn prefixMass_append prefixMass_cons sum_indicator_any_zero sum_indicator_nonneg)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.GapSession

/-! The GapSession stencil is exactly one half-open rectangle, and that
rectangle is precisely the qualifier.  The compiled signed corner events
therefore count, for every row, how many probes cover it; the count is zero
exactly when `covered` is false. -/






private theorem box_iff_qualifies (p v : Point) :
    boxIn (box (p.y) (p.y + 8) (p.x - 1) (p.x + 2)) v = shape.qualifies p v := by
  unfold boxIn box shape
  apply Bool.eq_iff_iff.mpr
  simp only [Bool.and_eq_true, decide_eq_true_eq]
  constructor <;> intro h <;> omega

private theorem atPoint_compile_units (b : Int) (ps : List Point) (v : Point) :
    atPoint (compile shape b (ps.map (fun p => (p, (1 : Int))))) v =
      (ps.map (fun p => if shape.qualifies p v then (1 : Int) else 0)).sum := by
  unfold compile
  induction ps with
  | nil => simp [atPoint, prefixMass]
  | cons p ps ih =>
      simp only [List.map_cons, List.flatMap_cons]
      rw [atPoint_append, ih]
      have hsingle : (shape.stencil b p).flatMap (fun q => events q (1 : Int)) =
          events (box (p.y) (p.y + 8) (p.x - 1) (p.x + 2)) 1 := by
        simp [shape]
      rw [hsingle, atPoint_events, box_iff_qualifies]
      simp [box]



theorem sound_GapSession_UnionAnti : UnionAnti.Goal := by
  intro b ps rs hb
  dsimp only
  apply List.filter_congr
  intro r hr
  rw [atPoint_compile_units b ps r.1]
  rw [sum_indicator_any_zero]
  rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_GapSession_UnionAnti
