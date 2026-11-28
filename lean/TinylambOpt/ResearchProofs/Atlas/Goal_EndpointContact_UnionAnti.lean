import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `EndpointContact.UnionAnti` — `∀ b (ps : List Point) (rs : Rows), (∀ r ∈ rs, bounded
  b r.1) → let es := compile shape b (ps.map (fun p => (p,1))) rs.filter (fun r =>
  !covered shape ps r.1) = rs.filter (fun r => atPoint es r.1 == 0)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_EndpointContact_UnionAnti
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (atPoint_append atPoint_events boxIn coord okRow prefixMass_append prefixMass_cons probeSets pts rows1 sum_indicator_any_zero sum_indicator_nonneg)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.EndpointContact

/-! Small exhaustive check: build rows bounded by b = 2, probes may lie
    outside the bound because the stencil only uses the probe endpoints. -/




private def goalHolds (b : Int) (ps : List Point) (rs : Rows) : Bool :=
  rs.all (okRow b) →
    let es := compile shape b (ps.map (fun p => (p, 1)))
    rs.filter (fun r => !covered shape ps r.1) == rs.filter (fun r => atPoint es r.1 == 0)

#eval probeSets.all (fun ps => rows1.all (fun r => goalHolds 2 ps [r]))

/-! Event transposition. A batch of signed corner events evaluates, at a
    build row, to the signed coefficient exactly when the row lies in the
    half-open box. -/





/-! For a bounded build row, each stencil box membership reduces to an
    endpoint equality (or a pair of them for the negative intersection box). -/
private theorem box1_iff (b : Int) (p v : Point) (hv : bounded b v) :
    boxIn (box (p.y) (p.y + 1) (-b) (b + 1)) v = (v.x == p.y) := by
  unfold bounded at hv
  unfold boxIn box
  by_cases h : v.x = p.y
  · have ht : decide (p.y ≤ v.x ∧ v.x < p.y + 1 ∧ -b ≤ v.y ∧ v.y < b + 1) = true := by
      apply decide_eq_true_eq.mpr
      omega
    have hr : (v.x == p.y) = true := by simp [h]
    rw [ht, hr]
  · have hf : decide (p.y ≤ v.x ∧ v.x < p.y + 1 ∧ -b ≤ v.y ∧ v.y < b + 1) = false := by
      apply decide_eq_false_iff_not.mpr
      intro hc
      omega
    have hr : (v.x == p.y) = false := by simp [h]
    rw [hf, hr]

private theorem box2_iff (b : Int) (p v : Point) (hv : bounded b v) :
    boxIn (box (-b) (b + 1) (p.x) (p.x + 1)) v = (v.y == p.x) := by
  unfold bounded at hv
  unfold boxIn box
  by_cases h : v.y = p.x
  · have ht : decide (-b ≤ v.x ∧ v.x < b + 1 ∧ p.x ≤ v.y ∧ v.y < p.x + 1) = true := by
      apply decide_eq_true_eq.mpr
      omega
    have hr : (v.y == p.x) = true := by simp [h]
    rw [ht, hr]
  · have hf : decide (-b ≤ v.x ∧ v.x < b + 1 ∧ p.x ≤ v.y ∧ v.y < p.x + 1) = false := by
      apply decide_eq_false_iff_not.mpr
      intro hc
      omega
    have hr : (v.y == p.x) = false := by simp [h]
    rw [hf, hr]

private theorem box3_iff (p v : Point) :
    boxIn (box (p.y) (p.y + 1) (p.x) (p.x + 1) (-1)) v = (v.x == p.y && v.y == p.x) := by
  unfold boxIn box
  by_cases hx : v.x = p.y <;> by_cases hy : v.y = p.x
  · have ht : decide (p.y ≤ v.x ∧ v.x < p.y + 1 ∧ p.x ≤ v.y ∧ v.y < p.x + 1) = true := by
      apply decide_eq_true_eq.mpr
      omega
    have hr : (v.x == p.y && v.y == p.x) = true := by simp [hx, hy]
    rw [ht, hr]
  · have hf : decide (p.y ≤ v.x ∧ v.x < p.y + 1 ∧ p.x ≤ v.y ∧ v.y < p.x + 1) = false := by
      apply decide_eq_false_iff_not.mpr
      intro hc
      omega
    have hr : (v.x == p.y && v.y == p.x) = false := by simp [hx, hy]
    rw [hf, hr]
  · have hf : decide (p.y ≤ v.x ∧ v.x < p.y + 1 ∧ p.x ≤ v.y ∧ v.y < p.x + 1) = false := by
      apply decide_eq_false_iff_not.mpr
      intro hc
      omega
    have hr : (v.x == p.y && v.y == p.x) = false := by simp [hx, hy]
    rw [hf, hr]
  · have hf : decide (p.y ≤ v.x ∧ v.x < p.y + 1 ∧ p.x ≤ v.y ∧ v.y < p.x + 1) = false := by
      apply decide_eq_false_iff_not.mpr
      intro hc
      omega
    have hr : (v.x == p.y && v.y == p.x) = false := by simp [hx, hy]
    rw [hf, hr]

private theorem atPoint_stencil (b : Int) (p v : Point) (hv : bounded b v) :
    atPoint ((shape.stencil b p).flatMap (fun q => events q (1 : Int))) v =
      (if shape.qualifies p v then (1 : Int) else 0) := by
  rw [show (shape.stencil b p).flatMap (fun q => events q (1 : Int)) =
      events (box (p.y) (p.y + 1) (-b) (b + 1)) 1 ++
      events (box (-b) (b + 1) (p.x) (p.x + 1)) 1 ++
      events (box (p.y) (p.y + 1) (p.x) (p.x + 1) (-1)) 1 by simp [shape]]
  rw [atPoint_append, atPoint_append]
  rw [atPoint_events, atPoint_events, atPoint_events]
  rw [box1_iff b p v hv, box2_iff b p v hv, box3_iff p v]
  simp [box]
  by_cases hx : v.x = p.y <;> by_cases hy : v.y = p.x <;> simp [hx, hy, shape]

private theorem atPoint_compile_units (b : Int) (ps : List Point) (v : Point)
    (hv : bounded b v) :
    atPoint (compile shape b (ps.map (fun p => (p, (1 : Int))))) v =
      (ps.map (fun p => if shape.qualifies p v then (1 : Int) else 0)).sum := by
  unfold compile
  induction ps with
  | nil => simp [atPoint, prefixMass]
  | cons p ps ih =>
      simp only [List.map_cons, List.flatMap_cons]
      rw [atPoint_append, ih, atPoint_stencil b p v hv]
      simp



theorem sound_EndpointContact_UnionAnti : UnionAnti.Goal := by
  intro b ps rs hb
  dsimp only
  apply List.filter_congr
  intro r hr
  have hv := hb r hr
  rw [atPoint_compile_units b ps r.1 hv]
  rw [sum_indicator_any_zero]
  rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_EndpointContact_UnionAnti
