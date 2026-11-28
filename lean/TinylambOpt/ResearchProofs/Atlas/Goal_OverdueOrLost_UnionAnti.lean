import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `OverdueOrLost.UnionAnti` — `∀ b (ps : List Point) (rs : Rows), (∀ r ∈ rs, bounded b
  r.1) → let es := compile shape b (ps.map (fun p => (p,1))) rs.filter (fun r =>
  !covered shape ps r.1) = rs.filter (fun r => atPoint es r.1 == 0)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_OverdueOrLost_UnionAnti
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (atPoint_append atPoint_events boxIn prefixMass_append prefixMass_cons sum_indicator_any_zero sum_indicator_nonneg)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.OverdueOrLost






/-- The overdue half plane. -/
private theorem box1_iff (b : Int) (p v : Point) (hv : bounded b v) :
    boxIn (box (-b) (p.x) (p.y + 1) (b + 1)) v = (v.x < p.x && v.y > p.y) := by
  unfold bounded at hv
  unfold boxIn box
  apply Bool.eq_iff_iff.mpr
  simp only [Bool.and_eq_true, decide_eq_true_eq]
  constructor <;> intro h <;> omega

/-- The lost-at-zero point. -/
private theorem box2_iff (p v : Point) :
    boxIn (box (p.x) (p.x + 1) 0 1) v = (v.x == p.x && v.y == 0) := by
  unfold boxIn box
  apply Bool.eq_iff_iff.mpr
  simp [beq_iff_eq]
  constructor <;> intro h <;> omega

/-- The two stencil boxes never overlap: the first needs v.x < p.x, the second v.x = p.x. -/
private theorem boxes_disjoint (b : Int) (p v : Point) :
    !(boxIn (box (-b) (p.x) (p.y + 1) (b + 1)) v && boxIn (box (p.x) (p.x + 1) 0 1) v) := by
  unfold boxIn box
  simp
  omega

private theorem two_indicators (a c : Bool) (k₁ k₂ : Int) (hk : k₁ = k₂)
    (h : !(a && c)) :
    (if a then k₁ else 0) + (if c then k₂ else 0) = if a || c then k₂ else 0 := by
  subst k₁
  cases a <;> cases c <;> simp at h ⊢

/-- One probe contributes exactly one event count when it qualifies the row. -/
private theorem atPoint_probe (b : Int) (p v : Point) (hv : bounded b v) :
    atPoint ((shape.stencil b p).flatMap (fun q => events q (1 : Int))) v =
      if shape.qualifies p v then (1 : Int) else 0 := by
  rw [show shape.stencil b p =
      [box (-b) (p.x) (p.y + 1) (b + 1), box (p.x) (p.x + 1) 0 1] by rfl]
  simp only [List.flatMap_cons, List.flatMap_nil, List.append_nil]
  rw [atPoint_append, atPoint_events, atPoint_events]
  rw [two_indicators
        (boxIn (box (-b) (p.x) (p.y + 1) (b + 1)) v)
        (boxIn (box (p.x) (p.x + 1) 0 1) v)
        (1 * (box (-b) (p.x) (p.y + 1) (b + 1)).coeff)
        (1 * (box (p.x) (p.x + 1) 0 1).coeff)
        rfl (boxes_disjoint b p v)]
  rw [box1_iff b p v hv, box2_iff p v]
  simp [box, shape]

/-- The compiled event stream counts qualifying probes, with multiplicity. -/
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
      simp



theorem sound_OverdueOrLost_UnionAnti : UnionAnti.Goal := by
  intro b ps rs hb
  dsimp only
  apply List.filter_congr
  intro r hr
  have hv := hb r hr
  rw [atPoint_compile_units b ps r.1 hv]
  rw [sum_indicator_any_zero]
  rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_OverdueOrLost_UnionAnti
