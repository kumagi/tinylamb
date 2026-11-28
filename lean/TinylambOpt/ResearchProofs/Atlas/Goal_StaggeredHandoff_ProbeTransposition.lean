import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `StaggeredHandoff.ProbeTransposition` — `∀ b (ps rs : Rows), (∀ r ∈ rs, bounded b
  r.1) → (ps.map (fun (p,w) => w * scan shape p rs)).sum = (rs.map (fun (r,w) => w *
  atPoint (compile shape b ps) r)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_StaggeredHandoff_ProbeTransposition
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V2 (prefixMass_append prefixMass_cons)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (atPoint_append atPoint_events boxIn sum_congr sum_filter_eq_sum_if sum_map_add sum_map_mul_const sum_map_zero sum_swap)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.StaggeredHandoff

/-! Finite-list algebra shared by the scan side and the event side. -/










/-! Events of one rectangle transpose into its indicator. -/



/-! The single-box stencil of StaggeredHandoff. -/

private def sb (b : Int) (p : Point) : Box := box (p.x + 1) p.y (p.y + 1) (b + 1)

private theorem atPoint_stencil_events (b : Int) (p : Point) (w : Int) (r : Point) :
    atPoint ((shape.stencil b p).flatMap (events · w)) r =
      if boxIn (sb b p) r then w else 0 := by
  have hs : (shape.stencil b p).flatMap (events · w) = events (sb b p) w := by
    simp [shape, sb]
  rw [hs, atPoint_events]
  simp [sb, box]
  rfl

private theorem atPoint_compile_staggered (b : Int) (ps : Rows) (r : Point) :
    atPoint (compile shape b ps) r =
      (ps.map (fun pr => if boxIn (sb b pr.1) r then pr.2 else 0)).sum := by
  unfold compile
  induction ps with
  | nil => simp [atPoint, prefixMass]
  | cons pr ps ih =>
      rw [List.flatMap_cons, atPoint_append, atPoint_stencil_events, ih]
      simp

private theorem qualifies_eq_boxIn (b : Int) (p v : Point) (hv : bounded b v) :
    shape.qualifies p v = boxIn (sb b p) v := by
  have hv' : -b ≤ v.x ∧ v.x ≤ b ∧ -b ≤ v.y ∧ v.y ≤ b := by
    simpa [bounded] using hv
  by_cases hq : shape.qualifies p v
  · have hq' : p.x < v.x ∧ v.x < p.y ∧ p.y < v.y := by
      simpa [shape, and_assoc] using hq
    have hbb : boxIn (sb b p) v = true := by
      change decide (p.x + 1 ≤ v.x ∧ v.x < p.y ∧ p.y + 1 ≤ v.y ∧ v.y < b + 1) = true
      exact decide_eq_true (by omega)
    simp [hq, hbb]
  · have hq' : ¬ (p.x < v.x ∧ v.x < p.y ∧ p.y < v.y) := by
      intro h
      apply hq
      simpa [shape, and_assoc] using h
    have hbb : boxIn (sb b p) v = false := by
      change decide (p.x + 1 ≤ v.x ∧ v.x < p.y ∧ p.y + 1 ≤ v.y ∧ v.y < b + 1) = false
      exact decide_eq_false_iff_not.mpr (by
        intro hbox
        apply hq'
        omega)
    simp [hq, hbb]

private theorem scan_eq_boxsum (b : Int) (p : Point) (rs : Rows)
    (hb : ∀ r ∈ rs, bounded b r.1) :
    scan shape p rs =
      (rs.map (fun r => if boxIn (sb b p) r.1 then r.2 else 0)).sum := by
  rw [scan, sum_filter_eq_sum_if]
  apply sum_congr
  intro r hr
  rw [qualifies_eq_boxIn b p r.1 (hb r hr)]

theorem sound_StaggeredHandoff_ProbeTransposition :
    TinylambOpt.ResearchGoals.Atlas.RangePlans.StaggeredHandoff.ProbeTransposition.Goal := by
  intro b ps rs hb
  have hleft : ps.map (fun (p, w) => w * scan shape p rs) =
      ps.map (fun pr => pr.2 *
        (rs.map (fun rr => if boxIn (sb b pr.1) rr.1 then rr.2 else 0)).sum) := by
    apply List.map_congr_left
    rintro ⟨p, w⟩ _
    dsimp
    rw [scan_eq_boxsum b p rs hb]
  have hright : rs.map (fun (r, w) => w * atPoint (compile shape b ps) r) =
      rs.map (fun rr => rr.2 *
        (ps.map (fun pr => if boxIn (sb b pr.1) rr.1 then pr.2 else 0)).sum) := by
    apply List.map_congr_left
    rintro ⟨r, w⟩ _
    dsimp
    rw [atPoint_compile_staggered]
  rw [hleft, hright]
  have hs1 : (ps.map (fun pr => pr.2 *
      (rs.map (fun rr => if boxIn (sb b pr.1) rr.1 then rr.2 else 0)).sum)).sum =
      (ps.map (fun pr => (rs.map (fun rr =>
        if boxIn (sb b pr.1) rr.1 then pr.2 * rr.2 else 0)).sum)).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro pr _
    calc
      pr.2 * (rs.map (fun rr => if boxIn (sb b pr.1) rr.1 then rr.2 else 0)).sum =
          (rs.map (fun rr => pr.2 * (if boxIn (sb b pr.1) rr.1 then rr.2 else 0))).sum :=
        (sum_map_mul_const rs (fun rr => if boxIn (sb b pr.1) rr.1 then rr.2 else 0) pr.2).symm
      _ = (rs.map (fun rr => if boxIn (sb b pr.1) rr.1 then pr.2 * rr.2 else 0)).sum := by
        apply congrArg List.sum
        apply List.map_congr_left
        intro rr _
        by_cases h : boxIn (sb b pr.1) rr.1 <;> simp [h]
  have hswap : (ps.map (fun pr => (rs.map (fun rr =>
      if boxIn (sb b pr.1) rr.1 then pr.2 * rr.2 else 0)).sum)).sum =
      (rs.map (fun rr => (ps.map (fun pr =>
        if boxIn (sb b pr.1) rr.1 then pr.2 * rr.2 else 0)).sum)).sum := by
    exact sum_swap ps rs (fun pr rr => if boxIn (sb b pr.1) rr.1 then pr.2 * rr.2 else 0)
  rw [hs1, hswap]
  apply sum_congr
  intro rr _
  calc
    (ps.map (fun pr => if boxIn (sb b pr.1) rr.1 then pr.2 * rr.2 else 0)).sum =
        (ps.map (fun pr => rr.2 * (if boxIn (sb b pr.1) rr.1 then pr.2 else 0))).sum := by
      apply congrArg List.sum
      apply List.map_congr_left
      intro pr _
      by_cases h : boxIn (sb b pr.1) rr.1 <;> simp [h, Int.mul_comm]
    _ = rr.2 * (ps.map (fun pr => if boxIn (sb b pr.1) rr.1 then pr.2 else 0)).sum :=
      sum_map_mul_const ps (fun pr => if boxIn (sb b pr.1) rr.1 then pr.2 else 0) rr.2

end TinylambOpt.ResearchProofs.Atlas.Goal_StaggeredHandoff_ProbeTransposition
