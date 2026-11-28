import TinylambOpt.ResearchProofs.SharedPairs.Pair_67f25ce7c0
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b2e76f052e
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `CrossChannel.ProbeTransposition` — `∀ b (ps rs : Rows), (∀ r ∈ rs, bounded b r.1) →
  (ps.map (fun (p,w) => w * scan shape p rs)).sum = (rs.map (fun (r,w) => w * atPoint
  (compile shape b ps) r)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_CrossChannel_ProbeTransposition
open TinylambOpt.ResearchProofs.SharedPairs.Pair_67f25ce7c0.V1 (scan_eq_sum_indicators sum_filter_eq_sum_if sum_map_add sum_map_zero sum_swap)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b2e76f052e.V1 (atPoint_append compile_cons prefixMass_append prefixMass_cons sum_map_mul_left)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.CrossChannel

/-! Finite-list and rectangle algebra shared by the scan side and the event side. -/

private def inBox (q : Box) (v : Point) : Bool :=
  decide (q.x0 ≤ v.x ∧ v.x < q.x1 ∧ q.y0 ≤ v.y ∧ v.y < q.y1)








/-! Transposing one probe rectangle into boundary events. -/


private theorem atPoint_events (q : Box) (w : Int) (r : Point) :
    atPoint (events q w) r = if inBox q r then w * q.coeff else 0 := by
  unfold events
  by_cases hb : (q.x0 < q.x1 && q.y0 < q.y1) = true
  · simp [hb, atPoint, prefixMass]
    by_cases hx0 : q.x0 < r.x + 1 <;> by_cases hx1 : q.x1 < r.x + 1 <;>
      by_cases hy0 : q.y0 < r.y + 1 <;> by_cases hy1 : q.y1 < r.y + 1 <;>
      by_cases hxl : q.x0 ≤ r.x <;> by_cases hyl : q.y0 ≤ r.y <;>
      simp [inBox, decide_eq_true_eq, hx0, hx1, hy0, hy1, hxl, hyl] <;> grind
  · have hb' : (q.x0 < q.x1 && q.y0 < q.y1) = false :=
      Bool.eq_false_of_ne_true hb
    simp [hb', atPoint, prefixMass]
    have hn : inBox q r = false := by
      unfold inBox
      apply Bool.eq_false_of_ne_true
      intro hbin
      simp only [decide_eq_true_eq] at hbin
      rcases hbin with ⟨hxlo, hxhi, hylo, hyhi⟩
      have : q.x0 < q.x1 ∧ q.y0 < q.y1 := by omega
      exact hb (by simp [this])
    simp [hn]

private theorem atPoint_flatMap_events (ss : List Box) (w : Int) (r : Point) :
    atPoint (ss.flatMap (events · w)) r =
      (ss.map (fun q => if inBox q r then w * q.coeff else 0)).sum := by
  induction ss with
  | nil => simp [atPoint, prefixMass]
  | cons q qs ih =>
      simp only [List.flatMap_cons]
      rw [atPoint_append, atPoint_events, ih]
      simp


private def stencilWeight (s : Shape) (b : Int) (p v : Point) : Int :=
  ((s.stencil b p).map (fun q => if inBox q v then q.coeff else 0)).sum

private theorem stencilWeight_scale_list (ss : List Box) (v : Point) (w : Int) :
    (ss.map (fun q => if inBox q v then w * q.coeff else 0)).sum =
      w * (ss.map (fun q => if inBox q v then q.coeff else 0)).sum := by
  induction ss with
  | nil => simp
  | cons q qs ih =>
      by_cases h : inBox q v = true
      · simp only [List.map_cons, List.sum_cons, h, if_true, ih, Int.mul_add]
        try ac_rfl
      · simp [h, ih]

private theorem stencilWeight_scale (s : Shape) (b : Int) (p v : Point) (w : Int) :
    ((s.stencil b p).map (fun q => if inBox q v then w * q.coeff else 0)).sum =
      w * stencilWeight s b p v := by
  exact stencilWeight_scale_list (s.stencil b p) v w

private theorem atPoint_compile (s : Shape) (b : Int) (ps : Rows) (r : Point) :
    atPoint (compile s b ps) r =
      (ps.map (fun (q, w) => w * stencilWeight s b q r)).sum := by
  induction ps with
  | nil => simp [compile, atPoint, prefixMass]
  | cons pw ps ih =>
      rcases pw with ⟨p, w⟩
      rw [compile_cons, atPoint_append, atPoint_flatMap_events, ih]
      rw [stencilWeight_scale]
      simp

/-! The CrossChannel stencil is the indicator of its qualifying relation on bounded rows. -/

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, stencilWeight, inBox, bounded] at hv ⊢
  omega


private theorem probeTransposition_of_stencil (s : Shape)
    (hst : ∀ b p v, bounded b v →
      stencilWeight s b p v = if s.qualifies p v then (1 : Int) else 0) :
    ∀ b (ps rs : Rows), (∀ r ∈ rs, bounded b r.1) →
      (ps.map (fun (p, w) => w * scan s p rs)).sum =
        (rs.map (fun (r, w) => w * atPoint (compile s b ps) r)).sum := by
  intro b ps rs hb
  induction ps with
  | nil =>
      simp [compile, atPoint, prefixMass, Int.mul_zero]
      exact (sum_map_zero rs).symm
  | cons pr ps ih =>
      rcases pr with ⟨p, w⟩
      have hsplit : ∀ (r : Point), atPoint (compile s b ((p, w) :: ps)) r =
          atPoint (compile s b [(p, w)]) r + atPoint (compile s b ps) r := by
        intro r
        rw [compile_cons, atPoint_append]
        congr 1 <;> simp [compile]
      change w * scan s p rs + (ps.map (fun (p, w) => w * scan s p rs)).sum =
        (rs.map (fun (r, v) => v * atPoint (compile s b ((p, w) :: ps)) r)).sum
      have hm : rs.map (fun (r, v) => v * atPoint (compile s b ((p, w) :: ps)) r) =
          rs.map (fun (r, v) => v * atPoint (compile s b [(p, w)]) r +
            v * atPoint (compile s b ps) r) := by
        apply List.map_congr_left
        intro rr hrr
        rcases rr with ⟨r, v⟩
        simp only [hsplit r, Int.mul_add]
      rw [hm, sum_map_add]
      rw [ih]
      have hone : w * scan s p rs =
          (rs.map (fun (r, v) => v * atPoint (compile s b [(p, w)]) r)).sum := by
        have hat : ∀ r ∈ rs, atPoint (compile s b [(p, w)]) r.1 =
            w * (if s.qualifies p r.1 then (1 : Int) else 0) := by
          intro r hr
          have hrp := hb r hr
          rw [atPoint_compile]
          simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
          rw [hst b p r.1 hrp]
        have hat2 : rs.map (fun (r, v) => v * atPoint (compile s b [(p, w)]) r) =
            rs.map (fun (r, v) => v * (w * (if s.qualifies p r then (1 : Int) else 0))) := by
          apply List.map_congr_left
          intro rr hrr
          have hrp := hb rr hrr
          rcases rr with ⟨r, v⟩
          change v * atPoint (compile s b [(p, w)]) r = v * (w * (if s.qualifies p r then (1 : Int) else 0))
          rw [atPoint_compile]
          simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
          rw [hst b p r hrp]
        rw [hat2]
        have hcomm : rs.map (fun (r, v) => v * (w * (if s.qualifies p r then (1 : Int) else 0))) =
            rs.map (fun row => w * (row.2 * (if s.qualifies p row.1 then (1 : Int) else 0))) := by
          apply List.map_congr_left
          intro rr hrr
          rcases rr with ⟨r, v⟩
          ac_rfl
        rw [hcomm]
        rw [scan_eq_sum_indicators]
        exact (sum_map_mul_left rs (fun r => r.2 * (if s.qualifies p r.1 then (1 : Int) else 0)) w).symm
      rw [hone]

theorem sound_CrossChannel_ProbeTransposition :
    TinylambOpt.ResearchGoals.Atlas.RangePlans.CrossChannel.ProbeTransposition.Goal := by
  exact probeTransposition_of_stencil shape stencil_id

end TinylambOpt.ResearchProofs.Atlas.Goal_CrossChannel_ProbeTransposition
