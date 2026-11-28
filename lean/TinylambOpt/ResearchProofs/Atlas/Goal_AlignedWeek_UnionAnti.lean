import TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `AlignedWeek.UnionAnti` — `∀ b (ps : List Point) (rs : Rows), (∀ r ∈ rs, bounded b
  r.1) → let es := compile shape b (ps.map (fun p => (p,1))) rs.filter (fun r =>
  !covered shape ps r.1) = rs.filter (fun r => atPoint es r.1 == 0)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AlignedWeek_UnionAnti
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4fe75b8397.V1 (atPoint_append atPoint_events boxIn prefixMass_append prefixMass_cons sum_indicator_any_zero sum_indicator_nonneg)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.AlignedWeek

/-! The AlignedWeek stencil is exactly one half-open rectangle: the bucket
`[7*(p.x/7), 7*(p.x/7)+7) × [10*(p.y/10), 10*(p.y/10)+10)`.  For Euclidean
division by a positive divisor this bucket is precisely the set of points
qualifying with `p` (including negative coordinates).  Thus the compiled
signed corner events count the covering probes at every row, and the count is
zero exactly when `covered` is false. -/


private theorem bucket7 (a v : Int) :
    (7 * (a / 7) ≤ v ∧ v < 7 * (a / 7) + 7) ↔ v / 7 = a / 7 := by
  constructor
  · intro h
    have hvl : v / 7 * 7 ≤ v := Int.ediv_mul_le v (by omega)
    have hvu : v < v / 7 * 7 + 7 := by
      have hmod_nonneg : 0 ≤ v % 7 := Int.emod_nonneg v (by omega)
      have hmod_lt : v % 7 < 7 := Int.emod_lt_of_pos v (by omega)
      have hdecomp := Int.ediv_mul_add_emod v 7
      omega
    by_cases hlt : v / 7 < a / 7
    · omega
    · by_cases hgt : a / 7 < v / 7
      · omega
      · omega
  · intro h
    have hvl : v / 7 * 7 ≤ v := Int.ediv_mul_le v (by omega)
    have hvu : v < v / 7 * 7 + 7 := by
      have hmod_nonneg : 0 ≤ v % 7 := Int.emod_nonneg v (by omega)
      have hmod_lt : v % 7 < 7 := Int.emod_lt_of_pos v (by omega)
      have hdecomp := Int.ediv_mul_add_emod v 7
      omega
    rw [h] at hvl hvu
    constructor <;> omega

private theorem bucket10 (a v : Int) :
    (10 * (a / 10) ≤ v ∧ v < 10 * (a / 10) + 10) ↔ v / 10 = a / 10 := by
  constructor
  · intro h
    have hvl : v / 10 * 10 ≤ v := Int.ediv_mul_le v (by omega)
    have hvu : v < v / 10 * 10 + 10 := by
      have hmod_nonneg : 0 ≤ v % 10 := Int.emod_nonneg v (by omega)
      have hmod_lt : v % 10 < 10 := Int.emod_lt_of_pos v (by omega)
      have hdecomp := Int.ediv_mul_add_emod v 10
      omega
    by_cases hlt : v / 10 < a / 10
    · omega
    · by_cases hgt : a / 10 < v / 10
      · omega
      · omega
  · intro h
    have hvl : v / 10 * 10 ≤ v := Int.ediv_mul_le v (by omega)
    have hvu : v < v / 10 * 10 + 10 := by
      have hmod_nonneg : 0 ≤ v % 10 := Int.emod_nonneg v (by omega)
      have hmod_lt : v % 10 < 10 := Int.emod_lt_of_pos v (by omega)
      have hdecomp := Int.ediv_mul_add_emod v 10
      omega
    rw [h] at hvl hvu
    constructor <;> omega





private theorem box_iff_qualifies (p v : Point) :
    boxIn (box (7 * (p.x / 7)) (7 * (p.x / 7) + 7)
      (10 * (p.y / 10)) (10 * (p.y / 10) + 10)) v = shape.qualifies p v := by
  unfold boxIn box shape
  apply Bool.eq_iff_iff.mpr
  simp only [decide_eq_true_eq, Bool.and_eq_true, beq_iff_eq]
  constructor
  · intro h
    constructor
    · exact (bucket7 p.x v.x).mp ⟨h.1, h.2.1⟩
    · exact (bucket10 p.y v.y).mp ⟨h.2.2.1, h.2.2.2⟩
  · intro h
    have hx := (bucket7 p.x v.x).mpr h.1
    have hy := (bucket10 p.y v.y).mpr h.2
    exact ⟨hx.1, hx.2, hy.1, hy.2⟩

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
          events (box (7 * (p.x / 7)) (7 * (p.x / 7) + 7)
            (10 * (p.y / 10)) (10 * (p.y / 10) + 10)) 1 := by
        simp [shape]
      rw [hsingle, atPoint_events, box_iff_qualifies]
      simp [box]



theorem sound_AlignedWeek_UnionAnti : UnionAnti.Goal := by
  intro b ps rs hb
  dsimp only
  apply List.filter_congr
  intro r hr
  rw [atPoint_compile_units b ps r.1]
  rw [sum_indicator_any_zero]
  rfl

end TinylambOpt.ResearchProofs.Atlas.Goal_AlignedWeek_UnionAnti
