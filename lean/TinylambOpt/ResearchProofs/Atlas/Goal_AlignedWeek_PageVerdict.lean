import TinylambOpt.ResearchProofs.SharedPairs.Pair_6c750e66a6
import TinylambOpt.ResearchGoals.Atlas.RangePlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_48bf437bd8

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `AlignedWeek.PageVerdict` — `∀ b p g, valid g → (∀ r ∈ g.rows, bounded b r.1) →
  pageScan shape b p g = scan shape p g.rows`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AlignedWeek_PageVerdict
open TinylambOpt.ResearchProofs.SharedPairs.Sig_48bf437bd8.V1 (pageScan_of_stencil page_mass uniform_weight)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6c750e66a6.V1 (if_one_mul inBox inBox_iff stencilWeight sum_map_add sum_map_left_mul sum_map_zero)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.AlignedWeek











-- Euclidean division by a positive divisor: v / d = k exactly when v lies in
-- the half-open bucket [d*k, d*k+d).  Int.ediv_mul_add_emod supplies the
-- decomposition v = (v/d)*d + (v%d) with 0 ≤ v%d < d, so omega closes both
-- directions when d is the literal 7 or 10.
private theorem div7_eq (k v : Int) :
    v / 7 = k ↔ 7 * k ≤ v ∧ v < 7 * k + 7 := by
  have hdecomp : v / 7 * 7 + v % 7 = v := Int.ediv_mul_add_emod v 7
  have h7 : (7 : Int) ≠ 0 := by omega
  have hr0 : 0 ≤ v % 7 := Int.emod_nonneg v h7
  have hrd : v % 7 < 7 := Int.emod_lt_of_pos v (by omega)
  constructor <;> intro h <;> omega

private theorem div10_eq (k v : Int) :
    v / 10 = k ↔ 10 * k ≤ v ∧ v < 10 * k + 10 := by
  have hdecomp : v / 10 * 10 + v % 10 = v := Int.ediv_mul_add_emod v 10
  have h10 : (10 : Int) ≠ 0 := by omega
  have hr0 : 0 ≤ v % 10 := Int.emod_nonneg v h10
  have hrd : v % 10 < 10 := Int.emod_lt_of_pos v (by omega)
  constructor <;> intro h <;> omega

private theorem stencil_id (b : Int) (p v : Point) (_hv : bounded b v) :
    ((shape.stencil b p).map (fun q => if inBox q v then q.coeff else 0)).sum =
      if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, inBox]
  by_cases h7b : 7 * (p.x / 7) ≤ v.x ∧ v.x < 7 * (p.x / 7) + 7
  · by_cases h10b : 10 * (p.y / 10) ≤ v.y ∧ v.y < 10 * (p.y / 10) + 10
    · have hd7 : v.x / 7 = p.x / 7 := (div7_eq (p.x / 7) v.x).2 h7b
      have hd10 : v.y / 10 = p.y / 10 := (div10_eq (p.y / 10) v.y).2 h10b
      simp [h7b, h10b, hd7, hd10]
    · have hd10 : v.y / 10 ≠ p.y / 10 := by
        intro h
        exact h10b ((div10_eq (p.y / 10) v.y).1 h)
      simp [h7b, h10b, hd10]
  · by_cases h10b : 10 * (p.y / 10) ≤ v.y ∧ v.y < 10 * (p.y / 10) + 10
    · have hd7 : v.x / 7 ≠ p.x / 7 := by
        intro h
        exact h7b ((div7_eq (p.x / 7) v.x).1 h)
      simp [h7b, h10b, hd7]
    · have hd7 : v.x / 7 ≠ p.x / 7 := by
        intro h
        exact h7b ((div7_eq (p.x / 7) v.x).1 h)
      have hd10 : v.y / 10 ≠ p.y / 10 := by
        intro h
        exact h10b ((div10_eq (p.y / 10) v.y).1 h)
      simp [h7b, hd7, hd10]

theorem sound_AlignedWeek_PageVerdict : AlignedWeek.PageVerdict.Goal := by
  intro b p g hg hb
  exact pageScan_of_stencil shape b p g hg hb (fun r hr => stencil_id b p r.1 (hb r hr))

end TinylambOpt.ResearchProofs.Atlas.Goal_AlignedWeek_PageVerdict
