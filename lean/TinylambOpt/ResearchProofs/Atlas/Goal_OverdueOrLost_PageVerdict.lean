import TinylambOpt.ResearchProofs.SharedPairs.Pair_ebbed03147
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `OverdueOrLost.PageVerdict` — `∀ b p g, valid g → (∀ r ∈ g.rows, bounded b r.1) →
  pageScan shape b p g = scan shape p g.rows`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_OverdueOrLost_PageVerdict
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ebbed03147.V1 (inBox mapM_uniform_coeff mul_sum_map_snd stencilWeight sum_filter_eq_sum_if uniform_coeff_eq)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.OverdueOrLost





/-- The first cell covers bounded rows strictly left of `p` in x and strictly
    above `p` in y; the second is the lattice cell `(p.x, 0)`. They are
    disjoint and their weights add up to the exception predicate. -/
private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, inBox, stencilWeight, bounded] at hv ⊢
  grind



theorem sound_OverdueOrLost_PageVerdict : OverdueOrLost.PageVerdict.Goal := by
  intro b p g hv hb
  unfold pageScan
  cases hM : (OverdueOrLost.shape.stencil b p).mapM (uniform g) with
  | none => rfl
  | some ws =>
      have hws : ∀ r ∈ g.rows, ws.sum = stencilWeight shape b p r.1 := by
        intro r hr
        rcases hv r hr with ⟨hlx, hux, hly, huy⟩
        exact mapM_uniform_coeff (shape.stencil b p) g r.1
          ⟨hlx, hux, hly, huy⟩ ws hM
      unfold scan
      rw [sum_filter_eq_sum_if]
      have hmap : g.rows.map (fun r => if shape.qualifies p r.1 then r.2 else 0) =
          g.rows.map (fun r => ws.sum * r.2) := by
        apply List.map_congr_left
        intro r hr
        have hq := stencil_id b p r.1 (hb r hr)
        have hw := hws r hr
        by_cases hqual : shape.qualifies p r.1 = true
        · simp [hqual] at hq ⊢
          rw [hw, hq]
          simp
        · simp [hqual] at hq ⊢
          rw [hw, hq]
          simp
      rw [hmap]
      exact (mul_sum_map_snd g.rows ws.sum).symm

end TinylambOpt.ResearchProofs.Atlas.Goal_OverdueOrLost_PageVerdict
