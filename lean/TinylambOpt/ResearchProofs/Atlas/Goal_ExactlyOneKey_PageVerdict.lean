import TinylambOpt.ResearchProofs.SharedPairs.Pair_ebbed03147
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `ExactlyOneKey.PageVerdict` — `∀ b p g, valid g → (∀ r ∈ g.rows, bounded b r.1) →
  pageScan shape b p g = scan shape p g.rows`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ExactlyOneKey_PageVerdict
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ebbed03147.V1 (inBox mapM_uniform_coeff mul_sum_map_snd stencilWeight sum_filter_eq_sum_if uniform_coeff_eq)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.ExactlyOneKey





private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, stencilWeight, inBox, bounded] at hv ⊢
  by_cases hx : v.x = p.x <;> by_cases hy : v.y = p.y
  all_goals
    have hxb : (v.x == p.x) = decide (v.x = p.x) := by rfl
    have hyb : (v.y == p.y) = decide (v.y = p.y) := by rfl
    simp only [hxb, hyb, hx, hy, ite_true]
    repeat' split <;> simp_all <;> omega



theorem sound_ExactlyOneKey_PageVerdict : ExactlyOneKey.PageVerdict.Goal := by
  intro b p g hv hb
  unfold pageScan
  cases hM : (ExactlyOneKey.shape.stencil b p).mapM (uniform g) with
  | none => rfl
  | some ws =>
      have hws : ∀ r ∈ g.rows, ws.sum = stencilWeight shape b p r.1 := by
        intro r hr
        rcases hv r hr with ⟨hlx, hux, hly, huy⟩
        exact mapM_uniform_coeff (ExactlyOneKey.shape.stencil b p) g r.1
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

end TinylambOpt.ResearchProofs.Atlas.Goal_ExactlyOneKey_PageVerdict
