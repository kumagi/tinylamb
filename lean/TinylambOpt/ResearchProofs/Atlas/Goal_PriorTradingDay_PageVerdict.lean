import TinylambOpt.ResearchProofs.SharedPairs.Pair_4de4056453
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `PriorTradingDay.PageVerdict` — `∀ b p g, valid g → (∀ r ∈ g.rows, bounded b r.1) →
  pageScan shape b p g = scan shape p g.rows`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PriorTradingDay_PageVerdict
open TinylambOpt.ResearchProofs.SharedPairs.Pair_4de4056453.V1 (cornerMass cornerMass_box corner_add corners_box_sum filter_nil_of_forall_not if_one_mul inBox mapM_uniform_sum mul_sum_if pageScan_of_weight pageVerdict_of_stencil prefixMass_box prefixMass_box_cons prefixMass_cons stencilWeight stencilWeight_mul stencil_id sum_filter_eq_sum_if sum_map_add sum_map_mul_const sum_map_mul_left sum_map_zero sum_swap uniform_correct)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.PriorTradingDay

/-! ### Small-input sanity check (the goal is true) -/

private def grid (n : Nat) : List Int :=
  (List.range (2*n+1)).map (fun i : Nat => (i : Int) - (n : Int))

private def smallRows : List (Point × Int) :=
  (grid 1).flatMap (fun x => (grid 1).flatMap (fun y =>
    [-1, 0, 1].map (fun w => (⟨x, y⟩, w))))

private def pagesAt (lx ly ux uy : Int) : List Page :=
  let rs := smallRows.filter (fun r => lx ≤ r.1.x ∧ r.1.x ≤ ux ∧ ly ≤ r.1.y ∧ r.1.y ≤ uy)
  let singles : List Rows := rs.map (fun r => [r])
  let pairs : List Rows := rs.flatMap (fun r => rs.map (fun s => [r, s]))
  let choices : List Rows := ([] : Rows) :: (singles ++ pairs)
  choices.map (fun rows => ⟨⟨lx, ly⟩, ⟨ux, uy⟩, rows⟩)

private def smallPages : List Page :=
  (grid 1).flatMap (fun lx => (grid 1).flatMap (fun ly =>
    (grid 1).flatMap (fun ux => (grid 1).flatMap (fun uy =>
      pagesAt lx ly ux uy))))

private def brute (b : Int) (p : Point) (g : Page) : Bool :=
  let prem := g.rows.all (fun r => decide (g.lower.x ≤ r.1.x ∧ r.1.x ≤ g.upper.x ∧
      g.lower.y ≤ r.1.y ∧ r.1.y ≤ g.upper.y)) &&
    g.rows.all (fun r => decide (-b ≤ r.1.x ∧ r.1.x ≤ b ∧ -b ≤ r.1.y ∧ r.1.y ≤ b))
  !prem || (pageScan shape b p g == scan shape p g.rows)

#eval ([-1, 0, 1, 2].all (fun b => (grid 3).all (fun px => (grid 3).all (fun py =>
  smallPages.all (brute b ⟨px, py⟩)))))

/-! ### Shared rectangle and list algebra -/


















/-! ### Page verdicts -/







/-! ### The PriorTradingDay stencil is the exact indicator -/


theorem sound_PriorTradingDay_PageVerdict : PriorTradingDay.PageVerdict.Goal := by
  exact pageVerdict_of_stencil shape stencil_id

end TinylambOpt.ResearchProofs.Atlas.Goal_PriorTradingDay_PageVerdict
