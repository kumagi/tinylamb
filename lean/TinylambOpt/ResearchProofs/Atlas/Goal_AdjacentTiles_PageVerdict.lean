import TinylambOpt.ResearchProofs.SharedPairs.Pair_6c750e66a6
import TinylambOpt.ResearchGoals.Atlas.RangePlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_48bf437bd8

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `AdjacentTiles.PageVerdict` — `∀ b p g, valid g → (∀ r ∈ g.rows, bounded b r.1) →
  pageScan shape b p g = scan shape p g.rows`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AdjacentTiles_PageVerdict
open TinylambOpt.ResearchProofs.SharedPairs.Sig_48bf437bd8.V1 (pageScan_of_stencil page_mass uniform_weight)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6c750e66a6.V1 (if_one_mul inBox inBox_iff stencilWeight sum_map_add sum_map_left_mul sum_map_zero)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.AdjacentTiles









private theorem stencilWeight_mul (st : List Box) (r : Point × Int) :
    (st.map (fun q => if inBox q r.1 then q.coeff * r.2 else 0)).sum =
      (st.map (fun q => if inBox q r.1 then q.coeff else 0)).sum * r.2 := by
  induction st with
  | nil => simp
  | cons q qs ih =>
      by_cases h : inBox q r.1 = true <;> simp [h, ih, Int.add_mul] <;> omega



private theorem stencil_id (b : Int) (p v : Point) (_hv : bounded b v) :
    ((shape.stencil b p).map (fun q => if inBox q v then q.coeff else 0)).sum =
      if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, inBox]
  grind

theorem sound_AdjacentTiles_PageVerdict : AdjacentTiles.PageVerdict.Goal := by
  intro b p g hg hb
  exact pageScan_of_stencil shape b p g hg hb (fun r hr => stencil_id b p r.1 (hb r hr))

end TinylambOpt.ResearchProofs.Atlas.Goal_AdjacentTiles_PageVerdict
