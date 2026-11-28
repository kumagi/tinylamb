import TinylambOpt.ResearchProofs.SharedPairs.Pair_45c1508310
import TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `Drawdown.QuoteFlip` — `∀ x, measure (scaled (-1) x) = measure x.reverse`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_Drawdown_QuoteFlip
open TinylambOpt.ResearchProofs.SharedPairs.Pair_45c1508310.V1 (rowsOf)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6f34b9202d.V1 (cart_cons cart_singleton flatMap_map le_max0_of_mem max0_cons max0_le max0_nonneg max0_perm pairs_append_perm pairs_cons pairs_map pairs_nil pairs_reverse_perm pairs_singleton zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.Drawdown

/-! ### Exhaustive sanity check on small inputs -/


#eval (rowsOf 4 [-3, -2, -1, 0, 1, 2, 3]).all (fun x =>
  Drawdown.measure (scaled (-1) x) == Drawdown.measure x.reverse)

/-! ### List algebra: pairs, cart, max0 -/
















/-! ### Main theorem -/

theorem sound_Drawdown_QuoteFlip : Drawdown.QuoteFlip.Goal := by
  intro x
  unfold Drawdown.measure scaled
  rw [pairs_map]
  have hneg : ((pairs x).map (fun p : Int × Int => ((-1 : Int) * p.1, (-1 : Int) * p.2))).map
        (fun p : Int × Int => p.1 - p.2) = (pairs x).map (fun p : Int × Int => p.2 - p.1) := by
    rw [List.map_map]
    apply List.map_congr_left
    intro p hp
    rcases p with ⟨u, v⟩
    simp
    omega
  rw [hneg]
  have hp := (pairs_reverse_perm x).map (fun p : Int × Int => p.1 - p.2)
  have hm := max0_perm hp
  rw [hm]
  rw [show ((pairs x).map (fun p : Int × Int => (p.2, p.1))).map
        (fun p : Int × Int => p.1 - p.2) =
      (pairs x).map (fun p : Int × Int => p.2 - p.1) by
        rw [List.map_map]
        apply List.map_congr_left
        intro p hp
        rcases p with ⟨u, v⟩
        simp]

end TinylambOpt.ResearchProofs.Atlas.Goal_Drawdown_QuoteFlip
