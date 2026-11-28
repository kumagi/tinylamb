import TinylambOpt.ResearchProofs.SharedPairs.Pair_0b747c6982
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `TripleRise.StableExpand` — `∀ x (n : Nat), measure (x.flatMap (repeated n)) =
  (n:Int)^3*measure x`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_TripleRise_StableExpand
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0b747c6982.V1 (cart_cons cart_countP cart_countP_repeated countP_false countP_flatMap countP_flatMap_repeated countP_map_comp countP_repeated measureNat measureNat_cons measureNat_expand pairs_cons pairs_countP_append pairs_expand_countP pairs_prepend_block_countP pairs_repeated_countP prepend_block_measureNat sum_replicate_nat triples_cons zipIdx_add)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.TripleRise





















theorem sound_TripleRise_StableExpand : TripleRise.StableExpand.Goal := by
  intro x n
  unfold TripleRise.measure
  change (measureNat (x.flatMap (repeated n)) : Int) = (n : Int) ^ 3 * (measureNat x : Int)
  rw [measureNat_expand]
  rw [Int.natCast_mul, Int.natCast_pow]

end TinylambOpt.ResearchProofs.Atlas.Goal_TripleRise_StableExpand
