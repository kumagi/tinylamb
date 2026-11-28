import TinylambOpt.ResearchProofs.SharedPairs.Pair_37eedae050
import TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
import TinylambOpt.ResearchProofs.SharedPairs.Sig_2ab5cd02f8

/-!
SQL execution can use cumulative counts or ordered measures to answer range and rank
queries under the modeled bounds.

Proved

- `RisePairs.RankCoding` — `∀ x (f : Int → Int), (∀ a ∈ x, ∀ b ∈ x, f a < f b ↔ a < b)
  → measure (x.map f) = measure x`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_RisePairs_RankCoding
open TinylambOpt.ResearchProofs.SharedPairs.Sig_2ab5cd02f8.V1 (pairs_map)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_37eedae050.V1 (countP_congr_bool countP_map_comp mem_pairs pairs_cons)

open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures
open TinylambOpt.ResearchGoals.Atlas.OrderedMeasures.RisePairs






theorem sound_RisePairs_RankCoding : RisePairs.RankCoding.Goal := by
  intro x f hf
  unfold RisePairs.measure
  rw [pairs_map]
  rw [countP_map_comp]
  apply congrArg Int.ofNat
  apply countP_congr_bool
  intro p hp
  have hmem := mem_pairs hp
  have hiff : f p.1 < f p.2 ↔ p.1 < p.2 := hf p.1 hmem.1 p.2 hmem.2
  simp [rising, hiff]

end TinylambOpt.ResearchProofs.Atlas.Goal_RisePairs_RankCoding
