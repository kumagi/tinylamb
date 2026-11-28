import TinylambOpt.ResearchProofs.SharedPairs.Pair_f11161a57e
import TinylambOpt.ResearchProofs.SharedPairs.Pair_6a4a4f9a73
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `AdjacentTiles.PrefixIndex` — `∀ b p rs, (∀ r ∈ rs, bounded b r.1) → indexed shape b
  p (prefixMass rs) = scan shape p rs`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AdjacentTiles_PrefixIndex
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f11161a57e.V1 (natAbs_eq_one_iff natAbs_eq_zero_iff qual_iff)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6a4a4f9a73.V1 (cornerMass cornerMass_box corners_cons inBox indexed_cons prefixIndex_of_weight prefixMass_cons scan_cons stencilWeight sum_map_zero)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.AdjacentTiles














private theorem stencil_id (p v : Point) :
    stencilWeight shape 0 p v = if shape.qualifies p v then (1 : Int) else 0 := by
  by_cases hq : shape.qualifies p v = true
  · rcases (qual_iff p v).mp hq with h | h | h | h
    · rcases h with ⟨hx, hy⟩
      simp [stencilWeight, shape, box, inBox, hx, hy] <;> omega
    · rcases h with ⟨hx, hy⟩
      simp [stencilWeight, shape, box, inBox, hx, hy] <;> omega
    · rcases h with ⟨hx, hy⟩
      simp [stencilWeight, shape, box, inBox, hx, hy] <;> omega
    · rcases h with ⟨hx, hy⟩
      simp [stencilWeight, shape, box, inBox, hx, hy] <;> omega
  · have hn1 : ¬ (v.x = p.x - 1 ∧ v.y = p.y) := by
      intro h
      exact hq ((qual_iff p v).mpr (Or.inl h))
    have hn2 : ¬ (v.x = p.x + 1 ∧ v.y = p.y) := by
      intro h
      exact hq ((qual_iff p v).mpr (Or.inr (Or.inl h)))
    have hn3 : ¬ (v.x = p.x ∧ v.y = p.y - 1) := by
      intro h
      exact hq ((qual_iff p v).mpr (Or.inr (Or.inr (Or.inl h))))
    have hn4 : ¬ (v.x = p.x ∧ v.y = p.y + 1) := by
      intro h
      exact hq ((qual_iff p v).mpr (Or.inr (Or.inr (Or.inr h))))
    simp [stencilWeight, shape, box, inBox] <;> omega

theorem sound_AdjacentTiles_PrefixIndex : PrefixIndex.Goal := by
  intro b p rs hb
  exact prefixIndex_of_weight shape b p rs (fun r hr => stencil_id p r.1)

end TinylambOpt.ResearchProofs.Atlas.Goal_AdjacentTiles_PrefixIndex
