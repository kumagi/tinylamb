import TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `ReversedRank.RankSeek` — `∀ b p (rs : Rows) (lo hi : Int) (k : Nat), (∀ r ∈ rs,
  bounded b r.1 ∧ lo ≤ r.2 ∧ r.2 ≤ hi) → let scores := ((rs.filter (fun r =>
  shape.qualifies p r.1)).map Prod.snd).mergeSort k < scores.length → scores[k]? =
  some (seek (beforeScore shape b p rs) k ((hi-lo).toNat.log2+2) lo hi)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_ReversedRank_RankSeek
open TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4.V1 (beforeScore_eq_count boxIn corners_box_sum count_le_index_iff filter_nil_of_forall_not indexed_eq_sum_weight lt_two_pow_log2_succ mul_sum_if prefixIndex_of_weight prefixMass_append prefixMass_box prefixMass_cons rankSeek_of_stencil seek_eq_target stencilWeight sum_congr sum_filter_eq_sum_if sum_if_one sum_map_add sum_map_le sum_map_mul_const sum_map_mul_const' sum_map_one sum_map_snd_const sum_map_sub sum_map_zero sum_swap)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.ReversedRank

/-! Shared finite-list and two-dimensional prefix-sum algebra. -/


theorem point_beq_true_iff (a b : Point) :
    (a == b) = true ↔ a.x = b.x ∧ a.y = b.y := by
  change ((a.x == b.x) && (a.y == b.y)) = true ↔ _
  simp only [Bool.and_eq_true, beq_iff_eq]






















/-! Rank seeking: a logarithmic-fuel search for the first integer whose rank
exceeds `k`.  The rank threshold lemma is proved for sorted lists, not by
computation. -/






/-! For `ReversedRank` the stencil is the upper-left quadrant above the probe
    together with the lower-right quadrant below it.  Inside the bounded
    region the first box is exactly `v.x < p.x ∧ p.y < v.y` and the second is
    exactly `p.x < v.x ∧ v.y < p.y`; the two are disjoint, so the signed
    weight is one precisely for an inverted pair. -/

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_ReversedRank_RankSeek : ReversedRank.RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hv => stencil_id b p v hv) (fun _ _ => True.intro) hb hk

end TinylambOpt.ResearchProofs.Atlas.Goal_ReversedRank_RankSeek
