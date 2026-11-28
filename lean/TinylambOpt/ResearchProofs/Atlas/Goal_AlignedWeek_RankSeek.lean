import TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `AlignedWeek.RankSeek` — `∀ b p (rs : Rows) (lo hi : Int) (k : Nat), (∀ r ∈ rs,
  bounded b r.1 ∧ lo ≤ r.2 ∧ r.2 ≤ hi) → let scores := ((rs.filter (fun r =>
  shape.qualifies p r.1)).map Prod.snd).mergeSort k < scores.length → scores[k]? =
  some (seek (beforeScore shape b p rs) k ((hi-lo).toNat.log2+2) lo hi)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AlignedWeek_RankSeek
open TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4.V1 (beforeScore_eq_count boxIn corners_box_sum count_le_index_iff filter_nil_of_forall_not indexed_eq_sum_weight lt_two_pow_log2_succ mul_sum_if point_beq_true_iff prefixIndex_of_weight prefixMass_append prefixMass_box prefixMass_cons rankSeek_of_stencil seek_eq_target stencilWeight sum_congr sum_filter_eq_sum_if sum_if_one sum_map_add sum_map_le sum_map_mul_const sum_map_mul_const' sum_map_one sum_map_snd_const sum_map_sub sum_map_zero sum_swap)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.AlignedWeek

/-! Shared finite-list and two-dimensional prefix-sum algebra. -/
























/-! Rank seeking: a logarithmic-fuel search for the first integer whose rank
exceeds `k`.  The rank threshold lemma is proved for sorted lists, not by
computation. -/






/-! For `AlignedWeek` the stencil is one half-open bucket rectangle
`[7*(p.x/7), 7*(p.x/7)+7) × [10*(p.y/10), 10*(p.y/10)+10)`.  Integer floor
division puts a coordinate in exactly its bucket, even for negative days and
prices, so no bound on `b` is needed for the stencil identity. -/

private theorem bucket_x (a c : Int) :
    (7 * (c / 7) ≤ a ∧ a < 7 * (c / 7) + 7) ↔ a / 7 = c / 7 := by
  omega

private theorem bucket_y (a c : Int) :
    (10 * (c / 10) ≤ a ∧ a < 10 * (c / 10) + 10) ↔ a / 10 = c / 10 := by
  omega

private theorem stencil_id (b : Int) (p v : Point) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  unfold stencilWeight shape boxIn box
  simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
  simp only [decide_eq_true_eq]
  by_cases hx : v.x / 7 = p.x / 7 <;> by_cases hy : v.y / 10 = p.y / 10 <;>
    simp [hx, hy, beq_iff_eq, bucket_x, bucket_y]

theorem sound_AlignedWeek_RankSeek : AlignedWeek.RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ _ => stencil_id b p v) (fun _ _ => True.intro) hb hk

end TinylambOpt.ResearchProofs.Atlas.Goal_AlignedWeek_RankSeek
