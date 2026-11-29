import TinylambOpt.ResearchProofs.SharedPairs.Pair_8d3c9c23cd
import TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4
import TinylambOpt.ResearchGoals.Atlas.RangePlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_a678a5c22a

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `PriceCorridor.RankSeek` — `∀ b p (rs : Rows) (lo hi : Int) (k : Nat), (∀ r ∈ rs,
  bounded b r.1 ∧ lo ≤ r.2 ∧ r.2 ≤ hi) → let scores := ((rs.filter (fun r =>
  shape.qualifies p r.1)).map Prod.snd).mergeSort k < scores.length → scores[k]? =
  some (seek (beforeScore shape b p rs) k ((hi-lo).toNat.log2+2) lo hi)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PriceCorridor_RankSeek
open TinylambOpt.ResearchProofs.SharedPairs.Sig_a678a5c22a.V1 (beforeScore_eq_count rankSeek_of_stencil)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8d3c9c23cd.V1 (corners_box_sum indexed_eq_sum_weight prefixIndex_of_weight prefixMass_box)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4.V1 (boxIn count_le_index_iff filter_nil_of_forall_not lt_two_pow_log2_succ mul_sum_if point_beq_true_iff prefixMass_append prefixMass_cons seek_eq_target stencilWeight sum_congr sum_filter_eq_sum_if sum_if_one sum_map_add sum_map_le sum_map_mul_const sum_map_mul_const' sum_map_one sum_map_snd_const sum_map_sub sum_map_zero sum_swap)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.PriceCorridor

/-! Shared finite-list and two-dimensional prefix-sum algebra. -/
























/-! Rank seeking: a logarithmic-fuel search for the first integer whose rank
    exceeds `k`.  The rank threshold lemma is proved for sorted lists, not by
    computation. -/







/-! For `PriceCorridor` the stencil is a single fixed rectangle independent of
    the bound `b`: `natAbs ≤ 3` is exactly the closed interval `[p.x-3, p.x+3]`,
    i.e. the half-open x-range `[p.x-3, p.x+4)`, and the y-band is `[p.y-2, p.y+6)`. -/

private theorem box_iff_qualifies (p v : Point) :
    boxIn (box (p.x - 3) (p.x + 4) (p.y - 2) (p.y + 6)) v = shape.qualifies p v := by
  apply Bool.eq_iff_iff.mpr
  unfold boxIn box shape
  simp only
  simp only [decide_eq_true_eq, Bool.and_eq_true]
  constructor <;> intro h <;> omega

private theorem stencil_id (b : Int) (p v : Point) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp only [shape, stencilWeight, List.map_cons, List.sum_cons, List.map_nil, List.sum_nil]
  rw [box_iff_qualifies]
  simp [box, shape]

theorem sound_PriceCorridor_RankSeek : RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ _ => stencil_id b p v) (fun _ _ => True.intro) hb hk

end TinylambOpt.ResearchProofs.Atlas.Goal_PriceCorridor_RankSeek
