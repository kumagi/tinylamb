import TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `EitherEndpointInside.RankSeek` — `∀ b p (rs : Rows) (lo hi : Int) (k : Nat), (∀ r ∈
  rs, bounded b r.1 ∧ lo ≤ r.2 ∧ r.2 ≤ hi) → let scores := ((rs.filter (fun r =>
  shape.qualifies p r.1)).map Prod.snd).mergeSort k < scores.length → scores[k]? =
  some (seek (beforeScore shape b p rs) k ((hi-lo).toNat.log2+2) lo hi)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_EitherEndpointInside_RankSeek
open TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4.V1 (beforeScore_eq_count boxIn corners_box_sum count_le_index_iff filter_nil_of_forall_not indexed_eq_sum_weight lt_two_pow_log2_succ mul_sum_if point_beq_true_iff prefixIndex_of_weight prefixMass_append prefixMass_box prefixMass_cons rankSeek_of_stencil seek_eq_target stencilWeight sum_congr sum_filter_eq_sum_if sum_if_one sum_map_add sum_map_le sum_map_mul_const sum_map_mul_const' sum_map_one sum_map_snd_const sum_map_sub sum_map_zero sum_swap)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.EitherEndpointInside

/-! Shared finite-list and two-dimensional prefix-sum algebra. -/
























/-! Rank seeking: a logarithmic-fuel search for the first integer whose rank
exceeds `k`.  The rank threshold lemma is proved for sorted lists, not by
computation. -/






/-! Exhaustive sanity check over a small finite grid: points in [-2,2]^2,
    b = 2, row sets of size 0/1/2, lo/hi in {-3,-1,0,1,3}, k in 0..3. -/

private def smallPoints : List Point :=
  (List.range 5).flatMap (fun i =>
    (List.range 5).map (fun j => (⟨Int.ofNat i - 2, Int.ofNat j - 2⟩ : Point)))

private def smallRows : List Rows :=
  [[]] ++
  smallPoints.map (fun p => [(p, (1 : Int))]) ++
  (smallPoints.take 5).flatMap (fun p =>
    (smallPoints.take 5).map (fun q => [(p, (1 : Int)), (q, (-2 : Int))]))

private def inBounds (b : Int) (v : Point) : Bool :=
  decide (-b ≤ v.x) && decide (v.x ≤ b) && decide (-b ≤ v.y) && decide (v.y ≤ b)

private def checkRankCase (b : Int) (p : Point) (rs : Rows) (lo hi : Int) (k : Nat) : Bool :=
  if rs.all (fun r => inBounds b r.1 && decide (lo ≤ r.2) && decide (r.2 ≤ hi)) then
    let scores := ((rs.filter (fun r => shape.qualifies p r.1)).map Prod.snd).mergeSort
    if hk : k < scores.length then
      scores[k]? == some (seek (beforeScore shape b p rs) k ((hi - lo).toNat.log2 + 2) lo hi)
    else true
  else true

#guard
  smallPoints.all (fun p =>
    smallRows.all (fun rs =>
      ([-3, -1, 0, 1, 3] : List Int).all (fun lo =>
        ([-3, -1, 0, 1, 3] : List Int).all (fun hi =>
          (List.range 4).all (fun k => checkRankCase 2 p rs lo hi k)))))

/-- The stencil is a vertical strip, a horizontal strip, and their intersection
    with coefficient -1.  Under `bounded b v` the two strips restrict exactly
    the x / y coordinates to the probe interval. -/
private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp [shape, box, boxIn, stencilWeight, bounded] at hv ⊢
  omega

theorem sound_EitherEndpointInside_RankSeek : EitherEndpointInside.RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun v => bounded b v)
    (fun v hv _ => stencil_id b p v hv) (fun r hr => (hb r hr).1) hb hk

end TinylambOpt.ResearchProofs.Atlas.Goal_EitherEndpointInside_RankSeek
