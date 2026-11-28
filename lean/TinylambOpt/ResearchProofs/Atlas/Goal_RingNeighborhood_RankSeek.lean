import TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `RingNeighborhood.RankSeek` — `∀ b p (rs : Rows) (lo hi : Int) (k : Nat), (∀ r ∈ rs,
  bounded b r.1 ∧ lo ≤ r.2 ∧ r.2 ≤ hi) → let scores := ((rs.filter (fun r =>
  shape.qualifies p r.1)).map Prod.snd).mergeSort k < scores.length → scores[k]? =
  some (seek (beforeScore shape b p rs) k ((hi-lo).toNat.log2+2) lo hi)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_RingNeighborhood_RankSeek
open TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4.V1 (beforeScore_eq_count boxIn corners_box_sum count_le_index_iff filter_nil_of_forall_not indexed_eq_sum_weight lt_two_pow_log2_succ mul_sum_if prefixIndex_of_weight prefixMass_append prefixMass_box prefixMass_cons rankSeek_of_stencil seek_eq_target stencilWeight sum_congr sum_filter_eq_sum_if sum_if_one sum_map_add sum_map_le sum_map_mul_const sum_map_mul_const' sum_map_one sum_map_snd_const sum_map_sub sum_map_zero sum_swap)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.RingNeighborhood

/-! Shared finite-list and two-dimensional prefix-sum algebra. -/


theorem point_beq_true_iff (a b : Point) :
    (a == b) = true ↔ a.x = b.x ∧ a.y = b.y := by
  change ((a.x == b.x) && (a.y == b.y)) = true ↔ _
  simp only [Bool.and_eq_true, beq_iff_eq]






















/-! Rank seeking: a logarithmic-fuel search for the first integer whose rank
exceeds `k`.  The rank threshold lemma is proved for sorted lists, not by
computation. -/






/-! For `RingNeighborhood` the stencil is the Chebyshev-5 square with the
    Chebyshev-1 square subtracted.  Each box membership test is equivalent to
    a bound on the two `natAbs` coordinate distances, so the signed stencil
    weight is one exactly when the Chebyshev distance lies in `(1, 5]`. -/

private theorem outer_if (p v : Point) :
    (if boxIn (box (p.x-5) (p.x+6) (p.y-5) (p.y+6)) v then (1:Int) else 0) =
      (if (v.x - p.x).natAbs ≤ 5 ∧ (v.y - p.y).natAbs ≤ 5 then 1 else 0) := by
  by_cases h : (v.x - p.x).natAbs ≤ 5 ∧ (v.y - p.y).natAbs ≤ 5
  · have hb : boxIn (box (p.x-5) (p.x+6) (p.y-5) (p.y+6)) v = true := by
      change decide (p.x - 5 ≤ v.x ∧ v.x < p.x + 6 ∧ p.y - 5 ≤ v.y ∧ v.y < p.y + 6) = true
      rw [decide_eq_true_eq]
      omega
    simp [h, hb]
  · have hb : boxIn (box (p.x-5) (p.x+6) (p.y-5) (p.y+6)) v = false := by
      apply Bool.eq_false_of_ne_true
      intro ht
      apply h
      change decide (p.x - 5 ≤ v.x ∧ v.x < p.x + 6 ∧ p.y - 5 ≤ v.y ∧ v.y < p.y + 6) = true at ht
      rw [decide_eq_true_eq] at ht
      omega
    simp [h, hb]

private theorem inner_if (p v : Point) :
    (if boxIn (box (p.x-1) (p.x+2) (p.y-1) (p.y+2) (-1)) v then (-1:Int) else 0) =
      (if (v.x - p.x).natAbs ≤ 1 ∧ (v.y - p.y).natAbs ≤ 1 then -1 else 0) := by
  by_cases h : (v.x - p.x).natAbs ≤ 1 ∧ (v.y - p.y).natAbs ≤ 1
  · have hb : boxIn (box (p.x-1) (p.x+2) (p.y-1) (p.y+2) (-1)) v = true := by
      change decide (p.x - 1 ≤ v.x ∧ v.x < p.x + 2 ∧ p.y - 1 ≤ v.y ∧ v.y < p.y + 2) = true
      rw [decide_eq_true_eq]
      omega
    simp [h, hb]
  · have hb : boxIn (box (p.x-1) (p.x+2) (p.y-1) (p.y+2) (-1)) v = false := by
      apply Bool.eq_false_of_ne_true
      intro ht
      apply h
      change decide (p.x - 1 ≤ v.x ∧ v.x < p.x + 2 ∧ p.y - 1 ≤ v.y ∧ v.y < p.y + 2) = true at ht
      rw [decide_eq_true_eq] at ht
      omega
    simp [h, hb]

private theorem stencil_id (b : Int) (p v : Point) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  unfold stencilWeight shape
  simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
  change ((if boxIn (box (p.x-5) (p.x+6) (p.y-5) (p.y+6)) v then (1:Int) else 0) +
      (if boxIn (box (p.x-1) (p.x+2) (p.y-1) (p.y+2) (-1)) v then (-1:Int) else 0)) =
    if (1 < max (v.x - p.x).natAbs (v.y - p.y).natAbs &&
        max (v.x - p.x).natAbs (v.y - p.y).natAbs ≤ 5) then 1 else 0
  rw [outer_if, inner_if]
  by_cases hout : (v.x - p.x).natAbs ≤ 5 ∧ (v.y - p.y).natAbs ≤ 5
  · by_cases hin : (v.x - p.x).natAbs ≤ 1 ∧ (v.y - p.y).natAbs ≤ 1
    · have hq : (1 < max (v.x - p.x).natAbs (v.y - p.y).natAbs &&
          max (v.x - p.x).natAbs (v.y - p.y).natAbs ≤ 5) = false := by
        simp
        omega
      simp [hout, hin, hq]
    · have hq : (1 < max (v.x - p.x).natAbs (v.y - p.y).natAbs &&
          max (v.x - p.x).natAbs (v.y - p.y).natAbs ≤ 5) = true := by
        simp
        omega
      simp [hout, hin, hq]
  · have hin : ¬ ((v.x - p.x).natAbs ≤ 1 ∧ (v.y - p.y).natAbs ≤ 1) := by omega
    have hq : (1 < max (v.x - p.x).natAbs (v.y - p.y).natAbs &&
          max (v.x - p.x).natAbs (v.y - p.y).natAbs ≤ 5) = false := by
      simp
      omega
    simp [hout, hin, hq]

theorem sound_RingNeighborhood_RankSeek : RingNeighborhood.RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ _ => stencil_id b p v) (fun _ _ => True.intro) hb hk

end TinylambOpt.ResearchProofs.Atlas.Goal_RingNeighborhood_RankSeek
