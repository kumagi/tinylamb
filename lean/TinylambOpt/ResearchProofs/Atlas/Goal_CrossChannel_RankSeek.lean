import TinylambOpt.ResearchProofs.SharedPairs.Pair_8d3c9c23cd
import TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4
import TinylambOpt.ResearchGoals.Atlas.RangePlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_a678a5c22a

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `CrossChannel.RankSeek` — `∀ b p (rs : Rows) (lo hi : Int) (k : Nat), (∀ r ∈ rs,
  bounded b r.1 ∧ lo ≤ r.2 ∧ r.2 ≤ hi) → let scores := ((rs.filter (fun r =>
  shape.qualifies p r.1)).map Prod.snd).mergeSort k < scores.length → scores[k]? =
  some (seek (beforeScore shape b p rs) k ((hi-lo).toNat.log2+2) lo hi)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_CrossChannel_RankSeek
open TinylambOpt.ResearchProofs.SharedPairs.Sig_a678a5c22a.V1 (beforeScore_eq_count rankSeek_of_stencil)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8d3c9c23cd.V1 (corners_box_sum indexed_eq_sum_weight prefixIndex_of_weight prefixMass_box)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4.V1 (boxIn count_le_index_iff filter_nil_of_forall_not lt_two_pow_log2_succ mul_sum_if prefixMass_append prefixMass_cons seek_eq_target stencilWeight sum_congr sum_filter_eq_sum_if sum_if_one sum_map_add sum_map_le sum_map_mul_const sum_map_mul_const' sum_map_one sum_map_snd_const sum_map_sub sum_map_zero sum_swap)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.CrossChannel

/-! Shared finite-list and two-dimensional prefix-sum algebra. -/


theorem point_beq_true_iff (a b : Point) :
    (a == b) = true ↔ a.x = b.x ∧ a.y = b.y := by
  change ((a.x == b.x) && (a.y == b.y)) = true ↔ _
  simp only [Bool.and_eq_true, beq_iff_eq]






















/-! Rank seeking: a logarithmic-fuel search for the first integer whose rank
exceeds `k`.  The rank threshold lemma is proved for sorted lists, not by
computation. -/






/-! For `CrossChannel` the stencil is the y-band of width 5 minus the same
band restricted to the probe's x coordinate.  Under `bounded b v` the wide
x-range covers every build row, so the signed weight is exactly the
qualification test. -/

private theorem stencil_id (b : Int) (p v : Point) (hbv : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  have hbnd : -b ≤ v.x ∧ v.x ≤ b ∧ -b ≤ v.y ∧ v.y ≤ b := by
    simpa [bounded] using hbv
  unfold stencilWeight shape
  simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
  change (if boxIn (box (-b) (b + 1) (p.y - 2) (p.y + 3)) v then (1 : Int) else 0) +
      (if boxIn (box p.x (p.x + 1) (p.y - 2) (p.y + 3) (-1)) v then (-1 : Int) else 0) =
    if (v.x != p.x && (v.y - p.y).natAbs ≤ 2) then (1 : Int) else 0
  by_cases hy : (v.y - p.y).natAbs ≤ 2
  · have hout : boxIn (box (-b) (b + 1) (p.y - 2) (p.y + 3)) v = true := by
      change decide (-b ≤ v.x ∧ v.x < b + 1 ∧ p.y - 2 ≤ v.y ∧ v.y < p.y + 3) = true
      rw [decide_eq_true_eq]
      omega
    by_cases hx : v.x = p.x
    · have hin : boxIn (box p.x (p.x + 1) (p.y - 2) (p.y + 3) (-1)) v = true := by
        change decide (p.x ≤ v.x ∧ v.x < p.x + 1 ∧ p.y - 2 ≤ v.y ∧ v.y < p.y + 3) = true
        rw [decide_eq_true_eq]
        omega
      have hq : (v.x != p.x && (v.y - p.y).natAbs ≤ 2) = false := by
        simp [hx]
      simp [hout, hin, hq]
    · have hin : boxIn (box p.x (p.x + 1) (p.y - 2) (p.y + 3) (-1)) v = false := by
        apply Bool.eq_false_of_ne_true
        intro ht
        change decide (p.x ≤ v.x ∧ v.x < p.x + 1 ∧ p.y - 2 ≤ v.y ∧ v.y < p.y + 3) = true at ht
        rw [decide_eq_true_eq] at ht
        omega
      have hq : (v.x != p.x && (v.y - p.y).natAbs ≤ 2) = true := by
        simp [hx, hy, beq_iff_eq]
      simp [hout, hin, hq]
  · have hout : boxIn (box (-b) (b + 1) (p.y - 2) (p.y + 3)) v = false := by
      apply Bool.eq_false_of_ne_true
      intro ht
      change decide (-b ≤ v.x ∧ v.x < b + 1 ∧ p.y - 2 ≤ v.y ∧ v.y < p.y + 3) = true at ht
      rw [decide_eq_true_eq] at ht
      omega
    have hin : boxIn (box p.x (p.x + 1) (p.y - 2) (p.y + 3) (-1)) v = false := by
      apply Bool.eq_false_of_ne_true
      intro ht
      change decide (p.x ≤ v.x ∧ v.x < p.x + 1 ∧ p.y - 2 ≤ v.y ∧ v.y < p.y + 3) = true at ht
      rw [decide_eq_true_eq] at ht
      omega
    have hq : (v.x != p.x && (v.y - p.y).natAbs ≤ 2) = false := by
      simp [hy]
    simp [hout, hin, hq]

theorem sound_CrossChannel_RankSeek : CrossChannel.RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ hbv => stencil_id b p v hbv) (fun _ _ => True.intro) hb hk

end TinylambOpt.ResearchProofs.Atlas.Goal_CrossChannel_RankSeek
