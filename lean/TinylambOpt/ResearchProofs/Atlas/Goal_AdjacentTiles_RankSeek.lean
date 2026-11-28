import TinylambOpt.ResearchProofs.SharedPairs.Pair_f11161a57e
import TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `AdjacentTiles.RankSeek` — `∀ b p (rs : Rows) (lo hi : Int) (k : Nat), (∀ r ∈ rs,
  bounded b r.1 ∧ lo ≤ r.2 ∧ r.2 ≤ hi) → let scores := ((rs.filter (fun r =>
  shape.qualifies p r.1)).map Prod.snd).mergeSort k < scores.length → scores[k]? =
  some (seek (beforeScore shape b p rs) k ((hi-lo).toNat.log2+2) lo hi)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_AdjacentTiles_RankSeek
open TinylambOpt.ResearchProofs.SharedPairs.Pair_f11161a57e.V1 (natAbs_eq_one_iff natAbs_eq_zero_iff qual_iff)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4.V1 (beforeScore_eq_count boxIn corners_box_sum count_le_index_iff filter_nil_of_forall_not indexed_eq_sum_weight lt_two_pow_log2_succ mul_sum_if prefixIndex_of_weight prefixMass_append prefixMass_box prefixMass_cons rankSeek_of_stencil seek_eq_target stencilWeight sum_congr sum_filter_eq_sum_if sum_if_one sum_map_add sum_map_le sum_map_mul_const sum_map_mul_const' sum_map_one sum_map_snd_const sum_map_sub sum_map_zero sum_swap)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.AdjacentTiles

/-! Shared finite-list and two-dimensional prefix-sum algebra. -/


theorem point_beq_true_iff (a b : Point) :
    (a == b) = true ↔ a.x = b.x ∧ a.y = b.y := by
  change ((a.x == b.x) && (a.y == b.y)) = true ↔ _
  simp only [Bool.and_eq_true, beq_iff_eq]






















/-! Rank seeking: a logarithmic-fuel search for the first integer whose rank
exceeds `k`.  The rank threshold lemma is proved for sorted lists, not by
computation. -/






/-! For `AdjacentTiles` the stencil is four pairwise disjoint unit boxes, one
for each Manhattan-neighbour cell of the probe. -/

private theorem boxIn_unit (a b c d : Int) (v : Point) :
    boxIn (box a b c d) v = true ↔ a ≤ v.x ∧ v.x < b ∧ c ≤ v.y ∧ v.y < d := by
  change decide (a ≤ v.x ∧ v.x < b ∧ c ≤ v.y ∧ v.y < d) = true ↔ _
  rw [decide_eq_true_eq]

private theorem left_iff (p v : Point) :
    boxIn (box (p.x - 1) p.x p.y (p.y + 1)) v = true ↔
      v.x = p.x - 1 ∧ v.y = p.y := by
  rw [boxIn_unit]
  constructor <;> intro h <;> omega

private theorem right_iff (p v : Point) :
    boxIn (box (p.x + 1) (p.x + 2) p.y (p.y + 1)) v = true ↔
      v.x = p.x + 1 ∧ v.y = p.y := by
  rw [boxIn_unit]
  constructor <;> intro h <;> omega

private theorem down_iff (p v : Point) :
    boxIn (box p.x (p.x + 1) (p.y - 1) p.y) v = true ↔
      v.x = p.x ∧ v.y = p.y - 1 := by
  rw [boxIn_unit]
  constructor <;> intro h <;> omega

private theorem up_iff (p v : Point) :
    boxIn (box p.x (p.x + 1) (p.y + 1) (p.y + 2)) v = true ↔
      v.x = p.x ∧ v.y = p.y + 1 := by
  rw [boxIn_unit]
  constructor <;> intro h <;> omega




private theorem stencil_id (b : Int) (p v : Point) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  unfold stencilWeight shape
  simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
  change ((if boxIn (box (p.x - 1) p.x p.y (p.y + 1)) v then (1 : Int) else 0) +
      ((if boxIn (box (p.x + 1) (p.x + 2) p.y (p.y + 1)) v then (1 : Int) else 0) +
      ((if boxIn (box p.x (p.x + 1) (p.y - 1) p.y) v then (1 : Int) else 0) +
       (if boxIn (box p.x (p.x + 1) (p.y + 1) (p.y + 2)) v then (1 : Int) else 0)))) =
    if shape.qualifies p v then (1 : Int) else 0
  simp only [left_iff p v, right_iff p v, down_iff p v, up_iff p v]
  by_cases hL : v.x = p.x - 1 ∧ v.y = p.y
  · have hR : ¬ (v.x = p.x + 1 ∧ v.y = p.y) := by omega
    have hD : ¬ (v.x = p.x ∧ v.y = p.y - 1) := by omega
    have hU : ¬ (v.x = p.x ∧ v.y = p.y + 1) := by omega
    have hq : shape.qualifies p v = true := (qual_iff p v).mpr (Or.inl hL)
    simp [hL, hR, hD, hU, hq] <;> omega
  · by_cases hR : v.x = p.x + 1 ∧ v.y = p.y
    · have hD : ¬ (v.x = p.x ∧ v.y = p.y - 1) := by omega
      have hU : ¬ (v.x = p.x ∧ v.y = p.y + 1) := by omega
      have hq : shape.qualifies p v = true := (qual_iff p v).mpr (Or.inr (Or.inl hR))
      simp [hL, hR, hD, hU, hq] <;> omega
    · by_cases hD : v.x = p.x ∧ v.y = p.y - 1
      · have hU : ¬ (v.x = p.x ∧ v.y = p.y + 1) := by omega
        have hq : shape.qualifies p v = true :=
          (qual_iff p v).mpr (Or.inr (Or.inr (Or.inl hD)))
        simp [hL, hR, hD, hU, hq] <;> omega
      · by_cases hU : v.x = p.x ∧ v.y = p.y + 1
        · have hq : shape.qualifies p v = true :=
            (qual_iff p v).mpr (Or.inr (Or.inr (Or.inr hU)))
          simp [hL, hR, hD, hU, hq] <;> omega
        · have hq : shape.qualifies p v = false := by
            apply Bool.eq_false_of_ne_true
            intro ht
            rcases (qual_iff p v).mp ht with hh | hh | hh | hh
            · exact hL hh
            · exact hR hh
            · exact hD hh
            · exact hU hh
          simp [hL, hR, hD, hU, hq] <;> omega

theorem sound_AdjacentTiles_RankSeek : AdjacentTiles.RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun _ => True)
    (fun v _ _ => stencil_id b p v) (fun _ _ => True.intro) hb hk

end TinylambOpt.ResearchProofs.Atlas.Goal_AdjacentTiles_RankSeek
