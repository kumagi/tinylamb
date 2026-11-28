import TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4
import TinylambOpt.ResearchGoals.Atlas.RangePlans

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `OverdueOrLost.RankSeek` — `∀ b p (rs : Rows) (lo hi : Int) (k : Nat), (∀ r ∈ rs,
  bounded b r.1 ∧ lo ≤ r.2 ∧ r.2 ≤ hi) → let scores := ((rs.filter (fun r =>
  shape.qualifies p r.1)).map Prod.snd).mergeSort k < scores.length → scores[k]? =
  some (seek (beforeScore shape b p rs) k ((hi-lo).toNat.log2+2) lo hi)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_OverdueOrLost_RankSeek
open TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4.V1 (beforeScore_eq_count boxIn corners_box_sum count_le_index_iff filter_nil_of_forall_not indexed_eq_sum_weight lt_two_pow_log2_succ mul_sum_if prefixIndex_of_weight prefixMass_append prefixMass_box prefixMass_cons rankSeek_of_stencil seek_eq_target stencilWeight sum_congr sum_filter_eq_sum_if sum_if_one sum_map_add sum_map_le sum_map_mul_const sum_map_mul_const' sum_map_one sum_map_snd_const sum_map_sub sum_map_zero sum_swap)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.OverdueOrLost

/-! Shared finite-list and two-dimensional prefix-sum algebra. -/


theorem point_beq_true_iff (a b : Point) :
    (a == b) = true ↔ a.x = b.x ∧ a.y = b.y := by
  change ((a.x == b.x) && (a.y == b.y)) = true ↔ _
  simp only [Bool.and_eq_true, beq_iff_eq]






















/-! Rank seeking: a logarithmic-fuel search for the first integer whose rank
exceeds `k`.  The rank threshold lemma is proved for sorted lists, not by
computation. -/





/-! For `OverdueOrLost` the stencil is the half-open rectangle
`[-b, p.x) x [p.y+1, b+1)` union the single cell `[p.x, p.x+1) x [0,1)`.
Under the `bounded b` hypothesis the first box membership is exactly
`v.x < p.x && p.y < v.y`, the second is exactly `v.x == p.x && v.y == 0`,
and the two boxes are disjoint. -/

private theorem outer_if (b : Int) (p v : Point) (hb : bounded b v) :
    (if boxIn (box (-b) (p.x) (p.y+1) (b+1)) v then (1 : Int) else 0) =
      (if v.x < p.x && v.y > p.y then (1 : Int) else 0) := by
  have hbnd : -b ≤ v.x ∧ v.x ≤ b ∧ -b ≤ v.y ∧ v.y ≤ b := hb
  by_cases h : v.x < p.x && v.y > p.y
  · have hp : v.x < p.x ∧ p.y < v.y := by
      simpa only [Bool.and_eq_true_iff, decide_eq_true_eq] using h
    have hbox : boxIn (box (-b) (p.x) (p.y+1) (b+1)) v = true := by
      change decide (-b ≤ v.x ∧ v.x < p.x ∧ p.y + 1 ≤ v.y ∧ v.y < b + 1) = true
      rw [decide_eq_true_eq]
      exact ⟨hbnd.1, hp.1, by omega, by omega⟩
    simp [h, hbox]
  · have hbox : boxIn (box (-b) (p.x) (p.y+1) (b+1)) v = false := by
      apply Bool.eq_false_of_ne_true
      intro ht
      apply h
      change decide (-b ≤ v.x ∧ v.x < p.x ∧ p.y + 1 ≤ v.y ∧ v.y < b + 1) = true at ht
      rw [decide_eq_true_eq] at ht
      simp only [Bool.and_eq_true_iff, decide_eq_true_eq]
      exact ⟨ht.2.1, by omega⟩
    simp [h, hbox]

private theorem inner_if (p v : Point) :
    (if boxIn (box (p.x) (p.x+1) 0 1) v then (1 : Int) else 0) =
      (if v.x == p.x && v.y == 0 then (1 : Int) else 0) := by
  by_cases h : v.x == p.x && v.y == 0
  · have hp : v.x = p.x ∧ v.y = 0 := by
      simpa only [Bool.and_eq_true_iff, beq_iff_eq] using h
    have hbox : boxIn (box (p.x) (p.x+1) 0 1) v = true := by
      change decide (p.x ≤ v.x ∧ v.x < p.x + 1 ∧ 0 ≤ v.y ∧ v.y < 1) = true
      rw [decide_eq_true_eq]
      omega
    simp [h, hbox]
  · have hbox : boxIn (box (p.x) (p.x+1) 0 1) v = false := by
      apply Bool.eq_false_of_ne_true
      intro ht
      apply h
      change decide (p.x ≤ v.x ∧ v.x < p.x + 1 ∧ 0 ≤ v.y ∧ v.y < 1) = true at ht
      rw [decide_eq_true_eq] at ht
      simp only [Bool.and_eq_true_iff, beq_iff_eq]
      omega
    simp [h, hbox]

private theorem stencil_id (b : Int) (p v : Point) (hb : bounded b v) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  unfold stencilWeight shape
  simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Int.add_zero]
  change ((if boxIn (box (-b) (p.x) (p.y+1) (b+1)) v then (1 : Int) else 0) +
      (if boxIn (box (p.x) (p.x+1) 0 1) v then (1 : Int) else 0)) =
    if ((v.x < p.x && v.y > p.y) || (v.x == p.x && v.y == 0)) then (1 : Int) else 0
  rw [outer_if b p v hb, inner_if p v]
  by_cases h1 : v.x < p.x && v.y > p.y
  · have h1p : v.x < p.x ∧ p.y < v.y := by
      simpa only [Bool.and_eq_true_iff, decide_eq_true_eq] using h1
    have h2 : (v.x == p.x && v.y == 0) = false := by
      apply Bool.eq_false_of_ne_true
      intro ht
      have hp : v.x = p.x ∧ v.y = 0 := by
        simpa only [Bool.and_eq_true_iff, beq_iff_eq] using ht
      omega
    simp [h1, h2]
  · by_cases h2 : v.x == p.x && v.y == 0
    · simp [h1, h2]
    · simp [h1, h2]

theorem sound_OverdueOrLost_RankSeek : OverdueOrLost.RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun v => bounded b v)
    (fun v hv _ => stencil_id b p v hv) (fun r hr => (hb r hr).1) hb hk

end TinylambOpt.ResearchProofs.Atlas.Goal_OverdueOrLost_RankSeek
