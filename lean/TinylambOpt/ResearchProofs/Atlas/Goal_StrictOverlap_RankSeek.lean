import TinylambOpt.ResearchProofs.SharedPairs.Pair_8d3c9c23cd
import TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4
import TinylambOpt.ResearchGoals.Atlas.RangePlans
import TinylambOpt.ResearchProofs.SharedPairs.Sig_a678a5c22a

/-!
An ordered access path needs to preserve the rows and boundaries selected by the SQL
range predicate.

Proved

- `StrictOverlap.RankSeek` — `∀ b p (rs : Rows) (lo hi : Int) (k : Nat), (∀ r ∈ rs,
  bounded b r.1 ∧ r.1.x < r.1.y ∧ lo ≤ r.2 ∧ r.2 ≤ hi) → let scores := ((rs.filter
  (fun r => shape.qualifies p r.1)).map Prod.snd).mergeSort k < scores.length →
  scores[k]? = some (seek (beforeScore shape b p rs) k ((hi-lo).toNat.log2+2) lo hi)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_StrictOverlap_RankSeek
open TinylambOpt.ResearchProofs.SharedPairs.Sig_a678a5c22a.V1 (beforeScore_eq_count rankSeek_of_stencil)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8d3c9c23cd.V1 (corners_box_sum indexed_eq_sum_weight prefixIndex_of_weight prefixMass_box)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_12b682d2b4.V1 (boxIn count_le_index_iff filter_nil_of_forall_not lt_two_pow_log2_succ mul_sum_if point_beq_true_iff prefixMass_append prefixMass_cons seek_eq_target stencilWeight sum_congr sum_filter_eq_sum_if sum_if_one sum_map_add sum_map_le sum_map_mul_const sum_map_mul_const' sum_map_one sum_map_snd_const sum_map_sub sum_map_zero sum_swap)

open TinylambOpt.ResearchGoals.Atlas.RangePlans
open TinylambOpt.ResearchGoals.Atlas.RangePlans.StrictOverlap

/-! Shared finite-list and two-dimensional prefix-sum algebra. -/
























/-! Rank seeking: a logarithmic-fuel search for the first integer whose rank
    exceeds `k`.  The rank threshold lemma is proved for sorted lists, not by
    computation. -/






/-! For `StrictOverlap` the stencil is empty for an empty probe and otherwise a
    single rectangle.  With a bounded, nonempty build row the rectangle
    membership is exactly strict overlap of the two intervals. -/

private theorem stencil_id (b : Int) (p v : Point) (hv : bounded b v) (hvx : v.x < v.y) :
    stencilWeight shape b p v = if shape.qualifies p v then (1 : Int) else 0 := by
  simp only [shape, stencilWeight]
  by_cases hp : p.x < p.y
  · rw [if_pos hp]
    simp [box]
    by_cases hbox : -b ≤ v.x ∧ v.x < p.y ∧ p.x + 1 ≤ v.y ∧ v.y < b + 1
    · have hq : max p.x v.x < min p.y v.y := by
        unfold bounded at hv
        omega
      simp [boxIn, hbox, hq]
    · have hq : ¬ max p.x v.x < min p.y v.y := by
        unfold bounded at hv
        omega
      simp [boxIn, hbox, hq]
  · rw [if_neg hp]
    simp only [List.map_nil, List.sum_nil]
    have hq : ¬ max p.x v.x < min p.y v.y := by omega
    simp [hq]

theorem sound_StrictOverlap_RankSeek : StrictOverlap.RankSeek.Goal := by
  intro b p rs lo hi k hb
  dsimp only
  intro hk
  exact rankSeek_of_stencil shape b p rs lo hi k (P := fun v => v.x < v.y)
    (fun v hvx hv => stencil_id b p v hv hvx) (fun r hr => (hb r hr).2.1)
    (fun r hr => ⟨(hb r hr).1, (hb r hr).2.2.1, (hb r hr).2.2.2⟩) hk

end TinylambOpt.ResearchProofs.Atlas.Goal_StrictOverlap_RankSeek
