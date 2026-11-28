import TinylambOpt.ResearchProofs.SharedPairs.Pair_96c29c2a84
import TinylambOpt.ResearchProofs.SharedPairs.Pair_d69bb9e876
import TinylambOpt.ResearchGoals.Atlas.EncodedPages
import TinylambOpt.ResearchProofs.SharedPairs.Sig_e26969e231

open TinylambOpt.ResearchProofs.SharedPairs.Pair_96c29c2a84.V1 (flatMap_congr_left fullChunks_eq_range)

open TinylambOpt.ResearchProofs.SharedPairs.Pair_d69bb9e876.V1 (affine_inj alignedProduct_of_rows_lanes aligned_lane bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem contains_step_one_ite contains_values_of_step0 countP_eq_sum countP_range_beq count_lane_val count_prog_mem_pos count_values_mem decide_eq_of_iff deleteProgression_of_rows_lanes delete_lane deleted_sum_lane dvd_of_dvd_pair filterMap_congr' filterMap_some_eq_map filter_congr_bool firstAt_stride_one first_le_of_congruence first_root_dvd flatMap_filter_length flatMap_map_filter_sum flatMap_map_sum flatMap_map_sum_nat intersection_contains intersection_main_form intersection_step0_left intersection_step0_right intersection_step_one_right intersection_step_pos lanePoints laneVal_inj laneVal_mem_values lane_join_count lcm_eq_div_mul list_sum_perm map_pair_filter mem_of_bounds_dvd nodup_flatMap_unique nodup_map_of_injective overlap_exists partialSum_eq_sum partialSum_succ positions_contains_index positions_cover progMem progVal range_filterMap_all reduced_coprime residueJoin_of_rows_lanes root_dvd rows_lanes_LO rows_lanes_SC rows_lanes_SS rows_map_SC rows_map_SS rows_range_map slopeAt_stride_one span_contains_iff squares_succ sum_affine sum_filter_not_int sum_ite_nat sum_map_add_int sum_map_const_int sum_map_ite_zero sum_map_mul_int sum_map_mul_int_nat sum_map_sub_int sum_map_zero_int sum_map_zero_nat sum_prod_affine sum_range_k sum_squares_eq tri_succ values_cover)

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved (11 claims, including the following)

- `BucketRuns.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout c).map
  (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `BucketRuns.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
- `LinearOrdinal.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout c).map
  (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.OrdinalProgressionsAndBucketRuns
open TinylambOpt.ResearchProofs.SharedPairs.Sig_e26969e231.V1 (width_pos)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-! ## Generic list helpers -/





















/-! ## Lane arithmetic -/







/-! ## Rows as lane points for the three models -/






/-! ## Progressions, Bezout, and intersection -/























/-! ## Lane values and counts -/







/-! ## ResidueJoin -/








theorem sound_LinearOrdinal_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.LinearOrdinal.ResidueJoin.Goal := by
  intro c b
  exact residueJoin_of_rows_lanes LinearOrdinal.layout c b (rows_lanes_LO c)

theorem sound_SaturatingCounter_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SaturatingCounter.ResidueJoin.Goal := by
  intro c b
  exact residueJoin_of_rows_lanes SaturatingCounter.layout c b (rows_lanes_SC c)

theorem sound_SegmentedSlope_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SegmentedSlope.ResidueJoin.Goal := by
  intro c b
  exact residueJoin_of_rows_lanes SegmentedSlope.layout c b (rows_lanes_SS c)

/-! ## Position overlaps -/













theorem sound_LinearOrdinal_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.LinearOrdinal.DeleteProgression.Goal := by
  intro c mask
  exact deleteProgression_of_rows_lanes LinearOrdinal.layout c mask (rows_lanes_LO c) (by
    intro a ha
    simp [LinearOrdinal.layout] at ha
    rcases ha with rfl | rfl <;> simp [lane])

theorem sound_SaturatingCounter_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SaturatingCounter.DeleteProgression.Goal := by
  intro c mask
  exact deleteProgression_of_rows_lanes SaturatingCounter.layout c mask (rows_lanes_SC c) (by
    intro a ha
    simp [SaturatingCounter.layout] at ha
    rcases ha with rfl | rfl <;> simp [span, lane])

theorem sound_SegmentedSlope_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SegmentedSlope.DeleteProgression.Goal := by
  intro c mask
  exact deleteProgression_of_rows_lanes SegmentedSlope.layout c mask (rows_lanes_SS c) (by
    intro a ha
    simp [SegmentedSlope.layout] at ha
    rcases ha with rfl | rfl <;> simp [span, lane])

/-! ## AlignedProduct -/








theorem sound_LinearOrdinal_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.LinearOrdinal.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_of_rows_lanes LinearOrdinal.layout c b (rows_lanes_LO c) (by
    intro a ha
    simp [LinearOrdinal.layout] at ha
    rcases ha with rfl | rfl <;> simp [lane]) hb

theorem sound_SaturatingCounter_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SaturatingCounter.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_of_rows_lanes SaturatingCounter.layout c b (rows_lanes_SC c) (by
    intro a ha
    simp [SaturatingCounter.layout] at ha
    rcases ha with rfl | rfl <;> simp [span, lane]) hb

theorem sound_SegmentedSlope_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SegmentedSlope.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_of_rows_lanes SegmentedSlope.layout c b (rows_lanes_SS c) (by
    intro a ha
    simp [SegmentedSlope.layout] at ha
    rcases ha with rfl | rfl <;> simp [span, lane]) hb

/-! ## BucketRuns -/

namespace BucketRuns

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.BucketRuns




private theorem bucket_lanePoints (c : Config) (j : Nat) :
    lanePoints (span c (j * width c) ((j + 1) * width c)
      (c.base + c.step * (j : Int)) 0) =
    (List.range (min c.n ((j + 1) * width c) - j * width c)).map
      (fun i => (j * width c + i, c.base + c.step * (j : Int))) := by
  unfold lanePoints span lane
  simp

private theorem rows_lanes_BR (c : Config) :
    rows layout c = (layout.lanes c).flatMap lanePoints := by
  have hp : 0 < width c := width_pos c
  rw [rows_range_map layout c (fun i => c.base + c.step * ((i / width c : Nat) : Int)) (by
    intro i _
    rfl)]
  simp only [layout, List.flatMap_map, bucket_lanePoints]
  let w := width c
  let q := c.n / w
  let r := c.n % w
  have hnr : q * w + r = c.n := by
    have hd := Nat.div_add_mod c.n w
    change w * (c.n / w) + c.n % w = c.n at hd
    rw [Nat.mul_comm] at hd
    simpa [q, r] using hd
  have hceil : (c.n + w - 1) / w = q + if r = 0 then 0 else 1 := by
    have hr : r < w := Nat.mod_lt c.n hp
    by_cases hz : r = 0
    · rw [if_pos hz]
      have hn : c.n = q * w := by omega
      rw [hn, Nat.div_eq_of_lt_le (k := q) (n := w) (m := q * w + w - 1)
        (by omega) (by rw [Nat.add_mul, Nat.one_mul]; omega)]
      rfl
    · rw [if_neg hz]
      have hrew : c.n + w - 1 = q * w + (r + w - 1) := by omega
      have hone : (r + w - 1) / w = 1 :=
        Nat.div_eq_of_lt_le (by omega) (by omega)
      rw [hrew, Nat.mul_comm q w, Nat.mul_add_div hp q (r + w - 1), hone]
  have hchunks : (List.range (q + if r = 0 then 0 else 1)).flatMap
      (fun j => (List.range (min c.n ((j + 1) * w) - j * w)).map (fun i => j * w + i)) =
      List.range c.n := by
    by_cases hz : r = 0
    · rw [if_pos hz]
      simp only [Nat.add_zero]
      have hn : c.n = q * w := by omega
      rw [hn]
      have hprefix : (List.range q).flatMap
          (fun j => (List.range (min (q * w) ((j + 1) * w) - j * w)).map (fun i => j * w + i)) =
          (List.range q).flatMap (fun j => (List.range w).map (fun i => j * w + i)) := by
        apply flatMap_congr_left
        intro j hj
        apply congrArg (fun m => (List.range m).map (fun i => j * w + i))
        have hjq : j < q := List.mem_range.mp hj
        have hmin : min (q * w) ((j + 1) * w) = (j + 1) * w := by
          apply Nat.min_eq_right
          simpa [Nat.mul_comm] using Nat.mul_le_mul_right w (show j + 1 ≤ q by omega)
        rw [hmin, Nat.add_mul, Nat.one_mul]
        exact Nat.add_sub_cancel_left (j * w) w
      rw [hprefix]
      exact fullChunks_eq_range q w
    · rw [if_neg hz]
      have hrw : r < w := by dsimp [r]; exact Nat.mod_lt c.n hp
      rw [show q + 1 = Nat.succ q by omega, List.range_succ, List.flatMap_append,
        List.flatMap_cons, List.flatMap_nil]
      have hprefix : (List.range q).flatMap
          (fun j => (List.range (min c.n ((j + 1) * w) - j * w)).map (fun i => j * w + i)) =
          (List.range q).flatMap (fun j => (List.range w).map (fun i => j * w + i)) := by
        apply flatMap_congr_left
        intro j hj
        apply congrArg (fun m => (List.range m).map (fun i => j * w + i))
        have hjq : j < q := List.mem_range.mp hj
        have hmin : min c.n ((j + 1) * w) = (j + 1) * w := by
          apply Nat.min_eq_right
          have hmul := Nat.mul_le_mul_right w (show j + 1 ≤ q by omega)
          omega
        rw [hmin, Nat.add_mul, Nat.one_mul]
        exact Nat.add_sub_cancel_left (j * w) w
      rw [hprefix, fullChunks_eq_range]
      have hlast : min c.n ((q + 1) * w) - q * w = r := by
        rw [show c.n = q * w + r from hnr.symm]
        have hle : q * w + r ≤ (q + 1) * w := by
          calc
            q * w + r ≤ q * w + w := Nat.add_le_add_left (Nat.le_of_lt hrw) (q * w)
            _ = (q + 1) * w := by rw [Nat.add_mul, Nat.one_mul]
        rw [Nat.min_eq_left hle]
        exact Nat.add_sub_cancel_left (q * w) r
      rw [hlast, ← hnr, List.range_add, List.append_nil]
  change (List.range c.n).map (fun i => (i, c.base + c.step * ((i / w : Nat) : Int))) =
    (List.range ((c.n + w - 1) / w)).flatMap
      (fun j => (List.range (min c.n ((j + 1) * w) - j * w)).map
        (fun i => (j * w + i, c.base + c.step * (j : Int))))
  have hpair :
      (List.range ((c.n + w - 1) / w)).flatMap
        (fun j => (List.range (min c.n ((j + 1) * w) - j * w)).map
          (fun i => (j * w + i, c.base + c.step * (j : Int)))) =
      ((List.range ((c.n + w - 1) / w)).flatMap
        (fun j => (List.range (min c.n ((j + 1) * w) - j * w)).map (fun i => j * w + i))).map
          (fun p => (p, c.base + c.step * ((p / w : Nat) : Int))) := by
    rw [List.map_flatMap]
    apply flatMap_congr_left
    intro j hj
    rw [List.map_map]
    apply List.map_congr_left
    intro i hi
    have hilen : i < min c.n ((j + 1) * w) - j * w := List.mem_range.mp hi
    have hminle : min c.n ((j + 1) * w) ≤ (j + 1) * w := Nat.min_le_right _ _
    have hsub : min c.n ((j + 1) * w) - j * w ≤ (j + 1) * w - j * w :=
      Nat.sub_le_sub_right hminle _
    have heq : (j + 1) * w - j * w = w := by
      rw [Nat.add_mul, Nat.one_mul]
      exact Nat.add_sub_cancel_left (j * w) w
    have hiw : i < w := by omega
    have hdiv : (j * w + i) / w = j := by
      rw [Nat.add_comm (j * w) i, Nat.mul_comm j w, Nat.add_mul_div_left i j hp,
        Nat.div_eq_of_lt hiw, Nat.zero_add]
    change (j * w + i, c.base + c.step * (j : Int)) =
      (j * w + i, c.base + c.step * (((j * w + i) / w : Nat) : Int))
    rw [hdiv]
  rw [hpair, hceil, hchunks]

private theorem lanes_stride_one_BR (c : Config) :
    ∀ a ∈ (layout.lanes c), a.stride = 1 := by
  intro a ha
  simp only [layout, List.mem_map, List.mem_range] at ha
  rcases ha with ⟨j, hj, rfl⟩
  simp [span, lane]

theorem BR_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.BucketRuns.DeleteProgression.Goal := by
  intro c mask
  exact deleteProgression_of_rows_lanes BucketRuns.layout c mask (rows_lanes_BR c)
    (lanes_stride_one_BR c)

theorem BR_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.BucketRuns.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_of_rows_lanes BucketRuns.layout c b (rows_lanes_BR c)
    (lanes_stride_one_BR c) hb

end BucketRuns

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.OrdinalProgressionsAndBucketRuns
