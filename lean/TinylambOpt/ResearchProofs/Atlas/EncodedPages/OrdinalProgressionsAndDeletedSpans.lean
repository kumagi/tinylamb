import TinylambOpt.ResearchProofs.SharedPairs.Pair_d69bb9e876
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved (12 claims, including the following)

- `DeletedSpan.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout c).map
  (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `DeletedSpan.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
- `DeletedSpan.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.OrdinalProgressionsAndDeletedSpans
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d69bb9e876.V1 (affine_inj alignedProduct_of_rows_lanes aligned_lane bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem contains_step_one_ite contains_values_of_step0 countP_eq_sum countP_range_beq count_lane_val count_prog_mem_pos count_values_mem decide_eq_of_iff deleteProgression_of_rows_lanes delete_lane deleted_sum_lane dvd_of_dvd_pair filterMap_congr' filterMap_some_eq_map filter_congr_bool firstAt_stride_one first_le_of_congruence first_root_dvd flatMap_filter_length flatMap_map_filter_sum flatMap_map_sum flatMap_map_sum_nat intersection_contains intersection_main_form intersection_step0_left intersection_step0_right intersection_step_one_right intersection_step_pos lanePoints laneVal_inj laneVal_mem_values lane_join_count lcm_eq_div_mul list_sum_perm map_pair_filter mem_of_bounds_dvd nodup_flatMap_unique nodup_map_of_injective overlap_exists partialSum_eq_sum partialSum_succ positions_contains_index positions_cover progMem progVal range_filterMap_all reduced_coprime residueJoin_of_rows_lanes root_dvd rows_lanes_LO rows_lanes_SC rows_lanes_SS rows_map_SC rows_map_SS rows_range_map slopeAt_stride_one span_contains_iff squares_succ sum_affine sum_filter_not_int sum_ite_nat sum_map_add_int sum_map_const_int sum_map_ite_zero sum_map_mul_int sum_map_mul_int_nat sum_map_sub_int sum_map_zero_int sum_map_zero_nat sum_prod_affine sum_range_k sum_squares_eq tri_succ values_cover)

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

/-! ## DeletedSpan: rows as the two surviving spans -/

private theorem filterMap_ite_none_some {α : Type} (l : List Nat) (p : Nat → Bool) (g : Nat → α) :
    l.filterMap (fun i => if p i then none else some (g i)) =
      (l.filter (fun i => !p i)).map g := by
  induction l with
  | nil => simp
  | cons i is ih => by_cases h : p i <;> simp [h, ih]

private theorem rows_DS (c : Config) :
    rows DeletedSpan.layout c =
      ((List.range c.n).filter (fun i => decide (i < c.split ∨ c.split + width c ≤ i))).map
        (fun (i : Nat) => (i, c.base + c.step * (i : Int))) := by
  unfold rows
  rw [show (List.range c.n).filterMap (fun i => (DeletedSpan.layout.read c i).map (fun v => (i, v))) =
      (List.range c.n).filterMap (fun i =>
        if (c.split ≤ i && i < c.split + width c) then none
        else some (i, c.base + c.step * (i : Int))) by
    apply filterMap_congr'
    intro i hi
    change (if (c.split ≤ i && i < c.split + width c) then none
      else some (c.base + c.step * (i : Int))).map (fun v => (i, v)) =
      if (c.split ≤ i && i < c.split + width c) then none
      else some (i, c.base + c.step * (i : Int))
    by_cases hb : (decide (c.split ≤ i) && decide (i < c.split + width c)) = true
    · rw [if_pos hb, if_pos hb]; rfl
    · rw [if_neg hb, if_neg hb]; rfl]
  rw [filterMap_ite_none_some]
  apply congrArg (fun (l : List Nat) => l.map (fun (i : Nat) => (i, c.base + c.step * (i : Int))))
  apply filter_congr_bool
  intro i hi
  by_cases h : c.split ≤ i ∧ i < c.split + width c
  · have hn : ¬ (i < c.split ∨ c.split + width c ≤ i) := by omega
    simp [h, hn]
  · have hy : i < c.split ∨ c.split + width c ≤ i := by omega
    simp [h, hy]

private theorem filter_range_eq_DS (n s t : Nat) (hst : s ≤ t) :
    (List.range n).filter (fun i => decide (i < s ∨ t ≤ i)) =
      (List.range (min n s)) ++ (List.range n).drop (min n t) := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.filter_append, ih]
      simp only [List.filter_cons, List.filter_nil]
      by_cases hns : n < s
      · have hmins : min n s = n := by omega
        have hmins' : min (n + 1) s = n + 1 := by omega
        have hmint : min n t = n := by omega
        have hmint' : min (n + 1) t = n + 1 := by omega
        have hkeep : decide (n < s ∨ t ≤ n) = true := by simp [hns]
        simp [hkeep, hmins, hmins', hmint, hmint', List.range_succ]
        rw [show List.drop n (List.range n) = [] by simp]
        rw [show List.drop (n + 1) (List.range n ++ [n]) = [] by
          have hlen : (List.range n ++ [n]).length = n + 1 := by simp
          simp [hlen]]
        simp
      · have hsn : s ≤ n := by omega
        have hmins : min n s = s := by omega
        have hmins' : min (n + 1) s = s := by omega
        by_cases htn : t ≤ n
        · have hmint : min n t = t := by omega
          have hmint' : min (n + 1) t = t := by omega
          have hkeep : decide (n < s ∨ t ≤ n) = true := by simp [htn]
          rw [hkeep]
          rw [hmins, hmins', hmint, hmint']
          simp only [ite_true, List.append_assoc]
          congr 1
          rw [List.drop_append]
          simp only [List.length_range]
          have hsub : t - n = 0 := by omega
          rw [hsub]
          simp
        · have hnt : n < t := by omega
          have hmint : min n t = n := by omega
          have hmint' : min (n + 1) t = n + 1 := by omega
          have hkeep : decide (n < s ∨ t ≤ n) = false := by simp [hns, htn]
          simp [hkeep, hmins, hmins', hmint, hmint']
          rw [show List.drop n (List.range n) = [] by simp]
          rw [show List.drop (n + 1) (List.range n ++ [n]) = [] by
            have hlen : (List.range n ++ [n]).length = n + 1 := by simp
            simp [hlen]]

private theorem drop_range_min (n t : Nat) :
    (List.range n).drop (min n t) = (List.range (n - t)).map (fun i => min n t + i) := by
  by_cases htn : t ≤ n
  · have hmin : min n t = t := Nat.min_eq_right htn
    rw [hmin]
    rw [show List.range n = List.range t ++ (List.range (n - t)).map (fun i => t + i) by
      calc
        List.range n = List.range (t + (n - t)) := by congr 1; omega
        _ = List.range t ++ (List.range (n - t)).map (fun i => t + i) := by rw [List.range_add]]
    simp [Nat.add_comm]
  · have hnt : n ≤ t := by omega
    rw [Nat.min_eq_left hnt, Nat.sub_eq_zero_of_le hnt]
    simp

private theorem rows_lanes_DS (c : Config) :
    rows DeletedSpan.layout c = ((DeletedSpan.layout.lanes c).flatMap lanePoints) := by
  rw [rows_DS c]
  have hst : c.split ≤ c.split + width c := by
    have : 0 < width c := by simp [width]
    omega
  rw [filter_range_eq_DS c.n c.split (c.split + width c) hst]
  rw [show DeletedSpan.layout.lanes c =
      [span c 0 c.split c.base c.step,
       span c (c.split + width c) c.n (c.base + c.step * (c.split + width c)) c.step] by rfl]
  simp only [List.flatMap_cons, List.flatMap_nil, List.append_nil]
  change ((List.range (min c.n c.split)) ++
      (List.range c.n).drop (min c.n (c.split + width c))).map
      (fun (i : Nat) => (i, c.base + c.step * (i : Int))) =
    lanePoints (span c 0 c.split c.base c.step) ++
      lanePoints (span c (c.split + width c) c.n
        (c.base + c.step * (c.split + width c)) c.step)
  have ha1 : span c 0 c.split c.base c.step =
      ⟨0, 1, min c.n c.split, c.base, c.step⟩ := by
    unfold span lane
    simp
  have ha2 : span c (c.split + width c) c.n
      (c.base + c.step * (c.split + width c)) c.step =
      ⟨c.split + width c, 1, c.n - (c.split + width c),
        c.base + c.step * (c.split + width c), c.step⟩ := by
    unfold span lane
    simp
  rw [ha1, ha2]
  unfold lanePoints
  simp only [Nat.zero_add, Nat.mul_one]
  rw [List.map_append]
  rw [drop_range_min]
  congr 1
  · apply List.map_congr_left
    intro i hi
    apply Prod.ext
    · simp
    · simpa [Int.mul_comm]
  · rw [List.map_map]
    apply List.map_congr_left
    intro i hi
    have hi' : i < c.n - (c.split + width c) := List.mem_range.mp hi
    have hmin : min c.n (c.split + width c) = c.split + width c := by omega
    rw [hmin]
    apply Prod.ext
    · simp
    · simp [Int.mul_add, Int.mul_comm, Int.add_assoc, Int.add_left_comm, Int.add_comm]

theorem sound_DeletedSpan_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.DeletedSpan.ResidueJoin.Goal := by
  intro c b
  exact residueJoin_of_rows_lanes DeletedSpan.layout c b (rows_lanes_DS c)

theorem sound_DeletedSpan_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.DeletedSpan.DeleteProgression.Goal := by
  intro c mask
  exact deleteProgression_of_rows_lanes DeletedSpan.layout c mask (rows_lanes_DS c) (by
    intro a ha
    simp [DeletedSpan.layout] at ha
    rcases ha with rfl | rfl <;> simp [span, lane])

theorem sound_DeletedSpan_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.DeletedSpan.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_of_rows_lanes DeletedSpan.layout c b (rows_lanes_DS c) (by
    intro a ha
    simp [DeletedSpan.layout] at ha
    rcases ha with rfl | rfl <;> simp [span, lane]) hb

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.OrdinalProgressionsAndDeletedSpans
