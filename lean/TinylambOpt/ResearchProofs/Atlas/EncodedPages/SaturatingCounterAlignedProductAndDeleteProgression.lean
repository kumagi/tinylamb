import TinylambOpt.ResearchProofs.SharedPairs.Pair_81e2044f2c
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `SaturatingCounter.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout
  c).map (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `SaturatingCounter.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.SaturatingCounterAlignedProductAndDeleteProgression
open TinylambOpt.ResearchProofs.SharedPairs.Pair_81e2044f2c.V1 (alignedProduct_generic aligned_lane beq_comm_bool bezout_reduced_inverse bezout_spec bvalAt bvalAt_at choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem contains_mem contains_unit_le_one countP_beq_const_list countP_beq_eq_one_of_mem_nodup countP_beq_progVals countP_eq_sum_one countP_perm count_common decide_eq_of_iff deleteProgression_generic deletedSum_lane filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_lanePosVals filter_map_eq first_le_of_congruence first_root_dvd flatMap_map_sum flatMap_map_sum_nat inner_aligned inter_positions_perm intersection_const_left intersection_contains intersection_step_pos joinCount_lane lanePoints lanePoints_count_eq lanePoints_count_eq_aux lanePoints_filter_snd lanePosVals laneVals laneVals_count_eq laneVals_nodup_of_step lcm_dvd_of_dvd_of_dvd list_sum_perm list_sum_perm_nat map_congr map_pair_filter mem_laneVals_iff mem_of_bounds_dvd mem_of_mem_filter mem_of_mem_flatMap moment_sum nodup_filter nodup_map_inj pairwise_range_rel partialSum_eq_sum partialSum_succ perm_length posF posF_at posF_inter posF_inter_of pos_lt_iff progMem progMem_iff_mem_progVals progMem_values_lane progVal progVal_inj_of_pos progVals progVals_nodup_of_pos progVals_of_step_zero progVals_values_perm prog_join_count range_filterMap_all range_filter_eq_singleton reduced_coprime residueJoin_generic residue_count_eq_zero_of_ge residue_flatMap_nodup_gen residue_lt_of_count residue_rows_perm_gen root_dvd rows_range_map span_contains_iff squares_eq_sum_sq squares_succ sum_eq_single_int sum_filter_complement sum_indicator_common sum_ite_filter_nat sum_ite_filter_one sum_map_add_int sum_map_const_int sum_map_mul_int sum_map_sub_int sum_map_zero_int sum_posF_inter sum_range_const_nat sum_range_succ_int tri_succ values_step_zero)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-! ## Generic list helpers -/































/-! # Arithmetic progressions and their intersection -/




















/-! ## Progressions as value lists -/
















/-! ## Lane points and residue partitions -/












/-! ## Lane value lists -/









/-! ## Deleted arithmetic progressions -/














/-! ## Aligned products -/










/-! ## Generic goal wrappers -/










/-! ## SaturatingCounter-specific lane decomposition -/

private theorem range_split_sat (m n : Nat) (h : m ≤ n) :
    List.range n = List.range m ++ List.map (fun x : Nat => m + x) (List.range (n - m)) := by
  have hlen : m + (n - m) = n := Nat.add_sub_of_le h
  exact (congrArg List.range hlen.symm).trans List.range_add

private theorem rows_saturating_split_le (c : Config) (h : c.split ≤ c.n) :
    rows SaturatingCounter.layout c =
      (List.range c.split).map (fun (i : Nat) => (i, c.base + c.step * (i : Int))) ++
      (List.range (c.n - c.split)).map (fun (k : Nat) =>
        (c.split + k, c.base + c.step * (c.split : Int))) := by
  unfold rows
  simp only [SaturatingCounter.layout, List.filterMap_cons, List.filterMap_nil]
  rw [show (fun i : Nat => Option.map (fun x => (i, x))
      (if i < c.split then some (c.base + c.step * (i : Int))
       else some (c.base + c.step * (c.split : Int)))) =
      (fun i : Nat => some (i, if i < c.split then c.base + c.step * (i : Int)
        else c.base + c.step * (c.split : Int))) by
        funext i
        by_cases hi : i < c.split <;> simp [hi]]
  rw [filterMap_some_eq_map]
  have hrange : List.range c.n = (List.range c.split) ++
      (List.map (fun x : Nat => c.split + x) (List.range (c.n - c.split))) :=
    range_split_sat c.split c.n h
  rw [hrange, List.map_append]
  congr 1
  · apply List.map_congr_left
    intro i hi
    have hilt : i < c.split := by simpa using hi
    simp [hilt]
  · rw [List.map_map]
    apply List.map_congr_left
    intro k hk
    have hnot : ¬ c.split + k < c.split := by omega
    simp [hnot]

private theorem rows_saturating_split_gt (c : Config) (h : c.n < c.split) :
    rows SaturatingCounter.layout c =
      (List.range c.n).map (fun (i : Nat) => (i, c.base + c.step * (i : Int))) := by
  unfold rows
  simp only [SaturatingCounter.layout, List.filterMap_cons, List.filterMap_nil]
  rw [show (fun i : Nat => Option.map (fun x => (i, x))
      (if i < c.split then some (c.base + c.step * (i : Int))
       else some (c.base + c.step * (c.split : Int)))) =
      (fun i : Nat => some (i, if i < c.split then c.base + c.step * (i : Int)
        else c.base + c.step * (c.split : Int))) by
        funext i
        by_cases hi : i < c.split <;> simp [hi]]
  rw [filterMap_some_eq_map]
  apply List.map_congr_left
  intro i hi
  have hilt : i < c.split := by
    have hi' := List.mem_range.mp hi
    omega
  simp [hilt]

private theorem rows_lanes_SaturatingCounter (c : Config) :
    (rows SaturatingCounter.layout c).Perm
      ((SaturatingCounter.layout.lanes c).flatMap lanePoints) := by
  by_cases h : c.split ≤ c.n
  · rw [rows_saturating_split_le c h]
    have hA : span c 0 c.split c.base c.step = ⟨0, 1, c.split, c.base, c.step⟩ := by
      simp [span, lane, h]
    have hB : span c c.split c.n (c.base + c.step * c.split) 0 =
        ⟨c.split, 1, c.n - c.split, c.base + c.step * c.split, 0⟩ := by
      simp [span, lane]
    simp only [SaturatingCounter.layout]
    rw [hA, hB]
    simp [lanePoints, Int.mul_comm]
  · have hgt : c.n < c.split := by omega
    rw [rows_saturating_split_gt c hgt]
    have hmin : min c.n c.split = c.n := Nat.min_eq_left (Nat.le_of_lt hgt)
    have hsub : c.n - c.split = 0 := by omega
    have hA : span c 0 c.split c.base c.step = ⟨0, 1, c.n, c.base, c.step⟩ := by
      simp [span, lane, hmin]
    have hB : span c c.split c.n (c.base + c.step * c.split) 0 =
        ⟨c.split, 1, 0, c.base + c.step * c.split, 0⟩ := by
      simp [span, lane, hsub]
    simp [SaturatingCounter.layout, hA, hB, lanePoints, Int.mul_comm]

private theorem stride_SaturatingCounter (c : Config) :
    ∀ a ∈ SaturatingCounter.layout.lanes c, 0 < a.stride := by
  intro a ha
  simp [SaturatingCounter.layout] at ha
  rcases ha with rfl | rfl <;> simp [span, lane]

/-! ## Round-2 task 33 goals (SaturatingCounter DeleteProgression / AlignedProduct) -/

theorem sound_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SaturatingCounter.DeleteProgression.Goal := by
  intro c m
  exact deleteProgression_generic SaturatingCounter.layout c m
    (rows_lanes_SaturatingCounter c) (stride_SaturatingCounter c)

theorem sound_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SaturatingCounter.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_generic SaturatingCounter.layout c b
    (rows_lanes_SaturatingCounter c) (stride_SaturatingCounter c) hb

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.SaturatingCounterAlignedProductAndDeleteProgression
