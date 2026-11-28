import TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_83e5f17a0b
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384.V1 (bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_if_single contains_iff_mem contains_iff_progVals contains_positions_stride_one countP_contains_prog countP_eq_sum_ite countP_map_const countP_map_eq count_eq_one_of_nodup_mem div_eq_one_of_bounds firstAt_eq_laneValAt first_le_of_congruence first_root_dvd flatMap_map_sum inter_step_dvd intersection_contains intersection_step_pos joinCount_lane lanePoints lanePoints_snd lanePositions laneValAt laneVals lane_count_contains lane_inner_sum lane_residue_join lane_residue_join_int lcm_dvd_of_dvd lcm_step_dvd mem_lanePositions_iff mem_of_bounds_dvd mod_step_count nodup_filter nodup_map_of_injective partialSum_eq_sum partialSum_succ periodicPatch_lane_rows periodicPatch_lane_stride_pos periodicPatch_read_mod periodicPatch_sum perm_of_nodup_mem perm_sum_eq positions_mem_iff_lane progMem progVal progVals progVals_nodup progVals_values_lane_perm range_filterMap_all range_filter_mod_eq reduced_coprime root_dvd span_contains_iff span_contains_iff_nat squares_succ striped_sum_partition striped_sum_partition_min succ_div_step succ_mod_step sum_eq_single_idx sum_filter_eq_sum_ite sum_map_mul_const sum_map_zero_int sum_map_zero_list sum_natCast_eq sum_range_linear sum_range_quadratic sum_squares_eq sum_update tri_succ values_mem_iff_lane)
open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.PeriodicPatch

namespace V1
theorem laneValAt_progress (a : Lane) (hspos : 0 < a.stride) (r : Progression)
    (hdlo : (a.stride : Int) ∣ r.lo - (a.start : Int))
    (hdiv : a.stride ∣ r.step) (k : Nat) :
    laneValAt a (r.lo + (k : Int) * (r.step : Int)) = firstAt a r + (k : Int) * slopeAt a r := by
  unfold laneValAt firstAt slopeAt
  obtain ⟨q, hq⟩ := hdlo
  obtain ⟨m, hm⟩ := hdiv
  have hane : (a.stride : Int) ≠ 0 := by exact_mod_cast (Nat.ne_of_gt hspos)
  have hq' : r.lo - (a.start : Int) = q * (a.stride : Int) := by
    rw [hq, Int.mul_comm]
  have hm' : (r.step : Int) = (m : Int) * (a.stride : Int) := by
    rw [hm]
    push_cast
    ac_rfl
  have hdivlo : (r.lo - (a.start : Int)) / (a.stride : Int) = q := by
    rw [hq']
    exact Int.ediv_eq_of_eq_mul_left hane rfl
  have hnum : r.lo + (k : Int) * (r.step : Int) - (a.start : Int) =
      (q + (k : Int) * (m : Int)) * (a.stride : Int) := by
    rw [hm']
    calc
      r.lo + (k : Int) * ((m : Int) * (a.stride : Int)) - (a.start : Int) =
          (r.lo - (a.start : Int)) + ((k : Int) * (m : Int)) * (a.stride : Int) := by grind
      _ = q * (a.stride : Int) + ((k : Int) * (m : Int)) * (a.stride : Int) := by rw [hq']
      _ = (q + (k : Int) * (m : Int)) * (a.stride : Int) := by rw [Int.add_mul]
  have hdivnum : (r.lo + (k : Int) * (r.step : Int) - (a.start : Int)) / (a.stride : Int) =
      q + (k : Int) * (m : Int) := by
    rw [hnum]
    exact Int.ediv_eq_of_eq_mul_left hane rfl
  have hslope : r.step / a.stride = m := by
    rw [hm, Nat.mul_comm a.stride m]
    exact Nat.mul_div_left m hspos
  rw [hdivnum, hdivlo, hslope]
  grind

theorem lanePositions_snd_value (a : Lane) (hspos : 0 < a.stride) (i : Nat) :
    laneValAt a (a.start + i * a.stride : Nat) = a.base + (i : Int) * a.step := by
  unfold laneValAt
  have hsub : (((a.start + i * a.stride : Nat) : Int) - (a.start : Int)) =
      (i : Int) * (a.stride : Int) := by
    simp only [Int.natCast_add, Int.natCast_mul]
    omega
  rw [hsub]
  have hane : (a.stride : Int) ≠ 0 := by exact_mod_cast (Nat.ne_of_gt hspos)
  rw [Int.ediv_eq_of_eq_mul_left hane rfl]

theorem deletedSum_eq_sum (a : Lane) (ha : 0 < a.stride) (m : Progression) :
    deletedSum a m =
      (((lanePositions a).filter (fun p => contains m p)).map (fun p => laneValAt a p)).sum := by
  let o := intersection (positions a) m
  have hostep : 0 < o.step := by dsimp [o]; exact intersection_step_pos (positions a) m
  have hnodO : (progVals o).Nodup := progVals_nodup o hostep
  have hposnod : (lanePositions a).Nodup := by
    unfold lanePositions
    apply nodup_map_of_injective
    · intro x hx y hy hxy
      have hmul : x * a.stride = y * a.stride := by omega
      exact Nat.eq_of_mul_eq_mul_left ha (by simpa [Nat.mul_comm] using hmul)
    · exact List.nodup_range
  have hfilternod : ((lanePositions a).filter (fun p => contains m p)).Nodup :=
    nodup_filter (lanePositions a) hposnod (fun p => contains m p)
  have hperm : List.Perm (progVals o) ((lanePositions a).filter (fun p => contains m p)) := by
    apply perm_of_nodup_mem _ _ hnodO hfilternod
    intro p
    rw [← contains_iff_progVals o p]
    rw [List.mem_filter]
    rw [mem_lanePositions_iff]
    dsimp [o]
    rw [intersection_contains]
  have hsumperm : ((progVals o).map (fun p => laneValAt a p)).sum =
      (((lanePositions a).filter (fun p => contains m p)).map (fun p => laneValAt a p)).sum := by
    exact perm_sum_eq (List.Perm.map (fun p => laneValAt a p) hperm)
  by_cases hn0 : o.n = 0
  · have hlen0 : ((lanePositions a).filter (fun p => contains m p)).length = 0 := by
      rw [← hperm.length_eq]
      simp [progVals, hn0]
    have hnil : (lanePositions a).filter (fun p => contains m p) = [] :=
      List.length_eq_zero_iff.mp hlen0
    simp [hnil, deletedSum, o, hn0, tri, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  · have hnpos : 0 < o.n := by omega
    have hlo_mem : o.lo ∈ progVals o := by
      unfold progVals
      rw [List.mem_map]
      exact ⟨0, by simpa using hnpos, by simp⟩
    have hlo_contains : contains o o.lo = true := (contains_iff_progVals o o.lo).mpr hlo_mem
    have hlo_pos : contains (positions a) o.lo = true := by
      dsimp [o] at hlo_contains
      exact (intersection_contains (positions a) m o.lo).mp hlo_contains |>.1
    have hlo_le : (a.start : Int) ≤ o.lo := by
      have hb := (contains_bounds (positions a) o.lo hlo_pos).1
      simpa [positions] using hb
    have hdlo : (a.stride : Int) ∣ o.lo - (a.start : Int) := by
      have hd := contains_dvd (positions a) o.lo hlo_pos
      simpa [positions] using hd
    have hmap : (progVals o).map (fun p => laneValAt a p) =
        (List.range o.n).map (fun k : Nat => firstAt a o + (k : Int) * slopeAt a o) := by
      unfold progVals
      rw [List.map_map]
      simp only [Function.comp_def]
      apply List.map_congr_left
      intro k hk
      by_cases hk0 : k = 0
      · subst k
        simp [firstAt_eq_laneValAt]
      · have hm0 : m.step ≠ 0 := by
          intro hmz
          have hnon : o.n ≤ 1 := by
            rcases m with ⟨mlo, mst, mn⟩
            simp at hmz
            subst mst
            by_cases hle : o.n ≤ 1
            · exact hle
            · have hn2 : 2 ≤ o.n := by omega
              have hmem0 : o.lo ∈ progVals o := by
                unfold progVals
                rw [List.mem_map]
                exact ⟨0, by simpa using (show 0 < o.n by omega), by simp⟩
              have hmem1 : o.lo + (o.step : Int) ∈ progVals o := by
                unfold progVals
                rw [List.mem_map]
                exact ⟨1, by simpa using (Nat.lt_of_succ_le hn2), by simp⟩
              have hc0 : contains o o.lo = true := (contains_iff_progVals o o.lo).mpr hmem0
              have hc1 : contains o (o.lo + (o.step : Int)) = true :=
                (contains_iff_progVals o (o.lo + (o.step : Int))).mpr hmem1
              have hm0c : contains ⟨mlo, 0, mn⟩ o.lo = true := by
                have hh := (intersection_contains (positions a) ⟨mlo, 0, mn⟩ o.lo).mp
                  (by simpa [o] using hc0)
                exact hh.2
              have hm1c : contains ⟨mlo, 0, mn⟩ (o.lo + (o.step : Int)) = true := by
                have hh := (intersection_contains (positions a) ⟨mlo, 0, mn⟩
                  (o.lo + (o.step : Int))).mp (by simpa [o] using hc1)
                exact hh.2
              have hv0 := (contains_const_iff mlo mn o.lo).mp hm0c
              have hv1 := (contains_const_iff mlo mn (o.lo + (o.step : Int))).mp hm1c
              have hopos : (0 : Int) < o.step := by exact_mod_cast hostep
              omega
          have hklt : k < o.n := List.mem_range.mp hk
          omega
        have hmpos : 0 < m.step := Nat.pos_of_ne_zero hm0
        have hd := (inter_step_dvd (positions a) m (by simpa [positions] using ha) hmpos
          (by dsimp [o] at hn0; exact hn0)).1
        have hstepdiv : a.stride ∣ o.step := by simpa [o, positions] using hd
        exact laneValAt_progress a ha o hdlo hstepdiv k
    rw [← hsumperm, hmap, sum_range_linear]
    rfl

theorem lane_delete_sum (a : Lane) (ha : 0 < a.stride) (m : Progression) :
    (((lanePositions a).filter (fun p => !contains m p)).map (fun p => laneValAt a p)).sum =
      partialSum a a.n - deletedSum a m := by
  have htot : ((lanePositions a).map (fun p => laneValAt a p)).sum = partialSum a a.n := by
    unfold lanePositions
    rw [List.map_map]
    change ((List.range a.n).map (fun i : Nat => laneValAt a (a.start + i * a.stride : Nat))).sum = partialSum a a.n
    have hval : (List.range a.n).map (fun i : Nat => laneValAt a (a.start + i * a.stride : Nat)) =
        (List.range a.n).map (fun i : Nat => a.base + (i : Int) * a.step) := by
      apply List.map_congr_left
      intro i hi
      exact lanePositions_snd_value a ha i
    rw [hval]
    rw [partialSum_eq_sum]
  have hpart : ((lanePositions a).map (fun p => laneValAt a p)).sum =
      (((lanePositions a).filter (fun p => contains m p)).map (fun p => laneValAt a p)).sum +
      (((lanePositions a).filter (fun p => !contains m p)).map (fun p => laneValAt a p)).sum := by
    induction (lanePositions a) with
    | nil => simp
    | cons x xs ih =>
        by_cases h : contains m x <;> simp [h, ih] <;> omega
  rw [htot] at hpart
  rw [deletedSum_eq_sum a ha m]
  omega

theorem lanePoints_filter_sum (a : Lane) (ha : 0 < a.stride) (m : Progression) :
    (((lanePoints a).filter (fun r => !contains m (r.1 : Int))).map Prod.snd).sum =
      (((lanePositions a).filter (fun p => !contains m p)).map (fun p => laneValAt a p)).sum := by
  unfold lanePoints lanePositions
  induction (List.range a.n) with
  | nil => simp
  | cons i is ih =>
      simp only [List.map_cons, List.filter_cons, List.sum_cons]
      have hval : laneValAt a (a.start + i * a.stride : Nat) = a.base + (i : Int) * a.step :=
        lanePositions_snd_value a ha i
      have hval' : laneValAt a ((a.start : Int) + (i : Int) * (a.stride : Int)) =
          a.base + (i : Int) * a.step := by
        simpa [Int.natCast_add, Int.natCast_mul] using hval
      by_cases h : contains m ((a.start : Int) + (i : Int) * (a.stride : Int)) <;>
        simp [h, ih, hval', Int.natCast_add, Int.natCast_mul]

theorem lanePoints_inner_sum (a b : Lane) (ha : 0 < a.stride) (hbs : 0 < b.stride) :
    ((lanePoints a).map (fun r => ((List.range b.n).map (fun i : Nat =>
      if r.1 == b.start + i * b.stride then r.2 * (b.base + b.step * (i : Int)) else 0)).sum)).sum =
    (((lanePositions a).filter (fun p => contains (positions b) p)).map
      (fun p => laneValAt a p * laneValAt b p)).sum := by
  unfold lanePoints lanePositions
  rw [sum_filter_eq_sum_ite]
  rw [List.map_map, List.map_map]
  apply congrArg List.sum
  apply List.map_congr_left
  intro i hi
  change ((List.range b.n).map (fun j : Nat =>
      if a.start + i * a.stride == b.start + j * b.stride then
        (a.base + (i : Int) * a.step) * (b.base + b.step * (j : Int)) else 0)).sum =
    if contains (positions b) ((a.start + i * a.stride : Nat) : Int) then
      laneValAt a ((a.start + i * a.stride : Nat) : Int) *
        laneValAt b ((a.start + i * a.stride : Nat) : Int) else 0
  have hi' : i < a.n := List.mem_range.mp hi
  have hpoint := lane_inner_sum b hbs (a.start + i * a.stride) (a.base + (i : Int) * a.step)
  rw [hpoint]
  have hval : laneValAt a ((a.start + i * a.stride : Nat) : Int) = a.base + (i : Int) * a.step :=
    lanePositions_snd_value a ha i
  rw [hval]

theorem aligned_eq_sum (a b : Lane) (ha : 0 < a.stride) (hbs : 0 < b.stride) :
    aligned a b =
      (((lanePositions a).filter (fun p => contains (positions b) p)).map
        (fun p => laneValAt a p * laneValAt b p)).sum := by
  let o := intersection (positions a) (positions b)
  have hostep : 0 < o.step := by dsimp [o]; exact intersection_step_pos (positions a) (positions b)
  have hnodO : (progVals o).Nodup := progVals_nodup o hostep
  have hposnod : (lanePositions a).Nodup := by
    unfold lanePositions
    apply nodup_map_of_injective
    · intro x hx y hy hxy
      have hmul : x * a.stride = y * a.stride := by omega
      exact Nat.eq_of_mul_eq_mul_left ha (by simpa [Nat.mul_comm] using hmul)
    · exact List.nodup_range
  have hfilternod : ((lanePositions a).filter (fun p => contains (positions b) p)).Nodup :=
    nodup_filter (lanePositions a) hposnod (fun p => contains (positions b) p)
  have hperm : List.Perm (progVals o)
      ((lanePositions a).filter (fun p => contains (positions b) p)) := by
    apply perm_of_nodup_mem _ _ hnodO hfilternod
    intro p
    rw [← contains_iff_progVals o p]
    rw [List.mem_filter]
    rw [mem_lanePositions_iff]
    dsimp [o]
    rw [intersection_contains]
  have hsumperm : ((progVals o).map (fun p => laneValAt a p * laneValAt b p)).sum =
      (((lanePositions a).filter (fun p => contains (positions b) p)).map
        (fun p => laneValAt a p * laneValAt b p)).sum := by
    exact perm_sum_eq (List.Perm.map (fun p => laneValAt a p * laneValAt b p) hperm)
  by_cases hn0 : o.n = 0
  · have hlen0 : ((lanePositions a).filter (fun p => contains (positions b) p)).length = 0 := by
      rw [← hperm.length_eq]
      simp [progVals, hn0]
    have hnil : (lanePositions a).filter (fun p => contains (positions b) p) = [] :=
      List.length_eq_zero_iff.mp hlen0
    simp [hnil, aligned, o, hn0, tri, squares, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  · have hnpos : 0 < o.n := by omega
    have hlo_mem : o.lo ∈ progVals o := by
      unfold progVals
      rw [List.mem_map]
      exact ⟨0, by simpa using hnpos, by simp⟩
    have hlo_contains : contains o o.lo = true := (contains_iff_progVals o o.lo).mpr hlo_mem
    have hlo_common : contains (positions a) o.lo = true ∧ contains (positions b) o.lo = true := by
      dsimp [o] at hlo_contains
      exact (intersection_contains (positions a) (positions b) o.lo).mp hlo_contains
    have hlo_a : (a.start : Int) ≤ o.lo := by
      have hb := (contains_bounds (positions a) o.lo hlo_common.1).1
      simpa [positions] using hb
    have hdlo_a : (a.stride : Int) ∣ o.lo - (a.start : Int) := by
      have hv := contains_dvd (positions a) o.lo hlo_common.1
      simpa [positions] using hv
    have hdlo_b : (b.stride : Int) ∣ o.lo - (b.start : Int) := by
      have hv := contains_dvd (positions b) o.lo hlo_common.2
      simpa [positions] using hv
    have hd := inter_step_dvd (positions a) (positions b)
      (by simpa [positions] using ha) (by simpa [positions] using hbs)
      (by simpa [o] using hn0)
    have hdiv_a : a.stride ∣ o.step := by simpa [o, positions] using hd.1
    have hdiv_b : b.stride ∣ o.step := by simpa [o, positions] using hd.2
    have hmap : (progVals o).map (fun p => laneValAt a p * laneValAt b p) =
        (List.range o.n).map (fun k : Nat =>
          (firstAt a o + (k : Int) * slopeAt a o) * (firstAt b o + (k : Int) * slopeAt b o)) := by
      unfold progVals
      rw [List.map_map]
      simp only [Function.comp_def]
      apply List.map_congr_left
      intro k hk
      change laneValAt a (o.lo + (k : Int) * (o.step : Int)) *
          laneValAt b (o.lo + (k : Int) * (o.step : Int)) =
        (firstAt a o + (k : Int) * slopeAt a o) *
          (firstAt b o + (k : Int) * slopeAt b o)
      rw [laneValAt_progress a ha o hdlo_a hdiv_a k,
          laneValAt_progress b hbs o hdlo_b hdiv_b k]
    rw [← hsumperm, hmap, sum_range_quadratic]
    unfold aligned
    dsimp [o]

theorem lane_aligned (a b : Lane) (ha : 0 < a.stride) (hbs : 0 < b.stride) :
    ((lanePoints a).map (fun r => ((List.range b.n).map (fun i : Nat =>
      if r.1 == b.start + i * b.stride then r.2 * (b.base + b.step * (i : Int)) else 0)).sum)).sum =
      aligned a b := by
  rw [lanePoints_inner_sum a b ha hbs]
  exact (aligned_eq_sum a b ha hbs).symm

theorem lanePoints_keep_sum (a : Lane) (ha : 0 < a.stride) (m : Progression) :
    ((lanePoints a).map (fun r => if !contains m (r.1 : Int) then r.2 else 0)).sum =
      partialSum a a.n - deletedSum a m := by
  rw [← sum_filter_eq_sum_ite]
  rw [lanePoints_filter_sum a ha m]
  exact lane_delete_sum a ha m

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_83e5f17a0b
