import TinylambOpt.ResearchProofs.SharedPairs.Pair_24c46d0fee
import TinylambOpt.ResearchProofs.SharedPairs.Pair_960149f8b0
import TinylambOpt.ResearchProofs.SharedPairs.Pair_c7ee8ca54f
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

open TinylambOpt.ResearchProofs.SharedPairs.Pair_24c46d0fee.V1 (wlanes_sum wlanes_sum_nat wstriped wstriped_nat)

open TinylambOpt.ResearchProofs.SharedPairs.Pair_960149f8b0.V1 (wrows)

open TinylambOpt.ResearchProofs.SharedPairs.Pair_c7ee8ca54f.V1 (bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem contains_values_iff countP_eq_sum count_affine_ne count_eq_one_of_mem_nodup count_take_get deletedSum_of_n_zero div_eq_one_of_bounds even_or_odd filter_map_eq_map_filter first_le_of_congruence first_root_dvd intersection_contains intersection_step_pos joinCount_const lane_n_eq lane_step_zero list_map_append list_sum_append_int list_sum_perm mem_of_bounds_dvd mem_progVals mod_step_count nodup_filter_bool partialSum_const_aux partialSum_eq_sum partialSum_of_n_zero partialSum_succ period_dvd_delta perm_progVals_intersection progMem progVal progVals progVals_nodup progVals_nodup_aux range_filter_mod_eq range_succ_map' range_succ_map_sum reduced_coprime root_dvd span_contains_iff squares_succ stripedValue stripedValue_residue striped_sum striped_sum_nat striped_sum_partition striped_sum_partition_nat succ_div_step succ_mod_step sum_eq_single sum_filter_map_snd_eq sum_ite_contains sum_map_zero sum_map_zero_nat sum_not_contains sum_progVals_filter sum_range_add sum_range_const_nat sum_range_get_count sum_range_ite_nat sum_range_mul_const sum_range_trunc sum_range_trunc_int sum_update sum_update_nat tri_succ wlanes_zero wlanes_zero_nat wmake)

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `WrappingSequence.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
- `WrappingSequence.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.WrappingSequenceDeleteProgressionAndResidueJoin

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence

-- =====================================================================
-- Finite-progression foundations (adapted from the verified sibling
-- proof in ResearchProofs/Atlas/EncodedPages4.lean).
-- =====================================================================






























-- Striped-page decomposition helpers (adapted from Atlas_EncodedPages_G2).






























-- =====================================================================
-- WrappingSequence goals
-- =====================================================================

namespace GoalProofs

open TinylambOpt.ResearchGoals.Atlas.EncodedPages




end GoalProofs

namespace GoalProofs

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence





















end GoalProofs

namespace GoalProofs

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence




theorem sound_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence.ResidueJoin.Goal := by
  intro c b
  rw [wstriped_nat c (fun v => (List.range b.n).countP
    (fun k : Nat => v == b.base + b.step * (k : Int)))]
  rw [wlanes_sum_nat c (fun a => joinCount a b)
    (wlanes_zero_nat c (fun a => joinCount a b) (by
      intro a ha
      have hvn : (values a).n = 0 := by dsimp [values]; exact ha
      have hinter : intersection (values a) (values b) = ⟨0, 1, 0⟩ := by
        unfold intersection
        rw [if_pos (by simp [hvn])]
        rfl
      unfold joinCount
      rw [hinter]
      simp))]

  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  have hrp : r < width c := List.mem_range.mp hr
  let K := (c.n - r + width c - 1) / width c
  let cnt := (List.range b.n).countP (fun k : Nat =>
    c.base + c.step * (r : Int) == b.base + b.step * (k : Int))
  rw [show ((List.range K).map (fun q : Nat => (List.range b.n).countP
      (fun k : Nat => c.base + c.step * (r : Int) == b.base + b.step * (k : Int)))).sum =
      K * cnt by simpa [cnt] using (sum_range_const_nat K cnt)]
  rw [joinCount_const (lane c.n r (width c) (c.base + c.step * (r : Int)) 0)
    (lane_step_zero c r) b]
  rw [lane_n_eq]
  simp [K, cnt, lane]

theorem sound_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence.DeleteProgression.Goal := by
  intro c mask
  rw [sum_filter_map_snd_eq (rows layout c) mask]
  rw [wstriped c (fun i v => if !contains mask i then v else 0)]
  rw [wlanes_sum c (fun a => partialSum a a.n - deletedSum a mask)
    (wlanes_zero c (fun a => partialSum a a.n - deletedSum a mask) (by
      intro a ha
      rw [partialSum_of_n_zero a ha, deletedSum_of_n_zero a mask ha]
      simp))]

  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  have hrp : r < width c := List.mem_range.mp hr
  let K := (c.n - r + width c - 1) / width c
  let v := c.base + c.step * (r : Int)
  let a : Lane := lane c.n r (width c) v 0
  have ha_n : a.n = K := by dsimp [a, K]; exact lane_n_eq c r
  have hp_pos : 0 < (positions a).step := by dsimp [a, positions, lane]; dsimp [width]; omega
  have hposvals : progVals (positions a) = ((List.range K).map (fun q : Nat => (r + q * width c : Nat))).map (fun x : Nat => (x : Int)) := by
    dsimp [progVals, positions, a, K]
    simp [lane]
  have hcnt : ((progVals (positions a)).filter (contains mask)).length =
      (List.range K).countP (fun q : Nat => contains mask (r + q * width c)) := by
    rw [hposvals]
    rw [filter_map_eq_map_filter (fun x : Nat => (x : Int))
      ((List.range K).map (fun q : Nat => r + q * width c)) (contains mask)]
    simp only [List.length_map]
    rw [filter_map_eq_map_filter (fun q : Nat => r + q * width c) (List.range K)
      (fun x : Nat => contains mask (x : Int))]
    simp only [List.length_map]
    rw [List.countP_eq_length_filter]
    apply congrArg List.length
    apply List.filter_congr
    intro q hq
    simp
  have hoverlap : (intersection (positions a) mask).n =
      (List.range K).countP (fun q : Nat => contains mask (r + q * width c)) := by
    have hperm := perm_progVals_intersection (positions a) mask hp_pos
    have hlen : (intersection (positions a) mask).n =
        ((progVals (positions a)).filter (contains mask)).length := by
      simpa [progVals] using hperm.length_eq
    rw [hlen, hcnt]
  have hpsum : partialSum a a.n = (K : Int) * v := by
    rw [ha_n]
    dsimp [a]
    exact partialSum_const_aux (c.base + c.step * (r : Int)) 0 rfl K
  have hdsum : deletedSum a mask = ((intersection (positions a) mask).n : Int) * v := by
    unfold deletedSum
    dsimp only
    have hfa : firstAt a (intersection (positions a) mask) = v := by
      unfold firstAt
      change v + (((intersection (positions a) mask).lo - (r : Int)) / (width c : Int)) * 0 = v
      simp
    have hsa : slopeAt a (intersection (positions a) mask) = 0 := by
      unfold slopeAt
      change (((intersection (positions a) mask).step / width c : Nat) : Int) * 0 = 0
      simp
    rw [hfa, hsa]
    grind
  change ((List.range K).map (fun q : Nat => if !contains mask (r + q * width c) then v else 0)).sum = _
  rw [show ((List.range K).map (fun q : Nat => if !contains mask (r + q * width c) then v else 0)).sum =
      v * ((K : Int) - ((List.range K).countP (fun q : Nat => contains mask (r + q * width c)) : Int)) by
        simpa [Int.natCast_add, Int.natCast_mul, v, K] using
          (sum_not_contains v mask (width c) r K)]
  rw [hpsum, hdsum, hoverlap]
  simp [a, v]
  grind

end GoalProofs


end TinylambOpt.ResearchProofs.Atlas.EncodedPages.WrappingSequenceDeleteProgressionAndResidueJoin
