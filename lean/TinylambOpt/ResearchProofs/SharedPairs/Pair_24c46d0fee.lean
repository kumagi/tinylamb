import TinylambOpt.ResearchProofs.SharedPairs.Pair_960149f8b0
import TinylambOpt.ResearchProofs.SharedPairs.Pair_c7ee8ca54f
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_24c46d0fee
open TinylambOpt.ResearchProofs.SharedPairs.Pair_960149f8b0.V1 (wrows)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c7ee8ca54f.V1 (bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem contains_values_iff countP_eq_sum count_affine_ne count_eq_one_of_mem_nodup count_take_get deletedSum_of_n_zero div_eq_one_of_bounds even_or_odd filter_map_eq_map_filter first_le_of_congruence first_root_dvd intersection_contains intersection_step_pos joinCount_const lane_n_eq lane_step_zero list_map_append list_sum_append_int list_sum_perm mem_of_bounds_dvd mem_progVals mod_step_count nodup_filter_bool partialSum_const_aux partialSum_eq_sum partialSum_of_n_zero partialSum_succ period_dvd_delta perm_progVals_intersection progMem progVal progVals progVals_nodup progVals_nodup_aux range_filter_mod_eq range_succ_map' range_succ_map_sum reduced_coprime root_dvd span_contains_iff squares_succ stripedValue stripedValue_residue striped_sum striped_sum_nat striped_sum_partition striped_sum_partition_nat succ_div_step succ_mod_step sum_eq_single sum_filter_map_snd_eq sum_ite_contains sum_map_zero sum_map_zero_nat sum_not_contains sum_progVals_filter sum_range_add sum_range_const_nat sum_range_get_count sum_range_ite_nat sum_range_mul_const sum_range_trunc sum_range_trunc_int sum_update sum_update_nat tri_succ wlanes_zero wlanes_zero_nat wmake)
open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence

namespace V1
theorem wstriped (c : Config) (g : Nat → Int → Int) :
    ((rows layout c).map (fun r => g r.1 r.2)).sum =
      ((List.range (width c)).map (fun r =>
        ((List.range ((c.n - r + width c - 1) / width c)).map (fun q : Nat =>
          g (r + q * width c) (c.base + c.step * (r : Int)))).sum)).sum := by
  let p := width c
  have hp : 0 < p := by dsimp [p, width]; omega
  rw [wrows]
  simp only [List.map_map]
  change ((List.range c.n).map (fun i : Nat => g i (c.base + c.step * (i % p : Nat)))).sum = _
  have hsv : ∀ i : Nat, g i (stripedValue p (wmake c) i) = g i (c.base + c.step * (i % p : Nat)) := by
    intro i
    simp [stripedValue, wmake, p]
  rw [← show ((List.range c.n).map (fun i : Nat => g i (stripedValue p (wmake c) i))).sum =
      ((List.range c.n).map (fun i : Nat => g i (c.base + c.step * (i % p : Nat)))).sum by
        apply congrArg List.sum
        apply List.map_congr_left
        intro i hi
        exact hsv i]
  rw [striped_sum p hp c.n (wmake c) g]
  simp [wmake, p]

theorem wstriped_nat (c : Config) (g : Int → Nat) :
    ((rows layout c).map (fun r => g r.2)).sum =
      ((List.range (width c)).map (fun r =>
        ((List.range ((c.n - r + width c - 1) / width c)).map (fun _ : Nat =>
          g (c.base + c.step * (r : Int)))).sum)).sum := by
  let p := width c
  have hp : 0 < p := by dsimp [p, width]; omega
  rw [wrows]
  simp only [List.map_map]
  change ((List.range c.n).map (fun i : Nat => g (c.base + c.step * (i % p : Nat)))).sum = _
  have hsv : ∀ i : Nat, g (stripedValue p (wmake c) i) = g (c.base + c.step * (i % p : Nat)) := by
    intro i
    simp [stripedValue, wmake, p]
  rw [← show ((List.range c.n).map (fun i : Nat => g (stripedValue p (wmake c) i))).sum =
      ((List.range c.n).map (fun i : Nat => g (c.base + c.step * (i % p : Nat)))).sum by
        apply congrArg List.sum
        apply List.map_congr_left
        intro i hi
        exact hsv i]
  rw [striped_sum_nat p hp c.n (wmake c) g]
  simp [wmake, p]

theorem wlanes_sum (c : Config) (F : Lane → Int)
    (hz : ∀ r, r < width c → min (width c) c.n ≤ r →
      F (lane c.n r (width c) (c.base + c.step * (r : Int)) 0) = 0) :
    ((layout.lanes c).map F).sum =
      ((List.range (width c)).map (fun r : Nat =>
        F (lane c.n r (width c) (c.base + c.step * (r : Int)) 0))).sum := by
  let K := min (width c) c.n
  have hk : K ≤ width c := Nat.min_le_left _ _
  have hl : layout.lanes c = (List.range K).map (fun r : Nat =>
      lane c.n r (width c) (c.base + c.step * (r : Int)) 0) := by
    dsimp [K]
    simp [layout, striped]
  rw [hl]
  simp only [List.map_map, Function.comp_apply]
  change ((List.range K).map (fun r : Nat => F (lane c.n r (width c) (c.base + c.step * (r : Int)) 0))).sum =
    ((List.range (width c)).map (fun r : Nat => F (lane c.n r (width c) (c.base + c.step * (r : Int)) 0))).sum
  symm
  rw [← sum_range_trunc_int (fun r : Nat => F (lane c.n r (width c) (c.base + c.step * (r : Int)) 0)) K (width c) hk]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  have hrw : r < width c := List.mem_range.mp hr
  by_cases hrk : r < K
  · simp [hrk]
  · simp [hrk]
    exact hz r hrw (by dsimp [K] at hrk ⊢; omega)

theorem wlanes_sum_nat (c : Config) (F : Lane → Nat)
    (hz : ∀ r, r < width c → min (width c) c.n ≤ r →
      F (lane c.n r (width c) (c.base + c.step * (r : Int)) 0) = 0) :
    ((layout.lanes c).map F).sum =
      ((List.range (width c)).map (fun r : Nat =>
        F (lane c.n r (width c) (c.base + c.step * (r : Int)) 0))).sum := by
  let K := min (width c) c.n
  have hk : K ≤ width c := Nat.min_le_left _ _
  have hl : layout.lanes c = (List.range K).map (fun r : Nat =>
      lane c.n r (width c) (c.base + c.step * (r : Int)) 0) := by
    dsimp [K]
    simp [layout, striped]
  rw [hl]
  simp only [List.map_map, Function.comp_apply]
  change ((List.range K).map (fun r : Nat => F (lane c.n r (width c) (c.base + c.step * (r : Int)) 0))).sum =
    ((List.range (width c)).map (fun r : Nat => F (lane c.n r (width c) (c.base + c.step * (r : Int)) 0))).sum
  symm
  rw [← sum_range_trunc (fun r : Nat => F (lane c.n r (width c) (c.base + c.step * (r : Int)) 0)) K (width c) hk]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  have hrw : r < width c := List.mem_range.mp hr
  by_cases hrk : r < K
  · simp [hrk]
  · simp [hrk]
    exact hz r hrw (by dsimp [K] at hrk ⊢; omega)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_24c46d0fee
