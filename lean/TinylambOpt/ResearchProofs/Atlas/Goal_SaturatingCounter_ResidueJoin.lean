import TinylambOpt.ResearchProofs.SharedPairs.Pair_ed19e0841d
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `SaturatingCounter.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

namespace TinylambOpt.ResearchProofs.Atlas.Goal_SaturatingCounter_ResidueJoin
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ed19e0841d.V1 (ModEq bezout_coprime_unit bezout_correct contains_iff_index contains_index_inj contains_of_mod_bounds contains_zero countP_range_const countP_range_eq_one_of_inj count_common_prog count_lane_eq_count_prog count_value_lane crt_root dvd_gap_of_common emod_eq_of_modeq filterMap_some_eq_map gcd_div_coprime intersection_eq_empty_of_gap intersection_eq_formula intersection_mem_spec intersection_step_pos lane_join lane_value_injective lane_values_idx lane_values_perm map_countP_comp modeq_add modeq_emod modeq_lcm modeq_mul_left modeq_of_contains modeq_of_dvd_mod modeq_of_dvd_sub modeq_of_emod_eq modeq_symm modeq_trans nodup_map_of_injective period_eq_lcm prog_value_injective range_split rows_saturating_split_gt rows_saturating_split_le sum_if_eq_countP sum_if_int_eq_nat sum_ite_nat_as_int sum_map_zero_int sum_ofNat_map sum_range_const_int values_lane_idx)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.SaturatingCounter

set_option maxHeartbeats 0
set_option maxRecDepth 10000


















































theorem sound_SaturatingCounter_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.SaturatingCounter.ResidueJoin.Goal := by
  intro c b
  classical
  have hInt : ((rows layout c).map (fun r => Int.ofNat ((List.range b.n).countP
      (fun (i : Nat) => r.2 == b.base + b.step * (i : Int))))).sum =
      ((layout.lanes c).map (fun a => Int.ofNat (joinCount a b))).sum := by
    by_cases h : c.split ≤ c.n
    · rw [rows_saturating_split_le c h]
      simp only [List.map_append, List.sum_append]
      rw [List.map_map, List.map_map]
      rw [map_countP_comp (List.range c.split) (fun i => (i, c.base + c.step * (i : Int))) b]
      rw [map_countP_comp (List.range (c.n - c.split))
        (fun k => (c.split + k, c.base + c.step * (c.split : Int))) b]
      have hA : span c 0 c.split c.base c.step = ⟨0, 1, c.split, c.base, c.step⟩ := by
        simp [span, lane, h]
      have hB : span c c.split c.n (c.base + c.step * c.split) 0 =
          ⟨c.split, 1, c.n - c.split, c.base + c.step * c.split, 0⟩ := by
        simp [span, lane]
      simp [layout, hA, hB]
      have hjA := lane_join ⟨0, 1, c.split, c.base, c.step⟩ b
      change ((List.range c.split).map (fun (i : Nat) => Int.ofNat ((List.range b.n).countP
        (fun (j : Nat) => c.base + c.step * (i : Int) == b.base + b.step * (j : Int))))).sum =
        Int.ofNat (joinCount ⟨0, 1, c.split, c.base, c.step⟩ b) at hjA
      have hjB := lane_join ⟨c.split, 1, c.n - c.split, c.base + c.step * c.split, 0⟩ b
      change ((List.range (c.n - c.split)).map (fun (i : Nat) => Int.ofNat ((List.range b.n).countP
        (fun (j : Nat) => (c.base + c.step * (c.split : Int)) + 0 * (i : Int) ==
          b.base + b.step * (j : Int))))).sum =
        Int.ofNat (joinCount ⟨c.split, 1, c.n - c.split, c.base + c.step * c.split, 0⟩ b) at hjB
      have hjB' : ((List.range (c.n - c.split)).map (fun (i : Nat) => Int.ofNat ((List.range b.n).countP
          (fun (j : Nat) => c.base + c.step * (c.split : Int) == b.base + b.step * (j : Int))))).sum =
        Int.ofNat (joinCount ⟨c.split, 1, c.n - c.split, c.base + c.step * c.split, 0⟩ b) := by
        rw [← hjB]
        apply congrArg List.sum
        apply List.map_congr_left
        intro i hi
        congr 1
        apply List.countP_congr
        intro j hj
        simp
      change ((List.range c.split).map (fun (i : Nat) => Int.ofNat ((List.range b.n).countP
        (fun (j : Nat) => c.base + c.step * (i : Int) == b.base + b.step * (j : Int))))).sum +
        ((List.range (c.n - c.split)).map (fun (i : Nat) => Int.ofNat ((List.range b.n).countP
          (fun (j : Nat) => c.base + c.step * (c.split : Int) == b.base + b.step * (j : Int))))).sum =
        Int.ofNat (joinCount ⟨0, 1, c.split, c.base, c.step⟩ b) +
        Int.ofNat (joinCount ⟨c.split, 1, c.n - c.split, c.base + c.step * c.split, 0⟩ b)
      rw [hjA, hjB']
    · have hgt : c.n < c.split := by omega
      rw [rows_saturating_split_gt c hgt]
      rw [List.map_map]
      rw [map_countP_comp (List.range c.n) (fun i => (i, c.base + c.step * (i : Int))) b]
      have hmin : min c.n c.split = c.n := Nat.min_eq_left (Nat.le_of_lt hgt)
      have hsub : c.n - c.split = 0 := by omega
      have hA : span c 0 c.split c.base c.step = ⟨0, 1, c.n, c.base, c.step⟩ := by
        simp [span, lane, hmin]
      have hB : span c c.split c.n (c.base + c.step * c.split) 0 =
          ⟨c.split, 1, 0, c.base + c.step * c.split, 0⟩ := by
        simp [span, lane, hsub]
      simp [layout, hA, hB]
      have hz : joinCount ⟨c.split, 1, 0, c.base + c.step * c.split, 0⟩ b = 0 := by
        simp [joinCount, intersection]
      rw [hz]
      simp [hmin]
      have hjA := lane_join ⟨0, 1, c.n, c.base, c.step⟩ b
      change ((List.range c.n).map (fun (i : Nat) => Int.ofNat ((List.range b.n).countP
        (fun (j : Nat) => c.base + c.step * (i : Int) == b.base + b.step * (j : Int))))).sum =
        Int.ofNat (joinCount ⟨0, 1, c.n, c.base, c.step⟩ b) at hjA
      omega
  rw [sum_ofNat_map, sum_ofNat_map] at hInt
  exact Int.ofNat_inj.mp hInt

end TinylambOpt.ResearchProofs.Atlas.Goal_SaturatingCounter_ResidueJoin
