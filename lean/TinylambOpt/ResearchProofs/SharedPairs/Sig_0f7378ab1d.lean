import TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_c7ee8ca54f
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Sig_0f7378ab1d
open TinylambOpt.ResearchProofs.SharedPairs.Pair_c7ee8ca54f.V1 (bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem count_eq_one_of_mem_nodup div_eq_one_of_bounds first_le_of_congruence first_root_dvd intersection_contains intersection_step_pos list_sum_perm mem_of_bounds_dvd mem_progVals mod_step_count nodup_filter_bool partialSum_eq_sum partialSum_succ period_dvd_delta perm_progVals_intersection progMem progVal progVals progVals_nodup progVals_nodup_aux range_filter_mod_eq reduced_coprime root_dvd span_contains_iff squares_succ stripedValue stripedValue_residue striped_sum striped_sum_nat striped_sum_partition striped_sum_partition_nat succ_div_step succ_mod_step sum_map_zero sum_map_zero_nat sum_progVals_filter sum_range_const_nat sum_range_ite_nat sum_range_trunc sum_update sum_update_nat tri_succ)
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
theorem sum_affine (n : Nat) (y dy : Int) :
    ((List.range n).map (fun k : Nat => y + (k : Int) * dy)).sum = (n : Int) * y + tri n * dy := by
  induction n with
  | zero => simp [tri, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  | succ n ih =>
      rw [show n + 1 = Nat.succ n by omega, List.range_succ, List.map_append, List.sum_append]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
      rw [ih, tri_succ]
      grind

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Sig_0f7378ab1d
