import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `PeriodicPatch.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PeriodicPatch_SliceState
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (beforePos_lane_eq_count choose2_succ countP_eq_sum decide_eq_of_iff div_eq_one_of_bounds filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_map_pair_range lanePoints lane_value_of_striped list_sum_perm map_congr map_pair_filter mod_step_count partialSum_eq_sum partialSum_succ range_count_between range_count_lt range_filterMap_all range_filter_eq_out range_filter_eq_singleton range_filter_mod_singleton range_succ_map_sum range_sum_between residue_count_eq_zero_of_ge residue_count_succ residue_lt_of_count residue_partition_count_range residue_partition_sum residue_partition_sum_range stripedSlice succ_div_step succ_mod_step sum_congr_int sum_const_one_range sum_ite_filter sum_map_add_int sum_map_le sum_map_mul_int sum_map_sub sum_map_sub_nat sum_map_zero_nat sum_natCast_eq' sum_range_const_nat sum_range_ite_nat tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.PeriodicPatch

/-! Generic list helpers, lane prefix sums, modular residue partitions and the
    striped-slice identity.  The TriangleWave page is striped with period
    `2 * width c` and its lanes are constant-value residue lanes, so the
    generic striped-slice lemma applies directly. -/






















/-! ## Lane slices -/




























theorem sound_PeriodicPatch_SliceState : PeriodicPatch.SliceState.Goal := by
  intro c lo hi hle
  dsimp
  let p := width c
  have hp : 0 < p := by dsimp [p, width]; omega
  let make : Nat → Int × Int := fun r =>
    (c.base + c.step * (r : Int) + (if r == 0 then c.bias else 0), c.step * width c)
  let f : Nat → Int := fun i =>
    c.base + c.step * (i : Int) + (if i % width c == 0 then c.bias else 0)
  have hval : ∀ i, f i = (make (i % p)).1 + (make (i % p)).2 * ((i / p : Nat) : Int) := by
    intro i
    have hpart : c.step * (i : Int) =
        c.step * ((i : Int) % (width c : Int)) +
          (c.step * (width c : Int)) * ((i : Int) / (width c : Int)) := by
      have hdecomp : (i : Int) = (i : Int) / (width c : Int) * (width c : Int) +
          (i : Int) % (width c : Int) :=
        (Int.ediv_mul_add_emod (i : Int) (width c : Int)).symm
      rw [hdecomp, Int.mul_add]
      grind
    dsimp [f, make, p]
    rw [hpart]
    omega
  have hrows : rows layout c = (List.range c.n).map (fun i => (i, f i)) := by
    unfold rows
    apply range_filterMap_all
    intro i hi
    simp [layout, f]
  have hlanes : layout.lanes c = striped c p make := by
    rfl
  rw [hrows, hlanes]
  exact stripedSlice c p hp make f hval lo hi hle

end TinylambOpt.ResearchProofs.Atlas.Goal_PeriodicPatch_SliceState
