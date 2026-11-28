import TinylambOpt.ResearchProofs.SharedPairs.Pair_cca453b7e2
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

open TinylambOpt.ResearchProofs.SharedPairs.Pair_cca453b7e2.V1 (beforePos_eq_min beforePos_lane_eq_count beq_comm_bool ceilDiv_eq choose2_succ countP_eq_count_map countP_eq_sum count_residue_mod decide_eq_of_iff div_eq_one_of_bounds filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_map_pair_range flatMap_filter_length flatMap_filter_snd_sum lanePoints lanePoints_filter_eq lane_slice_count lane_slice_sum lane_value_of_striped list_sum_perm map_congr map_pair_filter mod_step_count nodup_map_of_injective partialSum_eq_sum partialSum_succ perm_length pos_lt_iff range_count_between range_count_lt range_filterMap_all range_succ_map_sum range_sum_between residue_count_eq_zero_of_ge residue_count_succ residue_lt_of_count residue_partition_count_range residue_partition_sum_full residue_partition_sum_range rows_range_map slice_from_perm slice_from_rows_eq stripedSlice succ_div_step succ_mod_step sum_congr_int sum_const_one_range sum_eq_single_int sum_filter_const sum_ite_filter sum_map_add sum_map_le sum_map_mul_int sum_map_sub sum_map_sub_nat sum_map_zero_int sum_map_zero_nat sum_natCast_eq' sum_range_add sum_range_add_int sum_range_const_nat sum_range_mul_const sum_update_int tri_succ)

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `Boustrophedon.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_Boustrophedon_SliceState

open TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-! ## List helpers -/






























/-! ## Lane arithmetic and slices -/



















/-! ## Residue partitions and striped layouts -/





















namespace Boustrophedon

open TinylambOpt.ResearchGoals.Atlas.EncodedPages.Boustrophedon

theorem sound_Boustrophedon_SliceState : SliceState.Goal := by
  intro c lo hi hle
  dsimp
  let w := width c
  let per := 2 * w
  have hw : 0 < w := by dsimp [w, width]; omega
  have hper : 0 < per := by dsimp [per]; omega
  let make : Nat → Int × Int := fun r =>
    (c.base + c.step*(if r < w then r else 2*w-1-(r-w):Nat), c.step*per)
  let f : Nat → Int := fun i =>
    let k := i / w
    let r := i % w
    c.base + c.step*(k*w + (if k%2 == 0 then r else w-1-r):Nat)
  have hval : ∀ i : Nat, f i = (make (i % per)).1 + (make (i % per)).2 * ((i / per : Nat) : Int) := by
    intro i
    let s := i % per
    let q := i / per
    have hs_lt : s < per := by dsimp [s]; exact Nat.mod_lt i hper
    have hdecomp0 : i = per * q + s := by
      dsimp [s, q]
      exact (Nat.div_add_mod i per).symm
    have hmul : per * q = (2*q) * w := by
      dsimp [per]
      simp [Nat.mul_assoc, Nat.mul_comm, Nat.mul_left_comm]
    have hdecomp : i = s + (2*q) * w := by omega
    by_cases hsw : s < w
    · have hdivw : i / w = 2 * q := by
        rw [hdecomp, Nat.add_mul_div_right s (2*q) hw]
        have hsw0 : s / w = 0 := Nat.div_eq_of_lt hsw
        rw [hsw0]
        omega
      have hmodw : i % w = s := by
        rw [hdecomp, Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt hsw]
      have hpar : (i / w) % 2 = 0 := by
        rw [hdivw]
        exact Nat.mul_mod_right 2 q
      have hinside : (i / w * w + (if (i / w) % 2 == 0 then i % w else w - 1 - (i % w) : Nat)) =
          (2*q) * w + s := by
        rw [hdivw, hmodw]
        simp [hpar]
      change c.base + c.step * ((i / w * w +
        (if (i / w) % 2 == 0 then i % w else w - 1 - (i % w) : Nat)) : Int) =
        (make (i % per)).1 + (make (i % per)).2 * (i / per : Int)
      rw [Int.ofNat_ediv_ofNat, Int.ofNat_ediv_ofNat,
        ← Int.natCast_mul (i / w) w,
        ← Int.natCast_add (i / w * w) (if (i / w) % 2 == 0 then i % w else w - 1 - (i % w) : Nat),
        hinside]
      have hmodper : (i % per) = s := rfl
      have hdivper : (i / per) = q := rfl
      rw [hmodper, hdivper]
      dsimp [make]
      rw [if_pos hsw]
      dsimp [per]
      simp [Int.ofNat_ediv_ofNat, Int.natCast_add, Int.natCast_mul, Int.mul_add,
        Int.mul_assoc, Int.mul_comm, Int.mul_left_comm]
      omega
    · have hswge : w ≤ s := by omega
      let t := s - w
      have htlt : t < w := by dsimp [t]; dsimp [per] at hs_lt; omega
      have hs_eq : s = w + t := by dsimp [t]; omega
      have hi : i = t + (2*q+1) * w := by
        rw [hdecomp, hs_eq]
        simp [Nat.mul_add, Nat.add_mul, Nat.mul_assoc, Nat.add_assoc, Nat.add_comm, Nat.add_left_comm]
      have hdivw : i / w = 2*q + 1 := by
        rw [hi, Nat.add_mul_div_right t (2*q+1) hw]
        have htw0 : t / w = 0 := Nat.div_eq_of_lt htlt
        rw [htw0]
        omega
      have hmodw : i % w = t := by
        rw [hi, Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt htlt]
      have hpar : (i / w) % 2 = 1 := by
        rw [hdivw]
        omega
      have hinside : (i / w * w + (if (i / w) % 2 == 0 then i % w else w - 1 - (i % w) : Nat)) =
          (2*q+1) * w + (w-1-t) := by
        rw [hdivw, hmodw]
        simp [hpar]
      change c.base + c.step * ((i / w * w +
        (if (i / w) % 2 == 0 then i % w else w - 1 - (i % w) : Nat)) : Int) =
        (make (i % per)).1 + (make (i % per)).2 * (i / per : Int)
      rw [Int.ofNat_ediv_ofNat, Int.ofNat_ediv_ofNat,
        ← Int.natCast_mul (i / w) w,
        ← Int.natCast_add (i / w * w) (if (i / w) % 2 == 0 then i % w else w - 1 - (i % w) : Nat),
        hinside]
      have hmodper : (i % per) = s := rfl
      have hdivper : (i / per) = q := rfl
      rw [hmodper, hdivper]
      dsimp [make]
      rw [if_neg hsw, hs_eq]
      have hsub : 2*w - 1 - (w+t-w) = w + (w-1-t) := by omega
      rw [hsub]
      dsimp [per]
      simp [Int.ofNat_ediv_ofNat, Int.natCast_add, Int.natCast_mul, Int.mul_add,
        Int.mul_assoc, Int.mul_comm, Int.mul_left_comm]
      omega
  have hrows : rows layout c = (List.range c.n).map (fun i => (i, f i)) := by
    apply rows_range_map
    intro i _
    rfl
  rw [hrows]
  have hlanes : layout.lanes c = striped c per make := by
    dsimp [layout, striped, make, per, w]
  rw [hlanes]
  exact stripedSlice c per hper make f hval lo hi hle

end Boustrophedon

end TinylambOpt.ResearchProofs.Atlas.Goal_Boustrophedon_SliceState
