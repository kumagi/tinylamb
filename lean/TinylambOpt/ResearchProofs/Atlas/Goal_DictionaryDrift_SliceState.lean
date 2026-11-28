import TinylambOpt.ResearchProofs.SharedPairs.Pair_9cf32c2898
import TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `DictionaryDrift.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.Goal_DictionaryDrift_SliceState
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9cf32c2898.V1 (lane_slice_count lane_slice_sum slice_flatMap slice_from_perm)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c.V1 (beforePos_eq_min pos_lt_iff)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (beforePos_lane_eq_count ceilDiv_eq choose2_succ countP_eq_sum decide_eq_of_iff div_eq_one_of_bounds filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_map_pair_range lanePoints lanePoints_filter_eq lane_value_of_striped list_sum_perm map_congr map_pair_filter mod_step_count partialSum_eq_sum partialSum_succ range_count_between range_count_lt range_filterMap_all range_filter_eq_out range_filter_eq_singleton range_filter_mod_singleton range_succ_map' range_succ_map_sum range_sum_between residue_count_eq_zero_of_ge residue_count_succ residue_lt_of_count residue_partition_count_range residue_partition_sum residue_partition_sum_range stripedSlice succ_div_step succ_mod_step sum_congr_int sum_const_one_range sum_eq_single sum_ite_filter sum_map_add_int sum_map_le sum_map_mul_int sum_map_sub sum_map_sub_nat sum_map_zero_nat sum_natCast_eq' sum_range_add sum_range_const_nat sum_range_get_count sum_range_ite_nat sum_range_mul_const sum_range_trunc sum_update_nat tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.DictionaryDrift

/-! ## Generic list and arithmetic helpers -/






















private theorem count_take_get : ∀ (k : Nat) (l : List Int) (v : Int),
    (l.take k).count v =
      ((List.range k).map (fun r => if r < l.length && l[r]?.getD 0 == v then 1 else 0)).sum := by
  intro k
  induction k with
  | zero => intro l v; simp
  | succ k ih =>
      intro l v
      cases l with
      | nil => simp [sum_map_zero_nat]
      | cons a as =>
          simp only [List.length_cons]
          rw [show k + 1 = Nat.succ k by omega, List.take_succ_cons]
          rw [List.count_cons]
          rw [ih as v]
          rw [range_succ_map']
          simp only [List.sum_cons, List.getElem?_cons_zero, Option.getD_some,
            List.getElem?_cons_succ]
          have hsimp : ∀ i : Nat,
              (if i + 1 < as.length + 1 && as[i]?.getD 0 == v then 1 else 0) =
              if i < as.length && as[i]?.getD 0 == v then 1 else 0 := by
            intro i
            by_cases h : i < as.length && as[i]?.getD 0 == v <;> simp [h] <;> omega
          rw [show (List.range k).map (fun i : Nat =>
              if i + 1 < as.length + 1 && as[i]?.getD 0 == v then 1 else 0) =
              (List.range k).map (fun i : Nat =>
              if i < as.length && as[i]?.getD 0 == v then 1 else 0) from
              List.map_congr_left (fun i hi => hsimp i)]
          simp
          omega








/-! ## Lane slices -/













/-! ## Modular residue partitions and striped lanes -/























theorem sound_DictionaryDrift_SliceState : SliceState.Goal := by
  intro c lo hi hle
  dsimp
  by_cases hne : c.dict = []
  · have hempty : rows layout c = [] := by
      unfold rows
      apply List.filterMap_eq_nil_iff.mpr
      intro i hi
      simp [layout, hne]
    have hlanes0 : layout.lanes c = [] := by simp [layout, hne]
    rw [hempty, hlanes0]
    simp
  · let p := c.dict.length
    have hp : 0 < p := List.length_pos_iff.mpr hne
    let make : Nat → Int × Int := fun r => (c.dict[r]?.getD 0, c.step)
    let f : Nat → Int := fun i => c.dict[i%p]?.getD 0 + c.step * ((i/p:Nat):Int)
    have hval : ∀ i, f i = (make (i%p)).1 + (make (i%p)).2*((i/p:Nat):Int) := by
      intro i
      simp [f, make]
    have hrows : rows layout c = (List.range c.n).map (fun i => (i, f i)) := by
      unfold rows
      apply range_filterMap_all
      intro i hi
      have hlt : i % c.dict.length < c.dict.length := Nat.mod_lt i hp
      have hget : c.dict[i % c.dict.length]? = some (c.dict[i % c.dict.length]) := by
        rw [List.getElem?_eq_some_iff]
        exact ⟨hlt, rfl⟩
      simp [layout, f, p, hget]
    have hlanes : layout.lanes c = striped c p make := by
      rfl
    rw [hrows, hlanes]
    exact stripedSlice c p hp make f hval lo hi hle

end TinylambOpt.ResearchProofs.Atlas.Goal_DictionaryDrift_SliceState
