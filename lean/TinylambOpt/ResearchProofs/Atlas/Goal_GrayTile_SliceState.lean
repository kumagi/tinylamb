import TinylambOpt.ResearchProofs.SharedPairs.Pair_55d55b340c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `GrayTile.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout c).filter
  (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_GrayTile_SliceState
open TinylambOpt.ResearchProofs.SharedPairs.Pair_55d55b340c.V1 (slice_from_perm)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c.V1 (lane_slice_sum partialSum_eq_sum slice_from_rows_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V2 (choose2_succ sum_map_sub sum_range_const_nat)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (beforePos_eq_min countP_eq_sum countP_sum_indicator decide_eq_of_iff filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_map_pair_snd flatMap_congr_left flatMap_filter_length flatMap_filter_snd_sum lanePoints lanePoints_filter_eq lane_slice_count list_sum_perm map_pair_filter partialSum_succ perm_length pos_lt_iff range_count_between range_count_lt range_filterMap_all range_sum_between rows_eq_filter_map rows_perm_lanes rows_range_map sum_map_add sum_map_mul_int sum_map_zero_nat transpose_perm tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-! ## Generic list helpers -/

















/-! ## Lane arithmetic and slices -/



















private theorem nodup_eraseDups {α : Type} [BEq α] [LawfulBEq α] (l : List α) :
    l.eraseDups.Nodup := by
  cases l with
  | nil => simp
  | cons a as =>
      rw [List.eraseDups_cons]
      apply List.nodup_cons.mpr
      constructor
      · intro hm
        have hm' := List.mem_eraseDups.mp hm
        have hf := (List.mem_filter.mp hm').2
        simp at hf
      · exact nodup_eraseDups (as.filter (fun x => !x == a))
termination_by l.length
decreasing_by
  have h := List.length_filter_le (fun x : α => !x == a) as
  simp only [List.length_cons]
  omega

private theorem eraseDups_perm {α : Type} [BEq α] [LawfulBEq α] {l₁ l₂ : List α}
    (p : l₁.Perm l₂) : l₁.eraseDups.Perm l₂.eraseDups := by
  apply (List.perm_ext_iff_of_nodup (nodup_eraseDups l₁) (nodup_eraseDups l₂)).mpr
  intro a
  rw [List.mem_eraseDups, List.mem_eraseDups]
  exact p.mem_iff

/-! ## LinearOrdinal -/




open TinylambOpt.ResearchGoals.Atlas.EncodedPages.GrayTile

private theorem rows_perm (c : Config) :
    (rows layout c).Perm ((layout.lanes c).flatMap lanePoints) := by
  have hw : 0 < width c := by unfold width; omega
  refine rows_perm_lanes layout c (width c) hw (fun _ => true) (fun _ => true)
    (fun i => c.base + c.step * (((i / width c) * width c + (i % width c ^^^ (i % width c) / 2) : Nat) : Int))
    (fun r j => (c.base + c.step * ((r ^^^ r / 2 : Nat) : Int)) + (j : Int) * (c.step * (width c : Int)))
    (fun i => rfl) (fun i _ => rfl) ?_ ?_
  · intro i _
    push_cast
    simp [Int.mul_add, Int.mul_comm, Int.mul_left_comm, Int.add_assoc]
    exact Int.add_comm _ _
  · simp only [layout, striped, List.flatMap_map]
    rw [List.filter_eq_self.mpr (fun _ _ => rfl)]
    simp [lanePoints, lane]

theorem sound_GrayTile_SliceState : GrayTile.SliceState.Goal := by
  intro c lo hi hle
  exact slice_from_perm layout c lo hi hle (rows_perm c) (by
    intro a ha
    simp only [layout, striped, List.mem_map] at ha
    obtain ⟨r, _, rfl⟩ := ha
    have : 0 < width c := by unfold width; omega
    simpa [lane] using this)


end TinylambOpt.ResearchProofs.Atlas.Goal_GrayTile_SliceState
