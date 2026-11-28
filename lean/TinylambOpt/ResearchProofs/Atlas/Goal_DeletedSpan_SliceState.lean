import TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `DeletedSpan.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_DeletedSpan_SliceState
open TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c.V1 (lanePoints_filter_eq lane_slice_count lane_slice_sum partialSum_eq_sum slice_from_rows_eq)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V2 (choose2_succ sum_map_sub)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (beforePos_eq_min countP_eq_sum countP_sum_indicator decide_eq_of_iff filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_map_pair_snd flatMap_congr_left flatMap_filter_length flatMap_filter_snd_sum lanePoints list_sum_perm map_pair_filter partialSum_succ perm_length pos_lt_iff range_count_between range_count_lt range_filterMap_all range_sum_between rows_range_map sum_map_add sum_map_mul_int tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.DeletedSpan

/-! ## Generic list helpers -/

















/-! ## Lane arithmetic and slices -/

















/-! ## DeletedSpan -/

private theorem filterMap_if_eq_filter_map {α β : Type} (l : List α) (p : α → Bool) (f : α → β) :
    l.filterMap (fun x => if p x then none else some (f x)) =
      (l.filter (fun x => !p x)).map f := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih]

private theorem range_filter_hole (n s w : Nat) :
    (List.range n).filter (fun i => !(s ≤ i && i < s + w)) =
      List.range (min n s) ++ (List.range (n - (s + w))).map (fun j => s + w + j) := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.filter_append, ih]
      by_cases hslt : n < s
      · have hmin : min (n + 1) s = n + 1 := Nat.min_eq_left (by omega)
        have hzero : n + 1 - (s + w) = 0 := by omega
        have hminn : min n s = n := Nat.min_eq_left (by omega)
        have hz2 : n - (s + w) = 0 := by omega
        simp [hslt, hmin, hzero, hminn, hz2, List.range_succ]
      · by_cases hltw : n < s + w
        · have hmin : min (n + 1) s = s := Nat.min_eq_right (by omega)
          have hminn : min n s = s := Nat.min_eq_right (by omega)
          have hzero : n + 1 - (s + w) = 0 := by omega
          have hz2 : n - (s + w) = 0 := by omega
          simp [hslt, hltw, hmin, hminn, hzero, hz2]
        · have hmin : min (n + 1) s = s := Nat.min_eq_right (by omega)
          have hminn : min n s = s := Nat.min_eq_right (by omega)
          have hsub : n + 1 - (s + w) = (n - (s + w)) + 1 := by omega
          rw [hsub, List.range_succ, List.map_append]
          simp only [List.map_cons, List.map_nil]
          have hk : s + w + (n - (s + w)) = n := by omega
          rw [hk]
          simp [hslt, hltw]
          rw [hminn, hmin]

private theorem rows_map (c : Config) :
    rows layout c =
      ((List.range c.n).filter (fun i => !(c.split ≤ i && i < c.split + width c))).map
        (fun i : Nat => (i, c.base + c.step * (i : Int))) := by
  unfold rows
  have hc : (List.range c.n).filterMap
      (fun i : Nat => (layout.read c i).map (fun v => (i, v))) =
      (List.range c.n).filterMap
        (fun i : Nat => if c.split ≤ i && i < c.split + width c then none
                  else some (i, c.base + c.step * (i : Int))) := by
    apply filterMap_congr'
    intro i hi
    by_cases h : c.split ≤ i && i < c.split + width c
    · have hp : c.split ≤ i ∧ i < c.split + width c := by simpa using h
      simp [layout, h, hp]
    · have hp : ¬ (c.split ≤ i ∧ i < c.split + width c) := by
        intro hp
        exact h (by simpa using hp)
      simp [layout, h]
      intro hsi
      by_cases hlt : i < c.split + width c
      · exact False.elim (hp ⟨hsi, hlt⟩)
      · omega
  rw [hc]
  exact filterMap_if_eq_filter_map (List.range c.n)
    (fun i : Nat => c.split ≤ i && i < c.split + width c)
    (fun i : Nat => (i, c.base + c.step * (i : Int)))

private theorem rows_lanes (c : Config) :
    rows layout c = (layout.lanes c).flatMap lanePoints := by
  rw [rows_map, range_filter_hole]
  simp only [layout, List.flatMap_cons, List.flatMap_nil, List.append_nil]
  have h1 : span c 0 c.split c.base c.step =
      ⟨0, 1, min c.n c.split, c.base, c.step⟩ := by
    unfold span lane
    simp
  have h2 : span c (c.split + width c) c.n
      (c.base + c.step * ((c.split : Int) + (width c : Int))) c.step =
      ⟨c.split + width c, 1, c.n - (c.split + width c),
       c.base + c.step * ((c.split : Int) + (width c : Int)), c.step⟩ := by
    unfold span lane
    simp
  rw [h1, h2]
  unfold lanePoints
  simp only [List.map_append]
  rw [List.map_map]
  have hfirst : (List.range (min c.n c.split)).map
        (fun i : Nat => (i, c.base + c.step * (i : Int))) =
      (List.range (min c.n c.split)).map
        (fun i : Nat => (0 + i * 1, c.base + (i : Int) * c.step)) := by
    apply List.map_congr_left
    intro i hi
    simp [Int.mul_comm]
  have hsecond : (List.range (c.n - (c.split + width c))).map
        ((fun i : Nat => (i, c.base + c.step * (i : Int))) ∘
          (fun j : Nat => c.split + width c + j)) =
      (List.range (c.n - (c.split + width c))).map
        (fun j : Nat => (c.split + width c + j * 1,
          (c.base + c.step * ((c.split : Int) + (width c : Int))) + (j : Int) * c.step)) := by
    apply List.map_congr_left
    intro j hj
    simp [Int.natCast_add, Int.mul_add, Int.mul_comm, Int.mul_left_comm, Int.mul_assoc]
    omega
  rw [hfirst, hsecond]

theorem sound_DeletedSpan_SliceState : DeletedSpan.SliceState.Goal := by
  intro c lo hi hle
  exact slice_from_rows_eq layout c lo hi hle (rows_lanes c) (by
    intro a ha
    simp [layout] at ha
    rcases ha with rfl | rfl <;> simp [span, lane])

end TinylambOpt.ResearchProofs.Atlas.Goal_DeletedSpan_SliceState
