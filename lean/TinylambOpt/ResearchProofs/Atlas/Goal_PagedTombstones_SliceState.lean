import TinylambOpt.ResearchProofs.SharedPairs.Pair_872c8d0bda
import TinylambOpt.ResearchProofs.SharedPairs.Pair_8e50e44130
import TinylambOpt.ResearchGoals.Atlas.EncodedPages
import TinylambOpt.ResearchProofs.SharedPairs.Sig_6746184ba5

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `PagedTombstones.SliceState` — `∀ c lo hi, lo ≤ hi → let selected := (rows layout
  c).filter (fun r => lo ≤ r.1 && r.1 < hi) let ls := layout.lanes c
  (selected.length,(selected.map Prod.snd).sum) = ((ls.map (fun a => beforePos a hi -
  beforePos a lo)).sum, (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a
  (beforePos a lo))).sum)`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false

namespace TinylambOpt.ResearchProofs.Atlas.Goal_PagedTombstones_SliceState
open TinylambOpt.ResearchProofs.SharedPairs.Sig_6746184ba5.V1 (choose2_succ partialSum_eq_sum partialSum_succ tri_succ)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_872c8d0bda.V1 (survivor_bool)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_8e50e44130.V1 (beforePos_eq_min decide_eq_of_iff filter_congr_bool flatMap_filter_length flatMap_filter_snd_sum lanePoints lanePoints_filter_eq list_sum_perm map_pair_filter pos_lt_iff range_count_lt range_sum_between rows_eq_filter_map rows_perm_lanes transpose_perm)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.PagedTombstones

/-! Brute-force sanity check: no counterexample for small configurations. -/
#eval do
  let mut bad : Array (Nat × Nat × Nat × Nat) := #[]
  for n in List.range 14 do
    for p in List.range 6 do
      for b in [-2, 0, 3] do
        for s in [-3, 0, 2] do
          let c : Config := ⟨n, 0, p, b, s, 0, []⟩
          for lo in List.range (n + 1) do
            for hi in List.range (n + 1) do
              if lo ≤ hi then
                let selected := (rows layout c).filter (fun r : Nat × Int => lo ≤ r.1 && r.1 < hi)
                let ls := layout.lanes c
                let lhs := (selected.length, (selected.map Prod.snd).sum)
                let rhs := ((ls.map (fun a => beforePos a hi - beforePos a lo)).sum,
                  (ls.map (fun a => partialSum a (beforePos a hi) - partialSum a (beforePos a lo))).sum)
                if lhs != rhs then bad := bad.push (n, p, lo, hi)
  pure bad.toList

/-! ## Generic list helpers -/





/-! ## Lane arithmetic and slices -/











private theorem lane_slice_count (a : Lane) (lo hi : Nat) (hle : lo ≤ hi) (hs : 0 < a.stride) :
    ((lanePoints a).filter (fun r => lo ≤ r.1 && r.1 < hi)).length = beforePos a hi - beforePos a lo := by
  rw [lanePoints_filter_eq a lo hi hs]
  simp only [List.length_map]
  let thi := (hi - a.start + a.stride - 1) / a.stride
  let tlo := (lo - a.start + a.stride - 1) / a.stride
  change ((List.range a.n).filter (fun i : Nat => lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi)).length =
    min a.n thi - min a.n tlo
  have hiff_hi : ∀ i, a.start + i * a.stride < hi ↔ i < thi :=
    fun i => pos_lt_iff a.start a.stride i hi hs
  have hiff_lo : ∀ i, a.start + i * a.stride < lo ↔ i < tlo :=
    fun i => pos_lt_iff a.start a.stride i lo hs
  have hfilter : (List.range a.n).filter (fun i : Nat => lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi) =
      (List.range a.n).filter (fun i : Nat => tlo ≤ i && i < thi) := by
    apply filter_congr_bool
    intro i _
    change decide (lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi) =
      decide (tlo ≤ i ∧ i < thi)
    apply decide_eq_of_iff
    constructor
    · intro h
      constructor
      · by_cases hn : tlo ≤ i
        · exact hn
        · have hitlo : i < tlo := by omega
          have hlt : a.start + i * a.stride < lo := hiff_lo i |>.mpr hitlo
          omega
      · exact hiff_hi i |>.mp h.2
    · intro h
      constructor
      · by_cases hlt : a.start + i * a.stride < lo
        · have hitlo : i < tlo := hiff_lo i |>.mp hlt
          omega
        · omega
      · exact hiff_hi i |>.mpr h.2
  have htle : tlo ≤ thi := by dsimp [tlo, thi]; apply Nat.div_le_div_right; omega
  have hcnt := range_count_lt a.n thi
  rw [hfilter]
  -- count of indices in [tlo, thi) equals min n thi - min n tlo
  have haux : ((List.range a.n).filter (fun i : Nat => tlo ≤ i && i < thi)).length =
      min a.n thi - min a.n tlo := by
    induction a.n with
    | zero => simp
    | succ m ih =>
        rw [List.range_succ, List.filter_append]
        by_cases h1 : tlo ≤ m <;> by_cases h2 : m < thi <;> simp [h1, h2, ih] <;> omega
  rw [haux]

private theorem lane_slice_sum (a : Lane) (lo hi : Nat) (hle : lo ≤ hi) (hs : 0 < a.stride) :
    (((lanePoints a).filter (fun r => lo ≤ r.1 && r.1 < hi)).map Prod.snd).sum =
      partialSum a (beforePos a hi) - partialSum a (beforePos a lo) := by
  rw [lanePoints_filter_eq a lo hi hs, List.map_map]
  let f : Nat → Int := fun i => a.base + (i : Int) * a.step
  let thi := (hi - a.start + a.stride - 1) / a.stride
  let tlo := (lo - a.start + a.stride - 1) / a.stride
  have hiff_hi : ∀ i, a.start + i * a.stride < hi ↔ i < thi :=
    fun i => pos_lt_iff a.start a.stride i hi hs
  have hiff_lo : ∀ i, a.start + i * a.stride < lo ↔ i < tlo :=
    fun i => pos_lt_iff a.start a.stride i lo hs
  have hfilter : (List.range a.n).filter (fun i : Nat => lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi) =
      (List.range a.n).filter (fun i : Nat => tlo ≤ i && i < thi) := by
    apply filter_congr_bool
    intro i _
    change decide (lo ≤ a.start + i * a.stride ∧ a.start + i * a.stride < hi) =
      decide (tlo ≤ i ∧ i < thi)
    apply decide_eq_of_iff
    constructor
    · intro h
      constructor
      · by_cases hn : tlo ≤ i
        · exact hn
        · have hitlo : i < tlo := by omega
          have hlt : a.start + i * a.stride < lo := hiff_lo i |>.mpr hitlo
          omega
      · exact hiff_hi i |>.mp h.2
    · intro h
      constructor
      · by_cases hlt : a.start + i * a.stride < lo
        · have hitlo : i < tlo := hiff_lo i |>.mp hlt
          omega
        · omega
      · exact hiff_hi i |>.mpr h.2
  have htle : tlo ≤ thi := by dsimp [tlo, thi]; apply Nat.div_le_div_right; omega
  rw [hfilter]
  change (((List.range a.n).filter (fun i : Nat => tlo ≤ i && i < thi)).map f).sum =
    partialSum a (beforePos a hi) - partialSum a (beforePos a lo)
  have hsum := range_sum_between a.n tlo thi f htle
  rw [hsum]
  have bh : beforePos a hi = min a.n thi := by
    rw [beforePos_eq_min a hi hs, filter_congr_bool _ _ _ (fun i _ => decide_eq_of_iff (hiff_hi i)), range_count_lt]
  have bl : beforePos a lo = min a.n tlo := by
    rw [beforePos_eq_min a lo hs, filter_congr_bool _ _ _ (fun i _ => decide_eq_of_iff (hiff_lo i)), range_count_lt]
  rw [bh, bl, ← partialSum_eq_sum, ← partialSum_eq_sum]



private theorem slice_from_perm (lay : Layout) (c : Config) (lo hi : Nat) (hle : lo ≤ hi)
    (heq : (rows lay c).Perm ((lay.lanes c).flatMap lanePoints))
    (hs : ∀ a ∈ lay.lanes c, 0 < a.stride) :
    let selected := (rows lay c).filter (fun r => lo ≤ r.1 && r.1 < hi)
    let ls := lay.lanes c
    (selected.length,(selected.map Prod.snd).sum) =
      ((ls.map (fun a => beforePos a hi - beforePos a lo)).sum,
       (ls.map (fun a => partialSum a (beforePos a hi)-partialSum a (beforePos a lo))).sum) := by
  dsimp only
  have hp := heq.filter (fun r : Nat × Int => lo ≤ r.1 && r.1 < hi)
  apply Prod.ext
  · rw [hp.length_eq, flatMap_filter_length]
    apply congrArg List.sum
    apply List.map_congr_left
    intro a ha
    exact lane_slice_count a lo hi hle (hs a ha)
  · rw [list_sum_perm (hp.map Prod.snd), flatMap_filter_snd_sum]
    apply congrArg List.sum
    apply List.map_congr_left
    intro a ha
    exact lane_slice_sum a lo hi hle (hs a ha)

/-! ## Transposition of a periodic survivor mask -/




/-! ## PagedTombstones -/

/-- Dividing by the tile width, the parity of the tile index only depends on
    the residue modulo a full pair of tiles. -/
private theorem div_two_w_mod (i w : Nat) (hw : 0 < w) :
    (i / w) % 2 = ((i % (2*w)) / w) % 2 := by
  let a := i / (2*w)
  let r := i % (2*w)
  have hdecomp : i = a * (2*w) + r := by
    dsimp [a, r]
    calc
      i = (2*w) * (i/(2*w)) + i%(2*w) := (Nat.div_add_mod i (2*w)).symm
      _ = (i/(2*w)) * (2*w) + i%(2*w) := by rw [Nat.mul_comm]
  have hmul : a * (2*w) = w * (a*2) := by
    simp [Nat.mul_assoc, Nat.mul_comm]
  have hdiv : i / w = a * 2 + r / w := by
    rw [hdecomp, hmul]
    rw [Nat.mul_add_div hw]
  change (i / w) % 2 = (r / w) % 2
  rw [hdiv, Nat.add_mod]
  simp


private theorem range_filter_lt (m t : Nat) :
    (List.range m).filter (fun r => r < t) = List.range (min m t) := by
  induction m with
  | zero => simp
  | succ m ih =>
      rw [List.range_succ, List.filter_append, ih]
      by_cases h : m < t
      · have hmin1 : min (m + 1) t = m + 1 := Nat.min_eq_left (by omega)
        have hmin2 : min m t = m := Nat.min_eq_left (by omega)
        simp [h, hmin1, hmin2, List.range_succ]
      · have hmin1 : min (m + 1) t = min m t := by omega
        simp [h, hmin1]

private theorem range_filter_keep (w n : Nat) (hw : 0 < w) :
    (List.range (min (2*w) n)).filter (fun r => (r/w)%2 == 0) = List.range (min w n) := by
  rw [show (List.range (min (2*w) n)).filter (fun r => (r/w)%2 == 0) =
      (List.range (min (2*w) n)).filter (fun r => r < w) by
    apply filter_congr_bool
    intro r hr
    have hrlt : r < 2*w := by
      have := List.mem_range.mp hr
      omega
    exact survivor_bool w r hw hrlt]
  rw [range_filter_lt]
  congr 1
  omega

private theorem rows_perm (c : Config) :
    (rows layout c).Perm ((layout.lanes c).flatMap lanePoints) := by
  have hw : 0 < width c := by unfold width; omega
  refine rows_perm_lanes layout c (2*width c) (by omega)
    (fun i => (i / width c) % 2 == 0) (fun r => (r / width c) % 2 == 0)
    (fun i => c.base + c.step * (i : Int))
    (fun r j => (c.base + c.step * (r : Int)) + (j : Int) * (c.step * ((2*width c : Nat) : Int)))
    ?_ ?_ ?_ ?_
  · intro i
    dsimp [layout]
  · intro i _
    exact congrArg (fun t : Nat => t == 0) (div_two_w_mod i (width c) hw)
  · intro i _
    have hdecomp : i = (2*width c) * (i/(2*width c)) + i%(2*width c) :=
      (Nat.div_add_mod i (2*width c)).symm
    have hcast : (i : Int) = ((2*width c : Nat) : Int) * ((i/(2*width c) : Nat) : Int) +
        ((i%(2*width c) : Nat) : Int) := by
      rw [← Int.natCast_mul, ← Int.natCast_add, ← hdecomp]
    rw [hcast]
    simp [Int.mul_add, Int.mul_assoc, Int.mul_left_comm, Int.mul_comm, Int.add_assoc]
    omega
  · simp only [layout, List.flatMap_map]
    rw [range_filter_keep (width c) c.n hw]
    rw [Nat.min_comm c.n (width c)]
    simp [lanePoints, lane]

theorem sound_PagedTombstones_SliceState : PagedTombstones.SliceState.Goal := by
  intro c lo hi hle
  exact slice_from_perm layout c lo hi hle (rows_perm c) (by
    intro a ha
    simp only [layout, List.mem_map] at ha
    rcases ha with ⟨r, hr, rfl⟩
    have hrlt : r < width c := by
      have := List.mem_range.mp hr
      omega
    simp [lane, Nat.mul_pos (by omega : 0 < 2) (show 0 < width c by unfold width; omega)])

end TinylambOpt.ResearchProofs.Atlas.Goal_PagedTombstones_SliceState
