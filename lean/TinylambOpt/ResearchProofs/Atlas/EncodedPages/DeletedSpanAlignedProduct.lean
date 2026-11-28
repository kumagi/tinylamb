import TinylambOpt.ResearchProofs.SharedPairs.Pair_e4c5a4771f
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `DeletedSpan.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout c).map
  (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.DeletedSpanAlignedProduct
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e4c5a4771f.V1 (aligned_pvals_sum bValueAt bezout_spec bezout_unit choose2_succ contains_iff_pset dvd_sub_int filterMap_congr' filterMap_none filterMap_range_split filterMap_some_eq_map filter_intPositions_g gcd_div_gcd_div_gcd_one int_dvd_of_dvd_nat intersection_pos_step_one intersection_step_pos lanePoints lanePoints_positions laneValueAt lane_aligned_sum list_sum_perm_int mem_pvals_pset nodup_filter partialSum_eq_sum partialSum_succ pset_intersection pvals pvals_inter_length pvals_inter_sum pvals_intersection_perm pvals_nodup range_filter_eq_single_sum range_succ_map_sum squares_succ sum_arith sum_ite_eq_filter sum_laneValues_progression sum_range_product_linear tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.DeletedSpan




-- ---------------------------------------------------------------------------
-- Membership in a progression, as an index existential.
-- ---------------------------------------------------------------------------




-- ---------------------------------------------------------------------------
-- The intersection of two positive-step progressions: index characterization.
-- ---------------------------------------------------------------------------







-- ---------------------------------------------------------------------------
-- Enumerating a progression by index.
-- ---------------------------------------------------------------------------

















-- ---------------------------------------------------------------------------
-- Closed forms for sums along a lane.
-- ---------------------------------------------------------------------------










private theorem rows_lanes (c : Config) :
    rows layout c =
      lanePoints (span c 0 c.split c.base c.step) ++
      lanePoints (span c (c.split + width c) c.n
        (c.base + c.step * ((c.split + width c : Nat) : Int)) c.step) := by
  unfold rows
  have hread : (List.range c.n).filterMap
      (fun i => (layout.read c i).map (fun v => (i, v))) =
      (List.range c.n).filterMap (fun i =>
        if i < c.split then some (i, c.base + c.step * (i : Int))
        else if i < c.split + width c then none
        else some (i, c.base + c.step * (i : Int))) := by
    apply filterMap_congr'
    intro i hi
    simp only [layout]
    by_cases h1 : i < c.split <;> by_cases h2 : i < c.split + width c <;> simp [h1, h2] <;> omega
  rw [hread]
  rw [filterMap_range_split (α := Nat) (β := Nat × Int) c.n c.split
      (fun i : Nat => some (i, c.base + c.step * (i : Int)))
      (fun i => if i < c.split + width c then none
        else some (i, c.base + c.step * (i : Int)))]
  rw [filterMap_some_eq_map]
  have hfilter : (List.range (c.n - c.split)).filterMap
      (fun j => if c.split + j < c.split + width c then none
        else some (c.split + j, c.base + c.step * ((c.split + j : Nat) : Int))) =
      (List.range (c.n - c.split)).filterMap
      (fun j => if j < width c then none
        else some (c.split + j, c.base + c.step * ((c.split + j : Nat) : Int))) := by
    apply filterMap_congr'
    intro j hj
    have heq : (c.split + j < c.split + width c) = (j < width c) := by
      rw [Nat.add_lt_add_iff_left]
    by_cases h : j < width c <;> simp [h, heq]
  rw [hfilter]
  rw [filterMap_range_split (α := Nat) (β := Nat × Int) (c.n - c.split) (width c)
      (fun _ : Nat => (none : Option (Nat × Int)))
      (fun j => some (c.split + j, c.base + c.step * ((c.split + j : Nat) : Int)))]
  rw [filterMap_none (α := Nat) (β := Nat × Int)]
  simp only [List.nil_append]
  have hleft : (List.range (min c.n c.split)).map
      (fun i : Nat => (i, c.base + c.step * (i : Int))) =
      lanePoints (span c 0 c.split c.base c.step) := by
    unfold lanePoints span lane
    simp only
    have hc : (min c.n c.split - 0 + 1 - 1) / 1 = min c.n c.split := by omega
    rw [hc]
    apply List.map_congr_left
    intro i hi
    simp
    rw [Int.mul_comm]
  have hcnt : c.n - (c.split + width c) = c.n - c.split - width c := by
    dsimp [width]
    rw [Nat.sub_sub]
  have hright : (List.range (c.n - c.split - width c)).map
      (fun j : Nat => (c.split + (width c + j), c.base + c.step * ((c.split + (width c + j) : Nat) : Int))) =
      lanePoints (span c (c.split + width c) c.n
        (c.base + c.step * ((c.split + width c : Nat) : Int)) c.step) := by
    unfold lanePoints span lane
    simp only
    have hc2 : (min c.n c.n - (c.split + width c) + 1 - 1) / 1 =
        c.n - (c.split + width c) := by omega
    rw [hc2, hcnt]
    apply List.map_congr_left
    intro j hj
    simp [Int.mul_add, Int.add_mul]
    constructor
    · omega
    · rw [Int.mul_comm (j : Int) c.step]
      omega
  rw [filterMap_some_eq_map (l := List.range (c.n - c.split - width c))
        (f := fun j : Nat => (c.split + (width c + j), c.base + c.step * ((c.split + (width c + j) : Nat) : Int)))]
  rw [hleft, hright]









theorem sound_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.DeletedSpan.AlignedProduct.Goal := by
  intro c b hb
  rw [rows_lanes]
  simp only [List.filter_append, List.map_append, List.sum_append]
  simp only [layout, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
  rw [lane_aligned_sum (span c 0 c.split c.base c.step) (by simp [span, lane]) b hb]
  rw [lane_aligned_sum (span c (c.split + width c) c.n
        (c.base + c.step * ((c.split + width c : Nat) : Int)) c.step) (by simp [span, lane]) b hb]
  simp only [Int.natCast_add]
  omega

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.DeletedSpanAlignedProduct
