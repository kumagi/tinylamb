import TinylambOpt.ResearchProofs.SharedPairs.Pair_81e2044f2c
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `Boustrophedon.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout c).map
  (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `Boustrophedon.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
- `Boustrophedon.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.BoustrophedonProgressions
open TinylambOpt.ResearchProofs.SharedPairs.Pair_81e2044f2c.V1 (alignedProduct_generic aligned_lane beq_comm_bool bezout_reduced_inverse bezout_spec bvalAt bvalAt_at choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem contains_mem contains_unit_le_one countP_beq_const_list countP_beq_eq_one_of_mem_nodup countP_beq_progVals countP_eq_sum_one countP_perm count_common decide_eq_of_iff deleteProgression_generic deletedSum_lane filterMap_congr' filterMap_some_eq_map filter_congr_bool filter_lanePosVals filter_map_eq first_le_of_congruence first_root_dvd flatMap_congr_left flatMap_map_sum flatMap_map_sum_nat inner_aligned inter_positions_perm intersection_const_left intersection_contains intersection_step_pos joinCount_lane lanePoints lanePoints_count_eq lanePoints_count_eq_aux lanePoints_filter_snd lanePosVals laneVals laneVals_count_eq laneVals_nodup_of_step lcm_dvd_of_dvd_of_dvd list_sum_perm list_sum_perm_nat map_congr map_pair_filter mem_laneVals_iff mem_of_bounds_dvd mem_of_mem_filter mem_of_mem_flatMap moment_sum nodup_filter nodup_map_inj pairwise_range_rel partialSum_eq_sum partialSum_succ perm_length posF posF_at posF_inter posF_inter_of pos_lt_iff progMem progMem_iff_mem_progVals progMem_values_lane progVal progVal_inj_of_pos progVals progVals_nodup_of_pos progVals_of_step_zero progVals_values_perm prog_join_count range_filterMap_all range_filter_eq_singleton reduced_coprime residueJoin_generic residue_count_eq_zero_of_ge residue_flatMap_nodup_gen residue_lt_of_count residue_rows_perm_gen root_dvd rows_range_map span_contains_iff squares_eq_sum_sq squares_succ sum_eq_single_int sum_filter_complement sum_indicator_common sum_ite_filter_nat sum_ite_filter_one sum_map_add_int sum_map_const_int sum_map_mul_int sum_map_sub_int sum_map_zero_int sum_posF_inter sum_range_const_nat sum_range_succ_int tri_succ values_step_zero)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.Boustrophedon

/-! ## Generic list helpers -/































/-! # Arithmetic progressions and their intersection -/




















/-! ## Progressions as value lists -/
















/-! ## Lane points and residue partitions -/












/-! ## Lane value lists -/









/-! ## Deleted arithmetic progressions -/














/-! ## Aligned products -/










/-! ## Generic goal wrappers -/












/-! ## Boustrophedon-specific rows/lanes correspondence -/

private def boustIndex (w r : Nat) : Nat :=
  if r < w then r else 2*w - 1 - (r - w)

private def boustVal (c : Config) (i : Nat) : Int :=
  let w := width c
  let k := i / w
  let r := i % w
  c.base + c.step * (k*w + (if k % 2 == 0 then r else w - 1 - r) : Nat)

private theorem boust_rows (c : Config) :
    rows Boustrophedon.layout c = (List.range c.n).map (fun i => (i, boustVal c i)) := by
  apply rows_range_map
  intro i hi
  simp [Boustrophedon.layout, boustVal]

private theorem boust_lanes (c : Config) :
    Boustrophedon.layout.lanes c =
      (List.range (min (2*width c) c.n)).map (fun r =>
        lane c.n r (2*width c) (c.base + c.step * boustIndex (width c) r)
          (c.step * (2*width c))) := by
  rfl

private theorem boust_shift (c : Config) (r q : Nat) (hr : r < 2*width c) :
    boustVal c (r + q * (2*width c)) =
      c.base + c.step * boustIndex (width c) r + (q : Int) * (c.step * (2*width c)) := by
  let w := width c
  have hw : 0 < w := by dsimp [w, width]; omega
  have hrp : r < 2*w := by simpa [w] using hr
  by_cases hrw : r < w
  · have hdiv : (r + q * (2*w)) / w = 2*q := by
      have hrewrite : r + q * (2*w) = r + w * (2*q) := by grind
      rw [hrewrite, Nat.add_mul_div_left r (2*q) hw, Nat.div_eq_of_lt hrw]
      omega
    have hmod : (r + q * (2*w)) % w = r := by
      have hrewrite : r + q * (2*w) = r + w * (2*q) := by grind
      rw [hrewrite, Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt hrw]
    have hb : boustIndex w r = r := by simp [boustIndex, hrw]
    dsimp [boustVal]
    rw [show width c = w by rfl]
    rw [hdiv, hmod]
    simp [hrw]
    rw [hb]
    have hnum : (↑r + ↑q * (2 * (↑w : Int)) : Int) = ↑(r + q * (2*w)) := by simp [Int.natCast_add, Int.natCast_mul]
    have hdivI : (↑r + ↑q * (2 * (↑w : Int))) / ↑w = (2*q : Nat) := by
      rw [hnum, ← Int.natCast_ediv]
      exact congrArg Int.ofNat hdiv
    rw [hdivI]
    grind
  · have hwle : w ≤ r := by omega
    let r0 := r - w
    have hr0 : r0 < w := by dsimp [r0]; omega
    have hr_eq : r = w + r0 := by dsimp [r0]; omega
    have hdiv : (r + q * (2*w)) / w = 2*q + 1 := by
      have hrewrite : r + q * (2*w) = r0 + w * (2*q + 1) := by rw [hr_eq]; grind
      rw [hrewrite, Nat.add_mul_div_left r0 (2*q+1) hw, Nat.div_eq_of_lt hr0]
      omega
    have hmod : (r + q * (2*w)) % w = r0 := by
      have hrewrite : r + q * (2*w) = r0 + w * (2*q + 1) := by rw [hr_eq]; grind
      rw [hrewrite, Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt hr0]
    have hb : boustIndex w r = 2*w - 1 - r0 := by
      simp [boustIndex, hrw, r0]
    dsimp [boustVal]
    rw [show width c = w by rfl]
    rw [hdiv, hmod]
    simp
    rw [hb]
    have hnum : (↑r + ↑q * (2 * (↑w : Int)) : Int) = ↑(r + q * (2*w)) := by simp [Int.natCast_add, Int.natCast_mul]
    have hdivI : (↑r + ↑q * (2 * (↑w : Int))) / ↑w = (2*q + 1 : Nat) := by
      rw [hnum, ← Int.natCast_ediv]
      exact congrArg Int.ofNat hdiv
    rw [hdivI]
    grind

private theorem rows_lanes_boust (c : Config) :
    (rows Boustrophedon.layout c).Perm
      ((Boustrophedon.layout.lanes c).flatMap lanePoints) := by
  rw [boust_rows c]
  let p := 2 * width c
  have hw : 0 < width c := by dsimp [width]; omega
  have hp : 0 < p := by dsimp [p]; omega
  have hk : min p c.n ≤ p := Nat.min_le_left _ _
  have hperm := residue_rows_perm_gen c.n p (min p c.n) hp hk (boustVal c)
  have hfilter : (List.range c.n).filter (fun i : Nat => i % p < min p c.n) = List.range c.n := by
    apply List.filter_eq_self.mpr
    intro i hi
    have hin : i < c.n := List.mem_range.mp hi
    have himodlt : i % p < p := Nat.mod_lt i hp
    have himodle : i % p ≤ i := Nat.mod_le _ _
    simpa using (Nat.lt_min.mpr ⟨himodlt, by omega⟩ : i % p < min p c.n)
  rw [hfilter] at hperm
  have hR : ((List.range (min (min p c.n) c.n)).flatMap fun r =>
        (List.range ((c.n - r + p - 1) / p)).map fun q =>
          (r + q*p, boustVal c (r + q*p))) =
      ((Boustrophedon.layout.lanes c).flatMap lanePoints) := by
    rw [boust_lanes c]
    rw [List.flatMap_map]
    dsimp [p]
    rw [show min (min (2*width c) c.n) c.n = min (2*width c) c.n by
      exact Nat.min_eq_left (Nat.min_le_right _ _)]
    apply flatMap_congr_left
    intro r hr
    have hrp : r < 2*width c := by
      have h := List.mem_range.mp hr
      exact Nat.lt_of_lt_of_le h (Nat.min_le_left _ _)
    have hlen : (c.n - r + (2*width c) - 1) / (2*width c) =
        (lane c.n r (2*width c) (c.base + c.step * boustIndex (width c) r)
          (c.step * (2*width c))).n := by
      simp [lane]
    rw [hlen]
    apply List.map_congr_left
    intro q hq
    apply Prod.ext
    · simp [lane]
    · simpa [lane] using boust_shift c r q hrp
  rw [← hR]
  exact hperm

private theorem stride_boust (c : Config) :
    ∀ a ∈ Boustrophedon.layout.lanes c, 0 < a.stride := by
  intro a ha
  rw [boust_lanes c] at ha
  simp only [List.mem_map] at ha
  rcases ha with ⟨r, hr, rfl⟩
  dsimp [lane]
  dsimp [width]
  omega

theorem sound_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.Boustrophedon.ResidueJoin.Goal := by
  intro c b
  exact residueJoin_generic Boustrophedon.layout c b (rows_lanes_boust c)

theorem sound_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.Boustrophedon.DeleteProgression.Goal := by
  intro c m
  exact deleteProgression_generic Boustrophedon.layout c m (rows_lanes_boust c) (stride_boust c)

theorem sound_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.Boustrophedon.AlignedProduct.Goal := by
  intro c b hb
  exact alignedProduct_generic Boustrophedon.layout c b (rows_lanes_boust c) (stride_boust c) hb

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.BoustrophedonProgressions
