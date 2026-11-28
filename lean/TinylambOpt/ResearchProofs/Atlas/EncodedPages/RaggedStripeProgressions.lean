import TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59
import TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `RaggedStripe.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout c).map
  (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `RaggedStripe.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
- `RaggedStripe.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.RaggedStripeProgressions
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V1 (ceilDiv_eq filterMap_congr' lanePoints_nodup mem_lanePoints perm_sum_nat pos_lt_iff)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_0cd8ac3384.V1 (bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_if_single contains_iff_mem contains_iff_progVals countP_contains_prog countP_eq_sum_ite countP_map_const countP_map_eq count_eq_one_of_nodup_mem firstAt_eq_laneValAt first_le_of_congruence first_root_dvd intersection_contains intersection_step_pos joinCount_lane lanePoints lanePoints_snd lanePositions laneValAt laneVals lane_count_contains lane_inner_sum lane_residue_join lcm_dvd_of_dvd mem_lanePositions_iff mem_of_bounds_dvd nodup_filter nodup_map_of_injective partialSum_eq_sum partialSum_succ perm_of_nodup_mem perm_sum_eq positions_mem_iff_lane progMem progVal progVals progVals_nodup progVals_values_lane_perm range_filterMap_all reduced_coprime root_dvd span_contains_iff span_contains_iff_nat squares_succ sum_eq_single_idx sum_filter_eq_sum_ite sum_map_mul_const sum_map_zero_int sum_range_linear sum_range_quadratic sum_squares_eq tri_succ values_mem_iff_lane)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.RaggedStripe





















-- =====================================================================
-- Counting common values of two progressions
-- =====================================================================












-- =====================================================================
-- Lane value multisets are the progressions used by joinCount
-- =====================================================================
































-- =====================================================================
-- RaggedStripe: rows are a permutation of the flat-mapped striped lanes
-- =====================================================================



private theorem filterMap_ite_none_some {α β : Type} (l : List α) (p : α → Bool) (f : α → β) :
    l.filterMap (fun x => if p x then none else some (f x)) = (l.filter (fun x => !p x)).map f := by
  induction l with
  | nil => rfl
  | cons x xs ih => by_cases h : p x <;> simp [h, ih]

private theorem rows_ragged_filter (c : Config) :
    rows layout c =
      ((List.range c.n).filter (fun i => !(i % width c == width c - 1))).map
        (fun i : Nat => (i, c.base + c.step * (i : Int))) := by
  unfold rows
  have hFM : (List.range c.n).filterMap (fun i => (layout.read c i).map (fun v => (i, v))) =
      (List.range c.n).filterMap (fun i : Nat =>
        if i % width c == width c - 1 then none else some (i, c.base + c.step * (i : Int))) := by
    apply filterMap_congr'
    intro i hi
    by_cases h : (i % width c == width c - 1) = true
    · have heq : i % width c = width c - 1 := beq_iff_eq.mp h
      simp [layout, h, heq]
    · have hf : (i % width c == width c - 1) = false := Bool.eq_false_of_ne_true h
      have heq : i % width c ≠ width c - 1 := by intro he; exact h (by rw [he]; simp)
      simp [layout, h, hf, heq]
  rw [hFM]
  rw [filterMap_ite_none_some]





private theorem ragged_rows_perm (c : Config) :
    (rows layout c).Perm ((layout.lanes c).flatMap lanePoints) := by
  rw [rows_ragged_filter c]
  have hw : 0 < width c := by dsimp [width]; omega
  let laneAt : Nat → Lane := fun r =>
    lane c.n r (width c) (c.base + c.step * (r : Int)) (c.step * width c)
  have hlanes : layout.lanes c = (List.range (min c.n (width c - 1))).map laneAt := by
    dsimp [layout, laneAt]
  rw [hlanes]
  have hL : (((List.range c.n).filter (fun i => !(i % width c == width c - 1))).map
      (fun i : Nat => (i, c.base + c.step * (i : Int)))).Nodup := by
    apply nodup_map_of_injective
    · intro i hi j hj h
      exact congrArg Prod.fst h
    · exact List.nodup_range.filter _
  have hcross : ∀ r1 r2, r1 < min c.n (width c - 1) → r2 < min c.n (width c - 1) →
      r1 ≠ r2 → ∀ x ∈ lanePoints (laneAt r1), ∀ y ∈ lanePoints (laneAt r2), x ≠ y := by
    intro r1 r2 hr1 hr2 hrne x hx y hy heq
    rcases (mem_lanePoints _ x).mp hx with ⟨j1, hj1, hxv⟩
    rcases (mem_lanePoints _ y).mp hy with ⟨j2, hj2, hyv⟩
    have hfst := congrArg Prod.fst (hxv.symm.trans (heq.trans hyv))
    dsimp [laneAt, lane] at hfst
    have hm1 : (r1 + j1 * width c) % width c = r1 := by
      rw [Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt (by omega)]
    have hm2 : (r2 + j2 * width c) % width c = r2 := by
      rw [Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt (by omega)]
    have hr : r1 = r2 := by
      rw [← hm1, ← hm2, hfst]
    exact hrne hr
  have hR2gen : ∀ xs : List Nat, xs.Nodup → (∀ a ∈ xs, a < min c.n (width c - 1)) →
      xs.Pairwise (fun r1 r2 => ∀ x ∈ lanePoints (laneAt r1),
        ∀ y ∈ lanePoints (laneAt r2), x ≠ y) := by
    intro xs
    induction xs with
    | nil => simp
    | cons a as ih =>
        intro hnd hbound
        rw [List.nodup_cons] at hnd
        rcases hnd with ⟨ha_not, hnd_as⟩
        rw [List.pairwise_cons]
        constructor
        · intro b hb
          apply hcross a b (hbound a (by simp)) (hbound b (by simp [hb]))
          intro hr
          subst b
          exact ha_not hb
        · apply ih hnd_as
          intro b hb
          exact hbound b (by simp [hb])
  have hR2 := hR2gen (List.range (min c.n (width c - 1))) List.nodup_range
    (fun a ha => List.mem_range.mp ha)
  have hR : ((List.range (min c.n (width c - 1))).flatMap (fun r => lanePoints (laneAt r))).Nodup := by
    rw [List.nodup_iff_pairwise_ne, List.pairwise_flatMap]
    constructor
    · intro r hr
      apply lanePoints_nodup
      dsimp [laneAt, lane]
      simp [hw]
    · exact hR2
  rw [List.flatMap_map]
  apply (List.perm_ext_iff_of_nodup hL hR).mpr
  intro x
  constructor
  · intro hx
    rcases List.mem_map.mp hx with ⟨i, hi, rfl⟩
    have hin : i < c.n := (List.mem_range.mp (List.mem_filter.mp hi).1)
    have hbeq : (i % width c == width c - 1) = false := by
      have hf : (!(i % width c == width c - 1)) = true := (List.mem_filter.mp hi).2
      simpa using hf
    have hneq : i % width c ≠ width c - 1 := by
      intro h
      rw [h] at hbeq
      simp at hbeq
    let r := i % width c
    let j := i / width c
    have hw2 : 2 ≤ width c := by
      by_cases hw1 : width c = 1
      · have hn : i % width c = width c - 1 := by
          rw [hw1]
          simpa using Nat.mod_one i
        exact False.elim (hneq hn)
      · omega
    have hr : r < min c.n (width c - 1) := by
      apply Nat.lt_min.mpr
      constructor
      · exact Nat.lt_of_le_of_lt (Nat.mod_le i (width c)) hin
      · have hmodlt : i % width c < width c := Nat.mod_lt i hw
        omega
    have hi_decomp : i = r + j * width c := by
      dsimp [r, j]
      have hd := Nat.div_add_mod i (width c)
      rw [Nat.mul_comm (width c) (i / width c)] at hd
      omega
    have hj : j < (lane c.n r (width c) (c.base + c.step * (r : Int)) (c.step * width c)).n := by
      unfold lane
      apply (pos_lt_iff r (width c) j c.n hw).mp
      omega
    apply List.mem_flatMap.mpr
    refine ⟨r, List.mem_range.mpr hr, ?_⟩
    apply (mem_lanePoints (laneAt r) _).mpr
    refine ⟨j, by simpa [laneAt, lane] using hj, ?_⟩
    apply Prod.ext
    · dsimp [laneAt, lane]
      omega
    · dsimp [laneAt, lane]
      have hi_decomp' : (i : Int) = (r : Int) + (j : Int) * (width c : Int) := by
        exact_mod_cast hi_decomp
      rw [hi_decomp']
      grind
  · intro hx
    rcases List.mem_flatMap.mp hx with ⟨r, hr, hx⟩
    rcases (mem_lanePoints (laneAt r) x).mp hx with ⟨j, hj, rfl⟩
    have hr' : r < min c.n (width c - 1) := List.mem_range.mp hr
    have hjlt : j < (lane c.n r (width c) (c.base + c.step * (r : Int)) (c.step * width c)).n := by
      simpa [laneAt] using hj
    have hi : r + j * width c < c.n := by
      dsimp [lane] at hjlt
      exact (pos_lt_iff r (width c) j c.n hw).mpr hjlt
    have hmod : (r + j * width c) % width c = r := by
      rw [Nat.mul_comm j (width c), Nat.add_mul_mod_self_left, Nat.mod_eq_of_lt (by omega)]
    have hbeq : ((r + j * width c) % width c == width c - 1) = false := by
      rw [hmod]
      apply beq_eq_false_iff_ne.mpr
      omega
    apply List.mem_map.mpr
    refine ⟨r + j * width c, ?_, ?_⟩
    · apply List.mem_filter.mpr
      exact ⟨List.mem_range.mpr hi, by simpa using hbeq⟩
    · apply Prod.ext
      · dsimp [laneAt, lane]
      · dsimp [laneAt, lane]
        push_cast
        grind

private theorem count_flatMap_lanes (ls : List Lane) (b : Lane) :
    ((ls.flatMap lanePoints).map (fun r : Nat × Int =>
      (List.range b.n).countP (fun i : Nat => r.2 == b.base + b.step * (i : Int)))).sum =
    (ls.map (joinCount · b)).sum := by
  induction ls with
  | nil => simp
  | cons a as ih =>
      simp only [List.flatMap_cons, List.map_append, List.sum_append, List.map_cons]
      rw [lane_residue_join a b, ih]
      simp

theorem sound_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.RaggedStripe.ResidueJoin.Goal := by
  intro c b
  have hp := (ragged_rows_perm c).map (fun r : Nat × Int =>
    (List.range b.n).countP (fun i : Nat => r.2 == b.base + b.step * (i : Int)))
  rw [perm_sum_nat hp]
  exact count_flatMap_lanes (layout.lanes c) b


-- =====================================================================
-- Generic stripe arithmetic: per-lane deleted sums at positive stride
-- =====================================================================

private theorem laneValAt_progress_mul (a : Lane) (hspos : 0 < a.stride) (q : Nat)
    (r : Progression) (hdlo : (a.stride : Int) ∣ r.lo - (a.start : Int))
    (hstep : r.step = q * a.stride) (k : Nat) :
    laneValAt a (r.lo + (k : Int) * (r.step : Int)) =
      firstAt a r + (k : Int) * slopeAt a r := by
  unfold laneValAt firstAt slopeAt
  obtain ⟨t, ht⟩ := hdlo
  have ht' : r.lo - (a.start : Int) = (t : Int) * (a.stride : Int) := by
    rw [ht, Int.mul_comm]
  have hdivt : (r.lo - (a.start : Int)) / (a.stride : Int) = t := by
    rw [ht']
    exact Int.ediv_eq_of_eq_mul_left (by exact_mod_cast (Nat.ne_of_gt hspos)) rfl
  have hstep' : (r.step : Int) = (q : Int) * (a.stride : Int) := by
    rw [hstep]
    push_cast
    grind
  have hnum : r.lo + (k : Int) * (r.step : Int) - (a.start : Int) =
      (t + (k : Int) * (q : Int)) * (a.stride : Int) := by
    rw [hstep']
    rw [show (k : Int) * ((q : Int) * (a.stride : Int)) =
        ((k : Int) * (q : Int)) * (a.stride : Int) by grind]
    have hsplit : r.lo + (k : Int) * (q : Int) * (a.stride : Int) - (a.start : Int) =
        (r.lo - (a.start : Int)) + (k : Int) * (q : Int) * (a.stride : Int) := by omega
    rw [hsplit, ht']
    grind
  have hdiv : (r.lo + (k : Int) * (r.step : Int) - (a.start : Int)) / (a.stride : Int) =
      t + (k : Int) * (q : Int) := by
    rw [hnum]
    exact Int.ediv_eq_of_eq_mul_left (by exact_mod_cast (Nat.ne_of_gt hspos)) rfl
  have hslope : r.step / a.stride = q := by
    rw [hstep]
    exact Nat.mul_div_cancel q hspos
  rw [hdiv, hdivt, hslope]
  push_cast
  grind

private theorem inter_lo_dvd_stride (a : Lane) (m : Progression)
    (hnpos : 0 < (intersection (positions a) m).n) :
    (a.stride : Int) ∣ (intersection (positions a) m).lo - (a.start : Int) := by
  let o := intersection (positions a) m
  have hn : 0 < o.n := by simpa [o] using hnpos
  have hmem0 : contains o o.lo = true := by
    apply (contains_iff_progVals o o.lo).mpr
    unfold progVals
    rw [List.mem_map]
    exact ⟨0, List.mem_range.mpr hn, by simp⟩
  have hpos0 : contains (positions a) o.lo = true := by
    exact ((intersection_contains (positions a) m o.lo).mp (by simpa [o] using hmem0)).1
  obtain ⟨i, hi, hv⟩ := (positions_mem_iff_lane a o.lo).mp hpos0
  refine ⟨(i : Int), ?_⟩
  rw [hv]
  push_cast
  grind

private theorem intersection_step_of_stride (a : Lane) (hspos : 0 < a.stride)
    (m : Progression) (hn2 : 2 ≤ (intersection (positions a) m).n) :
    ∃ q : Nat, (intersection (positions a) m).step = q * a.stride := by
  let o := intersection (positions a) m
  have hnpos : 0 < o.n := by dsimp [o]; omega
  have hn1 : 1 < o.n := by dsimp [o] at hn2 ⊢; omega
  have hmem0 : contains o o.lo = true := by
    apply (contains_iff_progVals o o.lo).mpr
    unfold progVals
    rw [List.mem_map]
    exact ⟨0, List.mem_range.mpr hnpos, by simp⟩
  have hmem1 : contains o (o.lo + (o.step : Int)) = true := by
    apply (contains_iff_progVals o (o.lo + (o.step : Int))).mpr
    unfold progVals
    rw [List.mem_map]
    exact ⟨1, List.mem_range.mpr hn1, by simp [progVal]⟩
  have hpos0 : contains (positions a) o.lo = true := by
    exact ((intersection_contains (positions a) m o.lo).mp (by simpa [o] using hmem0)).1
  have hpos1 : contains (positions a) (o.lo + (o.step : Int)) = true := by
    exact ((intersection_contains (positions a) m (o.lo + (o.step : Int))).mp
      (by simpa [o] using hmem1)).1
  obtain ⟨i0, hi0, hv0⟩ := (positions_mem_iff_lane a o.lo).mp hpos0
  obtain ⟨i1, hi1, hv1⟩ := (positions_mem_iff_lane a (o.lo + (o.step : Int))).mp hpos1
  have hdiff : ((a.start + i1 * a.stride : Nat) : Int) -
      ((a.start + i0 * a.stride : Nat) : Int) =
      ((i1 : Int) - (i0 : Int)) * (a.stride : Int) := by
    push_cast
    grind
  have hstepeq : (o.step : Int) = ((i1 : Int) - (i0 : Int)) * (a.stride : Int) := by
    rw [← hdiff]
    omega
  have hsteppos : (0 : Int) < o.step := by
    dsimp [o]
    exact_mod_cast intersection_step_pos (positions a) m
  have hi10 : i0 ≤ i1 := by
    by_cases hle : i0 ≤ i1
    · exact hle
    · exfalso
      have hlt : (i1 : Int) < i0 := by omega
      have hneg : (i1 : Int) - (i0 : Int) < 0 := by omega
      have hsposI : (0 : Int) < a.stride := by exact_mod_cast hspos
      have hmulneg : ((i1 : Int) - (i0 : Int)) * (a.stride : Int) < 0 := by
        exact Int.mul_neg_of_neg_of_pos hneg hsposI
      omega
  have hcast : ((i1 - i0 : Nat) : Int) = (i1 : Int) - (i0 : Int) := by omega
  refine ⟨i1 - i0, ?_⟩
  have hstepeq' : (o.step : Int) = ((i1 - i0 : Nat) : Int) * (a.stride : Int) := by
    rw [hcast]
    exact hstepeq
  have hnat : (i1 - i0) * a.stride = o.step := by
    exact_mod_cast hstepeq'.symm
  simpa [o] using hnat.symm

private theorem laneValAt_position (a : Lane) (hspos : 0 < a.stride) (i : Nat) :
    laneValAt a (a.start + i * a.stride : Nat) = a.base + (i : Int) * a.step := by
  unfold laneValAt
  have hsub : ((a.start + i * a.stride : Nat) : Int) - (a.start : Int) =
      (i : Int) * (a.stride : Int) := by
    push_cast
    omega
  rw [hsub]
  have hdiv : ((i : Int) * (a.stride : Int)) / (a.stride : Int) = (i : Int) := by
    exact Int.ediv_eq_of_eq_mul_left (by exact_mod_cast (Nat.ne_of_gt hspos)) rfl
  rw [hdiv]

private theorem lanePositions_nodup_stride (a : Lane) (hspos : 0 < a.stride) :
    (lanePositions a).Nodup := by
  unfold lanePositions
  apply nodup_map_of_injective
  · intro x hx y hy h
    have hnat : a.start + x * a.stride = a.start + y * a.stride := by exact_mod_cast h
    have hmul : x * a.stride = y * a.stride := Nat.add_left_cancel hnat
    exact Nat.eq_of_mul_eq_mul_right hspos hmul
  · exact List.nodup_range

private theorem deletedSum_eq_sum_pos (a : Lane) (hspos : 0 < a.stride) (m : Progression) :
    deletedSum a m =
      (((lanePositions a).filter (fun p => contains m p)).map (fun p => laneValAt a p)).sum := by
  let o := intersection (positions a) m
  have hostep : 0 < o.step := by dsimp [o]; exact intersection_step_pos (positions a) m
  have hnodO : (progVals o).Nodup := progVals_nodup o hostep
  have hposnod := lanePositions_nodup_stride a hspos
  have hfilternod : ((lanePositions a).filter (fun p => contains m p)).Nodup :=
    nodup_filter (lanePositions a) hposnod (fun p => contains m p)
  have hperm : List.Perm (progVals o) ((lanePositions a).filter (fun p => contains m p)) := by
    apply perm_of_nodup_mem _ _ hnodO hfilternod
    intro p
    rw [← contains_iff_progVals o p]
    rw [List.mem_filter, mem_lanePositions_iff]
    dsimp [o]
    rw [intersection_contains]
  have hsumperm : ((progVals o).map (fun p => laneValAt a p)).sum =
      (((lanePositions a).filter (fun p => contains m p)).map (fun p => laneValAt a p)).sum :=
    perm_sum_eq (List.Perm.map (fun p => laneValAt a p) hperm)
  by_cases hn0 : o.n = 0
  · have hlen0 : ((lanePositions a).filter (fun p => contains m p)).length = 0 := by
      rw [← hperm.length_eq]
      simp [progVals, hn0]
    have hnil : (lanePositions a).filter (fun p => contains m p) = [] :=
      List.length_eq_zero_iff.mp hlen0
    simp [hnil, deletedSum, o, hn0, tri, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  · have hnpos : 0 < o.n := by omega
    have hmap : (progVals o).map (fun p => laneValAt a p) =
        (List.range o.n).map (fun k : Nat => firstAt a o + (k : Int) * slopeAt a o) := by
      unfold progVals
      rw [List.map_map]
      apply List.map_congr_left
      intro k hk
      by_cases hn2 : 2 ≤ o.n
      · obtain ⟨q, hq⟩ := intersection_step_of_stride a hspos m (by simpa [o] using hn2)
        exact laneValAt_progress_mul a hspos q o
          (by simpa [o] using inter_lo_dvd_stride a m (by simpa [o] using hnpos))
          (by simpa [o] using hq) k
      · have hk0 : k = 0 := by
          have hklt := List.mem_range.mp hk
          omega
        subst k
        simp [progVal]
        rw [firstAt_eq_laneValAt]
    rw [← hsumperm, hmap, sum_range_linear]
    rfl

private theorem lane_delete_sum_pos (a : Lane) (hspos : 0 < a.stride) (m : Progression) :
    (((lanePositions a).filter (fun p => !contains m p)).map (fun p => laneValAt a p)).sum =
      partialSum a a.n - deletedSum a m := by
  have htot : ((lanePositions a).map (fun p => laneValAt a p)).sum = partialSum a a.n := by
    unfold lanePositions
    rw [List.map_map]
    change ((List.range a.n).map (fun i : Nat => laneValAt a (a.start + i * a.stride : Nat))).sum =
      partialSum a a.n
    have hval : (List.range a.n).map (fun i : Nat => laneValAt a (a.start + i * a.stride : Nat)) =
        (List.range a.n).map (fun i : Nat => a.base + (i : Int) * a.step) := by
      apply List.map_congr_left
      intro i hi
      exact laneValAt_position a hspos i
    rw [hval, partialSum_eq_sum]
  have hpart : ((lanePositions a).map (fun p => laneValAt a p)).sum =
      (((lanePositions a).filter (fun p => contains m p)).map (fun p => laneValAt a p)).sum +
      (((lanePositions a).filter (fun p => !contains m p)).map (fun p => laneValAt a p)).sum := by
    induction (lanePositions a) with
    | nil => simp
    | cons x xs ih =>
        by_cases h : contains m x <;> simp [h, ih] <;> omega
  rw [htot] at hpart
  rw [deletedSum_eq_sum_pos a hspos m]
  omega

private theorem lanePoints_filter_sum_pos (a : Lane) (hspos : 0 < a.stride) (m : Progression) :
    (((lanePoints a).filter (fun r => !contains m r.1)).map Prod.snd).sum =
      (((lanePositions a).filter (fun p => !contains m p)).map (fun p => laneValAt a p)).sum := by
  unfold lanePoints lanePositions
  induction (List.range a.n) with
  | nil => simp
  | cons i is ih =>
      simp only [List.map_cons, List.filter_cons, List.sum_cons]
      have hval : laneValAt a (a.start + i * a.stride : Nat) = a.base + (i : Int) * a.step :=
        laneValAt_position a hspos i
      have hval' : laneValAt a ((a.start : Int) + (i : Int) * (a.stride : Int)) =
          a.base + (i : Int) * a.step := by
        simpa [Int.natCast_add, Int.natCast_mul] using hval
      by_cases h : contains m ((a.start : Int) + (i : Int) * (a.stride : Int)) <;>
        simp [h, ih, hval', Int.natCast_add, Int.natCast_mul]

private theorem lane_delete_points (a : Lane) (hspos : 0 < a.stride) (m : Progression) :
    (((lanePoints a).filter (fun r => !contains m r.1)).map Prod.snd).sum =
      partialSum a a.n - deletedSum a m := by
  rw [lanePoints_filter_sum_pos a hspos m]
  exact lane_delete_sum_pos a hspos m

private theorem delete_flatMap_lanes (ls : List Lane) (mask : Progression)
    (hstride : ∀ a ∈ ls, 0 < a.stride) :
    (((ls.flatMap lanePoints).filter (fun r => !contains mask r.1)).map Prod.snd).sum =
      (ls.map (fun a => partialSum a a.n - deletedSum a mask)).sum := by
  revert hstride
  induction ls with
  | nil => intro h; simp
  | cons a as ih =>
      intro h
      have ha : 0 < a.stride := h a (by simp)
      have has : ∀ x ∈ as, 0 < x.stride := by intro x hx; exact h x (by simp [hx])
      simp only [List.flatMap_cons, List.filter_append, List.map_append, List.sum_append, List.map_cons]
      rw [lane_delete_points a ha mask, ih has]
      simp

theorem sound_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.RaggedStripe.DeleteProgression.Goal := by
  intro c mask
  have hp := (ragged_rows_perm c).filter (fun r : Nat × Int => !contains mask r.1)
  rw [perm_sum_eq (hp.map Prod.snd)]
  apply delete_flatMap_lanes (layout.lanes c) mask
  intro a ha
  rcases List.mem_map.mp ha with ⟨r, hr, rfl⟩
  dsimp [layout, lane]
  dsimp [width]
  omega


-- =====================================================================
-- Generic stripe arithmetic: aligned products at positive stride
-- =====================================================================

private theorem inter_lo_dvd_stride_right (a b : Lane)
    (hnpos : 0 < (intersection (positions a) (positions b)).n) :
    (b.stride : Int) ∣ (intersection (positions a) (positions b)).lo - (b.start : Int) := by
  let o := intersection (positions a) (positions b)
  have hn : 0 < o.n := by simpa [o] using hnpos
  have hmem0 : contains o o.lo = true := by
    apply (contains_iff_progVals o o.lo).mpr
    unfold progVals
    rw [List.mem_map]
    exact ⟨0, List.mem_range.mpr hn, by simp⟩
  have hpos0 : contains (positions b) o.lo = true := by
    exact ((intersection_contains (positions a) (positions b) o.lo).mp (by simpa [o] using hmem0)).2
  obtain ⟨i, hi, hv⟩ := (positions_mem_iff_lane b o.lo).mp hpos0
  refine ⟨(i : Int), ?_⟩
  rw [hv]
  push_cast
  grind

private theorem intersection_step_of_stride_right (a b : Lane) (hbspos : 0 < b.stride)
    (hn2 : 2 ≤ (intersection (positions a) (positions b)).n) :
    ∃ q : Nat, (intersection (positions a) (positions b)).step = q * b.stride := by
  let o := intersection (positions a) (positions b)
  have hnpos : 0 < o.n := by dsimp [o]; omega
  have hn1 : 1 < o.n := by dsimp [o] at hn2 ⊢; omega
  have hmem0 : contains o o.lo = true := by
    apply (contains_iff_progVals o o.lo).mpr
    unfold progVals
    rw [List.mem_map]
    exact ⟨0, List.mem_range.mpr hnpos, by simp⟩
  have hmem1 : contains o (o.lo + (o.step : Int)) = true := by
    apply (contains_iff_progVals o (o.lo + (o.step : Int))).mpr
    unfold progVals
    rw [List.mem_map]
    exact ⟨1, List.mem_range.mpr hn1, by simp [progVal]⟩
  have hpos0 : contains (positions b) o.lo = true := by
    exact ((intersection_contains (positions a) (positions b) o.lo).mp (by simpa [o] using hmem0)).2
  have hpos1 : contains (positions b) (o.lo + (o.step : Int)) = true := by
    exact ((intersection_contains (positions a) (positions b) (o.lo + (o.step : Int))).mp
      (by simpa [o] using hmem1)).2
  obtain ⟨i0, hi0, hv0⟩ := (positions_mem_iff_lane b o.lo).mp hpos0
  obtain ⟨i1, hi1, hv1⟩ := (positions_mem_iff_lane b (o.lo + (o.step : Int))).mp hpos1
  have hdiff : ((b.start + i1 * b.stride : Nat) : Int) -
      ((b.start + i0 * b.stride : Nat) : Int) =
      ((i1 : Int) - (i0 : Int)) * (b.stride : Int) := by
    push_cast
    grind
  have hstepeq : (o.step : Int) = ((i1 : Int) - (i0 : Int)) * (b.stride : Int) := by
    rw [← hdiff]
    omega
  have hsteppos : (0 : Int) < o.step := by
    dsimp [o]
    exact_mod_cast intersection_step_pos (positions a) (positions b)
  have hi10 : i0 ≤ i1 := by
    by_cases hle : i0 ≤ i1
    · exact hle
    · exfalso
      have hlt : (i1 : Int) < i0 := by omega
      have hneg : (i1 : Int) - (i0 : Int) < 0 := by omega
      have hsposI : (0 : Int) < b.stride := by exact_mod_cast hbspos
      have hmulneg : ((i1 : Int) - (i0 : Int)) * (b.stride : Int) < 0 := by
        exact Int.mul_neg_of_neg_of_pos hneg hsposI
      omega
  have hcast : ((i1 - i0 : Nat) : Int) = (i1 : Int) - (i0 : Int) := by omega
  refine ⟨i1 - i0, ?_⟩
  have hstepeq' : (o.step : Int) = ((i1 - i0 : Nat) : Int) * (b.stride : Int) := by
    rw [hcast]
    exact hstepeq
  have hnat : (i1 - i0) * b.stride = o.step := by
    exact_mod_cast hstepeq'.symm
  simpa [o] using hnat.symm

private theorem lanePoints_inner_sum_pos (a b : Lane) (hspos : 0 < a.stride) (hbspos : 0 < b.stride) :
    ((lanePoints a).map (fun r => ((List.range b.n).map (fun i : Nat =>
      if r.1 == b.start + i * b.stride then r.2 * (b.base + b.step * (i : Int)) else 0)).sum)).sum =
    (((lanePositions a).filter (fun p => contains (positions b) p)).map
      (fun p => laneValAt a p * laneValAt b p)).sum := by
  unfold lanePoints lanePositions
  rw [sum_filter_eq_sum_ite]
  rw [List.map_map, List.map_map]
  apply congrArg List.sum
  apply List.map_congr_left
  intro i hi
  change ((List.range b.n).map (fun j : Nat =>
      if a.start + i * a.stride == b.start + j * b.stride then
        (a.base + (i : Int) * a.step) * (b.base + b.step * (j : Int)) else 0)).sum =
    if contains (positions b) ((a.start + i * a.stride : Nat) : Int) then
      laneValAt a ((a.start + i * a.stride : Nat) : Int) *
        laneValAt b ((a.start + i * a.stride : Nat) : Int) else 0
  have hi' : i < a.n := List.mem_range.mp hi
  have hpoint := lane_inner_sum b hbspos (a.start + i * a.stride) (a.base + (i : Int) * a.step)
  rw [hpoint]
  have hval : laneValAt a ((a.start + i * a.stride : Nat) : Int) = a.base + (i : Int) * a.step :=
    laneValAt_position a hspos i
  rw [hval]

private theorem aligned_eq_sum_pos (a b : Lane) (hspos : 0 < a.stride) (hbspos : 0 < b.stride) :
    aligned a b =
      (((lanePositions a).filter (fun p => contains (positions b) p)).map
        (fun p => laneValAt a p * laneValAt b p)).sum := by
  let o := intersection (positions a) (positions b)
  have hostep : 0 < o.step := by dsimp [o]; exact intersection_step_pos (positions a) (positions b)
  have hnodO : (progVals o).Nodup := progVals_nodup o hostep
  have hposnod : (lanePositions a).Nodup := lanePositions_nodup_stride a hspos
  have hfilternod : ((lanePositions a).filter (fun p => contains (positions b) p)).Nodup :=
    nodup_filter (lanePositions a) hposnod (fun p => contains (positions b) p)
  have hperm : List.Perm (progVals o)
      ((lanePositions a).filter (fun p => contains (positions b) p)) := by
    apply perm_of_nodup_mem _ _ hnodO hfilternod
    intro p
    rw [← contains_iff_progVals o p]
    rw [List.mem_filter, mem_lanePositions_iff]
    dsimp [o]
    rw [intersection_contains]
  have hsumperm : ((progVals o).map (fun p => laneValAt a p * laneValAt b p)).sum =
      (((lanePositions a).filter (fun p => contains (positions b) p)).map
        (fun p => laneValAt a p * laneValAt b p)).sum :=
    perm_sum_eq (List.Perm.map (fun p => laneValAt a p * laneValAt b p) hperm)
  by_cases hn0 : o.n = 0
  · have hlen0 : ((lanePositions a).filter (fun p => contains (positions b) p)).length = 0 := by
      rw [← hperm.length_eq]
      simp [progVals, hn0]
    have hnil : (lanePositions a).filter (fun p => contains (positions b) p) = [] :=
      List.length_eq_zero_iff.mp hlen0
    simp [hnil, aligned, o, hn0, tri, squares, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  · have hnpos : 0 < o.n := by omega
    have hmap : (progVals o).map (fun p => laneValAt a p * laneValAt b p) =
        (List.range o.n).map (fun k : Nat =>
          (firstAt a o + (k : Int) * slopeAt a o) *
          (firstAt b o + (k : Int) * slopeAt b o)) := by
      unfold progVals
      rw [List.map_map]
      apply List.map_congr_left
      intro k hk
      change laneValAt a (o.lo + (k : Int) * (o.step : Int)) *
        laneValAt b (o.lo + (k : Int) * (o.step : Int)) =
          (firstAt a o + (k : Int) * slopeAt a o) *
          (firstAt b o + (k : Int) * slopeAt b o)
      by_cases hn2 : 2 ≤ o.n
      · obtain ⟨qa, hqa⟩ := intersection_step_of_stride a hspos (positions b) (by simpa [o] using hn2)
        obtain ⟨qb, hqb⟩ := intersection_step_of_stride_right a b hbspos (by simpa [o] using hn2)
        rw [laneValAt_progress_mul a hspos qa o
              (by simpa [o] using inter_lo_dvd_stride a (positions b) (by simpa [o] using hnpos))
              (by simpa [o] using hqa) k,
            laneValAt_progress_mul b hbspos qb o
              (by simpa [o] using inter_lo_dvd_stride_right a b (by simpa [o] using hnpos))
              (by simpa [o] using hqb) k]
      · have hk0 : k = 0 := by
          have hklt := List.mem_range.mp hk
          omega
        subst k
        simp [progVal]
        rw [firstAt_eq_laneValAt, firstAt_eq_laneValAt]
    rw [← hsumperm, hmap, sum_range_quadratic]
    unfold aligned
    dsimp [o]

private theorem lane_aligned_pos (a b : Lane) (hspos : 0 < a.stride) (hbspos : 0 < b.stride) :
    ((lanePoints a).map (fun r => ((List.range b.n).map (fun i : Nat =>
      if r.1 == b.start + i * b.stride then r.2 * (b.base + b.step * (i : Int)) else 0)).sum)).sum =
    aligned a b := by
  rw [lanePoints_inner_sum_pos a b hspos hbspos]
  exact (aligned_eq_sum_pos a b hspos hbspos).symm

private theorem aligned_flatMap_lanes (ls : List Lane) (b : Lane) (hbspos : 0 < b.stride)
    (hstride : ∀ a ∈ ls, 0 < a.stride) :
    ((ls.flatMap lanePoints).map (fun r : Nat × Int =>
      ((List.range b.n).map (fun i : Nat =>
        if r.1 == b.start + i * b.stride then r.2 * (b.base + b.step * (i : Int)) else 0)).sum)).sum =
    (ls.map (aligned · b)).sum := by
  revert hstride
  induction ls with
  | nil => intro h; simp
  | cons a as ih =>
      intro h
      have ha : 0 < a.stride := h a (by simp)
      have has : ∀ x ∈ as, 0 < x.stride := by intro x hx; exact h x (by simp [hx])
      simp only [List.flatMap_cons, List.map_append, List.sum_append, List.map_cons]
      rw [lane_aligned_pos a b ha hbspos, ih has]
      simp

theorem sound_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.RaggedStripe.AlignedProduct.Goal := by
  intro c b hb
  have hp := (ragged_rows_perm c).map (fun r : Nat × Int =>
    ((List.range b.n).map (fun i : Nat =>
      if r.1 == b.start + i * b.stride then r.2 * (b.base + b.step * (i : Int)) else 0)).sum)
  rw [perm_sum_eq hp]
  apply aligned_flatMap_lanes (layout.lanes c) b hb
  intro a ha
  rcases List.mem_map.mp ha with ⟨r, hr, rfl⟩
  dsimp [layout, lane]
  dsimp [width]
  omega

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.RaggedStripeProgressions
