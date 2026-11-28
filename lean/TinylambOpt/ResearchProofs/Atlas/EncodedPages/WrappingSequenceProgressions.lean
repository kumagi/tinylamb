import TinylambOpt.ResearchProofs.SharedPairs.Pair_24c46d0fee
import TinylambOpt.ResearchProofs.SharedPairs.Pair_960149f8b0
import TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_c7ee8ca54f
import TinylambOpt.ResearchGoals.Atlas.EncodedPages
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0f7378ab1d

open TinylambOpt.ResearchProofs.SharedPairs.Pair_24c46d0fee.V1 (wlanes_sum wlanes_sum_nat wstriped wstriped_nat)

open TinylambOpt.ResearchProofs.SharedPairs.Pair_960149f8b0.V1 (wrows)

open TinylambOpt.ResearchProofs.SharedPairs.Pair_326064a74c.V1 (bValueAt range_filter_eq_const)

open TinylambOpt.ResearchProofs.SharedPairs.Pair_c7ee8ca54f.V1 (bezout_reduced_inverse bezout_spec choose2_succ common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem contains_values_iff countP_eq_sum count_affine_ne count_eq_one_of_mem_nodup count_take_get deletedSum_of_n_zero div_eq_one_of_bounds even_or_odd filter_map_eq_map_filter first_le_of_congruence first_root_dvd intersection_contains intersection_step_pos joinCount_const lane_n_eq lane_step_zero list_map_append list_sum_append_int list_sum_perm mem_of_bounds_dvd mem_progVals mod_step_count nodup_filter_bool partialSum_const_aux partialSum_eq_sum partialSum_of_n_zero partialSum_succ period_dvd_delta perm_progVals_intersection progMem progVal progVals progVals_nodup progVals_nodup_aux range_filter_mod_eq range_succ_map' range_succ_map_sum reduced_coprime root_dvd span_contains_iff squares_succ stripedValue stripedValue_residue striped_sum striped_sum_nat striped_sum_partition striped_sum_partition_nat succ_div_step succ_mod_step sum_eq_single sum_filter_map_snd_eq sum_ite_contains sum_map_zero sum_map_zero_nat sum_not_contains sum_progVals_filter sum_range_add sum_range_const_nat sum_range_get_count sum_range_ite_nat sum_range_mul_const sum_range_trunc sum_range_trunc_int sum_update sum_update_nat tri_succ wlanes_zero wlanes_zero_nat wmake)

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `WrappingSequence.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout
  c).map (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `WrappingSequence.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
- `WrappingSequence.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.WrappingSequenceProgressions
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0f7378ab1d.V1 (sum_affine)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence

-- =====================================================================
-- Finite-progression foundations (adapted from the verified sibling
-- proof in ResearchProofs/Atlas/EncodedPages4.lean).
-- =====================================================================






























-- Striped-page decomposition helpers (adapted from Atlas_EncodedPages_G2).






























-- =====================================================================
-- WrappingSequence goals
-- =====================================================================

namespace GoalProofs

open TinylambOpt.ResearchGoals.Atlas.EncodedPages




end GoalProofs

namespace GoalProofs

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence





















end GoalProofs

namespace GoalProofs

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence




theorem sound_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence.ResidueJoin.Goal := by
  intro c b
  rw [wstriped_nat c (fun v => (List.range b.n).countP
    (fun k : Nat => v == b.base + b.step * (k : Int)))]
  rw [wlanes_sum_nat c (fun a => joinCount a b)
    (wlanes_zero_nat c (fun a => joinCount a b) (by
      intro a ha
      have hvn : (values a).n = 0 := by dsimp [values]; exact ha
      have hinter : intersection (values a) (values b) = ⟨0, 1, 0⟩ := by
        unfold intersection
        rw [if_pos (by simp [hvn])]
        rfl
      unfold joinCount
      rw [hinter]
      simp))]

  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  have hrp : r < width c := List.mem_range.mp hr
  let K := (c.n - r + width c - 1) / width c
  let cnt := (List.range b.n).countP (fun k : Nat =>
    c.base + c.step * (r : Int) == b.base + b.step * (k : Int))
  rw [show ((List.range K).map (fun q : Nat => (List.range b.n).countP
      (fun k : Nat => c.base + c.step * (r : Int) == b.base + b.step * (k : Int)))).sum =
      K * cnt by simpa [cnt] using (sum_range_const_nat K cnt)]
  rw [joinCount_const (lane c.n r (width c) (c.base + c.step * (r : Int)) 0)
    (lane_step_zero c r) b]
  rw [lane_n_eq]
  simp [K, cnt, lane]

theorem sound_DeleteProgression :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence.DeleteProgression.Goal := by
  intro c mask
  rw [sum_filter_map_snd_eq (rows layout c) mask]
  rw [wstriped c (fun i v => if !contains mask i then v else 0)]
  rw [wlanes_sum c (fun a => partialSum a a.n - deletedSum a mask)
    (wlanes_zero c (fun a => partialSum a a.n - deletedSum a mask) (by
      intro a ha
      rw [partialSum_of_n_zero a ha, deletedSum_of_n_zero a mask ha]
      simp))]

  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  have hrp : r < width c := List.mem_range.mp hr
  let K := (c.n - r + width c - 1) / width c
  let v := c.base + c.step * (r : Int)
  let a : Lane := lane c.n r (width c) v 0
  have ha_n : a.n = K := by dsimp [a, K]; exact lane_n_eq c r
  have hp_pos : 0 < (positions a).step := by dsimp [a, positions, lane]; dsimp [width]; omega
  have hposvals : progVals (positions a) = ((List.range K).map (fun q : Nat => (r + q * width c : Nat))).map (fun x : Nat => (x : Int)) := by
    dsimp [progVals, positions, a, K]
    simp [lane]
  have hcnt : ((progVals (positions a)).filter (contains mask)).length =
      (List.range K).countP (fun q : Nat => contains mask (r + q * width c)) := by
    rw [hposvals]
    rw [filter_map_eq_map_filter (fun x : Nat => (x : Int))
      ((List.range K).map (fun q : Nat => r + q * width c)) (contains mask)]
    simp only [List.length_map]
    rw [filter_map_eq_map_filter (fun q : Nat => r + q * width c) (List.range K)
      (fun x : Nat => contains mask (x : Int))]
    simp only [List.length_map]
    rw [List.countP_eq_length_filter]
    apply congrArg List.length
    apply List.filter_congr
    intro q hq
    simp
  have hoverlap : (intersection (positions a) mask).n =
      (List.range K).countP (fun q : Nat => contains mask (r + q * width c)) := by
    have hperm := perm_progVals_intersection (positions a) mask hp_pos
    have hlen : (intersection (positions a) mask).n =
        ((progVals (positions a)).filter (contains mask)).length := by
      simpa [progVals] using hperm.length_eq
    rw [hlen, hcnt]
  have hpsum : partialSum a a.n = (K : Int) * v := by
    rw [ha_n]
    dsimp [a]
    exact partialSum_const_aux (c.base + c.step * (r : Int)) 0 rfl K
  have hdsum : deletedSum a mask = ((intersection (positions a) mask).n : Int) * v := by
    unfold deletedSum
    dsimp only
    have hfa : firstAt a (intersection (positions a) mask) = v := by
      unfold firstAt
      change v + (((intersection (positions a) mask).lo - (r : Int)) / (width c : Int)) * 0 = v
      simp
    have hsa : slopeAt a (intersection (positions a) mask) = 0 := by
      unfold slopeAt
      change (((intersection (positions a) mask).step / width c : Nat) : Int) * 0 = 0
      simp
    rw [hfa, hsa]
    grind
  change ((List.range K).map (fun q : Nat => if !contains mask (r + q * width c) then v else 0)).sum = _
  rw [show ((List.range K).map (fun q : Nat => if !contains mask (r + q * width c) then v else 0)).sum =
      v * ((K : Int) - ((List.range K).countP (fun q : Nat => contains mask (r + q * width c)) : Int)) by
        simpa [Int.natCast_add, Int.natCast_mul, v, K] using
          (sum_not_contains v mask (width c) r K)]
  rw [hpsum, hdsum, hoverlap]
  simp [a, v]
  grind

end GoalProofs


-- =====================================================================
-- Round 2: AlignedProduct for WrappingSequence.
-- The layout is striped with period width c and each lane is constant,
-- so aligned a b collapses to a linear moment sum over the intersection
-- of the lane positions with the positions of b.
-- =====================================================================

namespace GoalProofs

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence


private theorem sum_ite_eq_filter {α : Type} (l : List α) (p : α → Bool) (f : α → Int) :
    ((l.map (fun i => if p i then f i else 0)).sum) = ((l.filter p).map f).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x = true <;> simp [h, ih]


private theorem sum_range_mul_const_int (f : Nat → Int) (n : Nat) (c : Int) :
    ((List.range n).map (fun i => c * f i)).sum = c * ((List.range n).map f).sum := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [show n + 1 = Nat.succ n by omega, List.range_succ, List.map_append, List.sum_append,
        List.map_append, List.sum_append]
      simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
      rw [ih]
      grind


private theorem aligned_of_n_zero (a : Lane) (ha : a.n = 0) (b : Lane) : aligned a b = 0 := by
  unfold aligned
  have hint : intersection (positions a) (positions b) = ⟨0, 1, 0⟩ := by
    dsimp [positions]
    unfold intersection
    rw [if_pos (by simp [ha])]
    rfl
  rw [hint]
  simp [tri, squares, TinylambOpt.ResearchGoals.PairAggregates.choose2]

/-- For a fixed physical ordinal, exactly one b-index can match (b.stride>0),
    so the inner sum collapses to the single b value. -/
private theorem inner_affine_nat (b : Lane) (hb : 0 < b.stride) (P : Nat) (v : Int) :
    ((List.range b.n).map (fun j : Nat =>
      if P == b.start + j * b.stride then v * (b.base + b.step * (j : Int)) else 0)).sum =
    if contains (positions b) (P : Int) then v * bValueAt b (P : Int) else 0 := by
  by_cases hc : contains (positions b) (P : Int) = true
  · rw [if_pos hc]
    have hmem := (contains_iff_mem (positions b) (P : Int)).mp hc
    rcases hmem with ⟨j, hj, hjval⟩
    unfold progVal at hjval
    dsimp [positions] at hjval
    have hbneI : (b.stride : Int) ≠ 0 := by exact_mod_cast (Nat.ne_of_gt hb)
    have hdivj : ((P : Int) - (b.start : Int)) / (b.stride : Int) = (j : Int) := by
      rw [hjval]
      have hsub : (b.start : Int) + (j : Int) * (b.stride : Int) - (b.start : Int) =
          (j : Int) * (b.stride : Int) := by omega
      rw [hsub]
      rw [Int.mul_comm (j : Int) (b.stride : Int)]
      exact Int.mul_ediv_cancel_left (j : Int) hbneI
    have hp : ∀ i : Nat, i ∈ List.range b.n →
        (P == b.start + i * b.stride) = (i == j) := by
      intro i hi
      have hil : i < b.n := List.mem_range.mp hi
      by_cases heq : i = j
      · subst i
        have hnat : P = b.start + j * b.stride := by exact_mod_cast hjval
        simp [hnat]
      · have hb1 : (P == b.start + i * b.stride) = false := by
          rw [beq_eq_false_iff_ne]
          intro h
          have hIntEq : (P : Int) = (b.start : Int) + (i : Int) * (b.stride : Int) := by omega
          have hEq2 : (b.start : Int) + (j : Int) * (b.stride : Int) =
              (b.start : Int) + (i : Int) * (b.stride : Int) := by
            rw [← hjval, hIntEq]
          have hmul : (j : Int) * (b.stride : Int) = (i : Int) * (b.stride : Int) := by omega
          have hji : (j : Int) = (i : Int) := Int.eq_of_mul_eq_mul_right hbneI hmul
          exact heq (by exact_mod_cast hji.symm)
        rw [hb1]
        simp [heq]
    rw [sum_ite_eq_filter]
    rw [show (List.range b.n).filter (fun i : Nat => P == b.start + i * b.stride) =
        (List.range b.n).filter (fun i : Nat => i == j) by
      apply List.filter_congr
      intro i hi
      exact hp i hi]
    rw [range_filter_eq_const b.n j (by simpa [positions] using hj)]
    simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
    dsimp [bValueAt]
    rw [hdivj]
    grind
  · rw [if_neg hc]
    rw [sum_ite_eq_filter]
    have hnil : (List.range b.n).filter (fun i : Nat => P == b.start + i * b.stride) = [] := by
      apply List.eq_nil_iff_forall_not_mem.mpr
      intro t ht
      have htlt : t < b.n := List.mem_range.mp (List.mem_filter.mp ht).1
      have heq := (List.mem_filter.mp ht).2
      have hnateq : P = b.start + t * b.stride := Nat.eq_of_beq_eq_true heq
      have hIntEq : (P : Int) = (b.start : Int) + (t : Int) * (b.stride : Int) := by omega
      apply hc
      apply (contains_iff_mem (positions b) (P : Int)).mpr
      refine ⟨t, htlt, ?_⟩
      dsimp [positions]
      unfold progVal
      exact hIntEq
    rw [hnil]
    simp

/-- The value of a constant lane on the intersection progression is a.base,
    and the aligned product expands to the first two moments of the b lane. -/
private theorem aligned_const_pvals_sum (a b : Lane) (ha0 : a.step = 0) (ha_pos : 0 < a.stride)
    (hb : 0 < b.stride) :
    aligned a b = ((progVals (intersection (positions a) (positions b))).map
      (fun P : Int => a.base * bValueAt b P)).sum := by
  let pa : Progression := positions a
  let pb : Progression := positions b
  let R : Progression := intersection pa pb
  change aligned a b = ((progVals R).map (fun P : Int => a.base * bValueAt b P)).sum
  by_cases hRn : R.n = 0
  · rw [show (progVals R) = [] by simp [progVals, hRn]]
    simp [aligned, R, pa, pb, hRn, tri, squares, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  · have hpa_n : pa.n ≠ 0 := by
      intro h
      have hRzero : R = ⟨0, 1, 0⟩ := by
        dsimp [R]
        unfold intersection
        rw [if_pos (by simp [h])]
        rfl
      exact hRn (by rw [hRzero])
    have hpb_n : pb.n ≠ 0 := by
      intro h
      have hRzero : R = ⟨0, 1, 0⟩ := by
        dsimp [R]
        unfold intersection
        rw [if_pos (by simp [h])]
        rfl
      exact hRn (by rw [hRzero])
    have hpa_s : pa.step ≠ 0 := by
      dsimp [pa, positions]
      omega
    have hpb_s : pb.step ≠ 0 := by
      dsimp [pb, positions]
      omega
    have hgap0 : (pb.lo - pa.lo) % (Nat.gcd pa.step pb.step : Int) = 0 := by
      by_cases hg : (pb.lo - pa.lo) % (Nat.gcd pa.step pb.step : Int) = 0
      · exact hg
      · have hif : ((pb.lo - pa.lo) % (pa.step.gcd pb.step : Int) != 0) = true := by
          cases hh : ((pb.lo - pa.lo) % (pa.step.gcd pb.step : Int) != 0) <;> simp_all
        have hRzero : R = ⟨0, 1, 0⟩ := by
          dsimp [R]
          unfold intersection
          rw [if_neg (by simp [hpa_n, hpb_n]), if_neg (by simp [hpa_s]),
            if_neg (by simp [hpb_s]), if_pos hif]
          rfl
        exact False.elim (hRn (by rw [hRzero]))
    have hrstep : R.step = (pa.step / Nat.gcd pa.step pb.step) * pb.step := by
      dsimp [R]
      unfold intersection
      rw [if_neg (by simp [hpa_n, hpb_n]), if_neg (by simp [hpa_s]),
        if_neg (by simp [hpb_s]), if_neg (by simp [hgap0])]
      rfl
    have hrstep' : R.step = (a.stride / Nat.gcd a.stride b.stride) * b.stride := by
      simpa [pa, pb, positions] using hrstep
    have hbs0 : b.stride ≠ 0 := by omega
    have hbs0I : (b.stride : Int) ≠ 0 := by exact_mod_cast hbs0
    have hRnpos : 0 < R.n := Nat.pos_of_ne_zero hRn
    have hrlo_mem : contains R R.lo = true := by
      apply (contains_iff_mem R R.lo).mpr
      refine ⟨0, hRnpos, ?_⟩
      simp [progVal]
    have hpos_mem : contains pb R.lo = true :=
      (intersection_contains pa pb R.lo).mp hrlo_mem |>.2
    rcases (contains_iff_mem pb R.lo).mp hpos_mem with ⟨j0, hj0, hj0val⟩
    unfold progVal at hj0val
    dsimp [pb, positions] at hj0val
    have hdivlo : (R.lo - (b.start : Int)) / (b.stride : Int) = (j0 : Int) := by
      rw [hj0val]
      have hsub : (b.start : Int) + (j0 : Int) * (b.stride : Int) - (b.start : Int) =
          (j0 : Int) * (b.stride : Int) := by omega
      rw [hsub]
      rw [Int.mul_comm (j0 : Int) (b.stride : Int)]
      exact Int.mul_ediv_cancel_left (j0 : Int) hbs0I
    have hstepInt : (R.step : Int) = (b.stride : Int) *
        (a.stride / Nat.gcd a.stride b.stride : Nat) := by
      rw [hrstep']
      simp [Int.natCast_mul, Nat.mul_comm]
    have hdivk : ∀ k : Nat,
        (R.lo + (k : Int) * (R.step : Int) - (b.start : Int)) / (b.stride : Int) =
          (j0 : Int) + (k : Int) * (a.stride / Nat.gcd a.stride b.stride : Nat) := by
      intro k
      have hnum : R.lo + (k : Int) * (R.step : Int) - (b.start : Int) =
          ((j0 : Int) + (k : Int) * (a.stride / Nat.gcd a.stride b.stride : Nat)) *
            (b.stride : Int) := by
        have hstepmul : (k : Int) * (R.step : Int) =
            ((k : Int) * (a.stride / Nat.gcd a.stride b.stride : Nat)) * (b.stride : Int) := by
          rw [hstepInt]
          grind
        have hlosub : R.lo - (b.start : Int) = (j0 : Int) * (b.stride : Int) := by
          rw [hj0val]
          omega
        have hrearr : R.lo + (k : Int) * (R.step : Int) - (b.start : Int) =
            (R.lo - (b.start : Int)) + (k : Int) * (R.step : Int) := by omega
        rw [hrearr, hlosub, hstepmul]
        grind
      rw [hnum]
      rw [Int.mul_comm ((j0 : Int) + (k : Int) * (a.stride / Nat.gcd a.stride b.stride : Nat)) (b.stride : Int)]
      exact Int.mul_ediv_cancel_left _ hbs0I
    let x : Int := firstAt a R
    let dx : Int := slopeAt a R
    let y : Int := firstAt b R
    let dy : Int := slopeAt b R
    have hx : x = a.base := by
      dsimp [x, firstAt]
      rw [ha0]
      simp
    have hdx : dx = 0 := by
      dsimp [dx, slopeAt]
      rw [ha0]
      simp
    have hy : y = b.base + (j0 : Int) * b.step := by
      dsimp [y, firstAt]
      rw [hdivlo]
    let q : Nat := a.stride / Nat.gcd a.stride b.stride
    have hdy : dy = (q : Int) * b.step := by
      dsimp [dy, slopeAt]
      change (((R.step / b.stride : Nat) : Int) * b.step) = (q : Int) * b.step
      rw [hrstep']
      dsimp [q]
      have hcancel :
          (((a.stride : Int) / (Nat.gcd a.stride b.stride : Int)) * (b.stride : Int)) /
              (b.stride : Int) =
            (a.stride : Int) / (Nat.gcd a.stride b.stride : Int) := by
        exact Int.ediv_eq_of_eq_mul_left hbs0I rfl
      rw [hcancel]
    change aligned a b = ((progVals R).map (fun P : Int => a.base * bValueAt b P)).sum
    rw [show (progVals R) = (List.range R.n).map
        (fun k : Nat => R.lo + (k : Int) * (R.step : Int)) by
      rfl]
    rw [List.map_map]
    change aligned a b = ((List.range R.n).map (fun k : Nat =>
      a.base * bValueAt b (R.lo + (k : Int) * (R.step : Int)))).sum
    rw [show ((List.range R.n).map (fun k : Nat =>
        a.base * bValueAt b (R.lo + (k : Int) * (R.step : Int)))) =
        ((List.range R.n).map (fun k : Nat => a.base * (y + (k : Int) * dy))) by
      apply List.map_congr_left
      intro k hk
      dsimp [bValueAt, y, dy]
      rw [hdivk k]
      grind]
    rw [show ((List.range R.n).map (fun k : Nat => a.base * (y + (k : Int) * dy))).sum =
        a.base * (((List.range R.n).map (fun k : Nat => y + (k : Int) * dy)).sum) by
      exact sum_range_mul_const_int _ _ _]
    rw [sum_affine R.n y dy]
    unfold aligned
    dsimp [x, dx, y, dy] at hx hdx hy hdy ⊢
    rw [hx, hdx, hy, hdy]
    simp
    grind

/-- One striped residue class: the nested sum over the lane positions
    and the b positions equals the aligned product of that lane. -/
private theorem lane_aligned_const_sum (c : Config) (b : Lane) (hb : 0 < b.stride)
    (r : Nat) (hr : r < width c) :
    let p := width c
    let K := (c.n - r + p - 1) / p
    let v := c.base + c.step * (r : Int)
    let a : Lane := lane c.n r p v 0
    ((List.range K).map (fun q : Nat => ((List.range b.n).map (fun j : Nat =>
      if r + q * p == b.start + j * b.stride then
        v * (b.base + b.step * (j : Int)) else 0)).sum)).sum = aligned a b := by
  dsimp only
  let p := width c
  let K := (c.n - r + p - 1) / p
  let v := c.base + c.step * (r : Int)
  let a : Lane := lane c.n r p v 0
  let posA : Progression := positions a
  let posB : Progression := positions b
  let R : Progression := intersection posA posB
  have hp : 0 < p := by dsimp [p, width]; omega
  have ha_n : a.n = K := by dsimp [a, K]; exact lane_n_eq c r
  have ha_pos : 0 < a.stride := by dsimp [a, p]; exact hp
  have hposApos : 0 < posA.step := by dsimp [posA, positions]; exact ha_pos
  have hposBpos : 0 < posB.step := by dsimp [posB, positions]; exact hb
  let F : Int → Int := fun P : Int => v * bValueAt b P
  change ((List.range K).map (fun q : Nat => ((List.range b.n).map (fun j : Nat =>
      if r + q * p == b.start + j * b.stride then
        v * (b.base + b.step * (j : Int)) else 0)).sum)).sum = aligned a b
  rw [show ((List.range K).map (fun q : Nat => ((List.range b.n).map (fun j : Nat =>
      if r + q * p == b.start + j * b.stride then
        v * (b.base + b.step * (j : Int)) else 0)).sum)) =
      ((List.range K).map (fun q : Nat =>
        if contains posB ((r + q * p : Nat) : Int) then F ((r + q * p : Nat) : Int) else 0)) by
    apply List.map_congr_left
    intro q hq
    dsimp [F]
    exact inner_affine_nat b hb (r + q * p) v]
  rw [show ((List.range K).map (fun q : Nat =>
        if contains posB ((r + q * p : Nat) : Int) then F ((r + q * p : Nat) : Int) else 0)).sum =
      (((progVals posA).filter (contains posB)).map F).sum by
    rw [sum_ite_eq_filter]
    have hprog : progVals posA =
        (List.range a.n).map (fun q : Nat => ((a.start + q * a.stride : Nat) : Int)) := by
      unfold progVals
      dsimp [progVal, posA, positions]
    rw [hprog, filter_map_eq_map_filter]
    rw [List.map_map]
    dsimp [a, K, lane]
    simp [Function.comp_def]]
  rw [← sum_progVals_filter posA posB hposApos F]
  change ((progVals R).map F).sum = aligned a b
  have hal := aligned_const_pvals_sum a b (by dsimp [a]; rfl) ha_pos hb
  rw [hal]
  dsimp [F, R, posA, posB, a, lane]

theorem sound_AlignedProduct :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.WrappingSequence.AlignedProduct.Goal := by
  intro c b hb
  rw [wstriped c (fun i v => ((List.range b.n).map (fun j : Nat =>
    if i == b.start + j * b.stride then v * (b.base + b.step * (j : Int)) else 0)).sum)]
  rw [wlanes_sum c (fun a => aligned a b) (by
    intro r hr hle
    apply aligned_of_n_zero
    rw [lane_n_eq]
    apply Nat.div_eq_of_lt
    omega)]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  exact lane_aligned_const_sum c b hb r (List.mem_range.mp hr)

end GoalProofs

end TinylambOpt.ResearchProofs.Atlas.EncodedPages.WrappingSequenceProgressions
