import TinylambOpt.ResearchProofs.SharedPairs.Pair_a2554d6915
import TinylambOpt.ResearchProofs.SharedPairs.Pair_e4c5a4771f
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `RestartedDelta.AlignedProduct` — `∀ c (b : Lane), 0 < b.stride → ((rows layout
  c).map (fun r => ((List.range b.n).map (fun i => if r.1 == b.start+i*b.stride then
  r.2*(b.base+b.step*(i:Int)) else 0)).sum)).sum = ((layout.lanes c).map (aligned ·
  b)).sum`
- `RestartedDelta.DeleteProgression` — `∀ c mask, (((rows layout c).filter (fun r =>
  !contains mask r.1)).map Prod.snd).sum = ((layout.lanes c).map (fun a => partialSum
  a a.n - deletedSum a mask)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.RestartedDeltaAlignedProductAndDeleteProgression
open TinylambOpt.ResearchProofs.SharedPairs.Pair_a2554d6915.V1 (sum_filter_compl)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_e4c5a4771f.V1 (bValueAt bezout_spec bezout_unit choose2_succ contains_iff_pset dvd_sub_int filterMap_congr' filterMap_some_eq_map filter_intPositions_g gcd_div_gcd_div_gcd_one int_dvd_of_dvd_nat intersection_pos_step_one intersection_step_pos lanePoints lanePoints_positions laneValueAt list_sum_perm_int mem_pvals_pset nodup_filter partialSum_eq_sum partialSum_succ pset_intersection pvals pvals_inter_length pvals_inter_sum pvals_intersection_perm pvals_nodup range_filter_eq_single_sum range_succ_map_sum sum_arith sum_ite_eq_filter sum_laneValues_progression tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.RestartedDelta

-- ---------------------------------------------------------------------------
-- Extended Euclid supplied by the goal module: u*a + v*b = gcd a b.
-- ---------------------------------------------------------------------------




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
    rows layout c = lanePoints (span c 0 c.split c.base c.step) ++
      lanePoints (span c c.split c.n c.bias c.step) := by
  unfold rows
  simp only [layout]
  rw [show (fun i : Nat => Option.map (fun x => (i, x))
        (if i < c.split then some (c.base + c.step * (i : Int)) else some (c.bias + c.step * (i - c.split : Nat)))) =
      (fun i : Nat => some (i, if i < c.split then c.base + c.step * (i : Int)
        else c.bias + c.step * (i - c.split : Nat))) by
    funext i
    by_cases hi : i < c.split <;> simp [hi]]
  rw [filterMap_some_eq_map (List.range c.n) (fun i => (i, if i < c.split then c.base + c.step*(i:Int)
    else c.bias + c.step*(i-c.split:Nat)))]
  by_cases h : c.split ≤ c.n
  · have hlane1 : span c 0 c.split c.base c.step = ⟨0, 1, c.split, c.base, c.step⟩ := by
      unfold span lane
      have hm : min c.n c.split = c.split := Nat.min_eq_right h
      simp [hm]
    have hlane2 : span c c.split c.n c.bias c.step = ⟨c.split, 1, c.n - c.split, c.bias, c.step⟩ := by
      unfold span lane
      have hm : min c.n c.n = c.n := Nat.min_eq_left (by omega)
      simp [hm]
    rw [hlane1, hlane2]
    unfold lanePoints
    simp only
    have hn : c.split + (c.n - c.split) = c.n := Nat.add_sub_of_le h
    rw [← hn, List.range_add, List.map_append, List.map_map]
    have hsub : c.split + (c.n - c.split) - c.split = c.n - c.split := by omega
    rw [hsub]
    have hfirst : List.map (fun i => (i, if i < c.split then c.base + c.step * (i:Int) else c.bias + c.step * (i - c.split : Nat))) (List.range c.split) =
        List.map (fun i : Nat => (0 + i * 1, c.base + (i:Int) * c.step)) (List.range c.split) := by
      apply List.map_congr_left
      intro i hi
      have hi' : i < c.split := List.mem_range.mp hi
      simp [hi', Int.mul_comm]
    have hsecond : List.map ((fun i => (i, if i < c.split then c.base + c.step * (i:Int) else c.bias + c.step * (i - c.split : Nat))) ∘ fun x => c.split + x) (List.range (c.n - c.split)) =
        List.map (fun i : Nat => (c.split + i * 1, c.bias + (i:Int) * c.step)) (List.range (c.n - c.split)) := by
      apply List.map_congr_left
      intro j hj
      have hnot : ¬ c.split + j < c.split := by omega
      have hsub' : c.split + j - c.split = j := by omega
      simp [hnot, hsub', Int.mul_comm]
    rw [hfirst, hsecond]
  · have hlane1 : span c 0 c.split c.base c.step = ⟨0, 1, c.n, c.base, c.step⟩ := by
      unfold span lane
      have hm : min c.n c.split = c.n := Nat.min_eq_left (by omega)
      simp [hm]
    have hlane2 : span c c.split c.n c.bias c.step = ⟨c.split, 1, 0, c.bias, c.step⟩ := by
      unfold span lane
      have hm : min c.n c.n = c.n := Nat.min_eq_left (by omega)
      simp [hm]
      omega
    rw [hlane1, hlane2]
    unfold lanePoints
    simp
    intro i hi
    have hi'' : i < c.split := by omega
    simp [hi'', Int.mul_comm]







private theorem lanePoints_values (a : Lane) :
    (lanePoints a).map Prod.snd = (List.range a.n).map (fun i : Nat => a.base + (i : Int) * a.step) := by
  unfold lanePoints
  rw [List.map_map]
  rfl

private theorem filter_lanePoints_laneValue (a : Lane) (hs : a.stride = 1) (p : Nat × Int → Bool) :
    (((lanePoints a).filter p).map (fun r => laneValueAt a r.1)) =
      ((lanePoints a).filter p).map Prod.snd := by
  apply List.map_congr_left
  intro r hr
  have hrmem : r ∈ lanePoints a := (List.mem_filter.mp hr).1
  rcases List.mem_map.mp hrmem with ⟨i, hi, rfl⟩
  simp [laneValueAt, hs]
  grind


private theorem filter_intPositions_laneValue (a : Lane) (hs : a.stride = 1) (p : Int → Bool) :
    (((lanePoints a).map (fun r => (r.1 : Int))).filter p).map (fun v => laneValueAt a v) =
      ((lanePoints a).filter (fun r => p (r.1 : Int))).map Prod.snd := by
  have hfilt : ((lanePoints a).map (fun r => (r.1 : Int))).filter p =
      (((lanePoints a).filter (fun r => p (r.1 : Int))).map (fun r => (r.1 : Int))) := by
    induction (lanePoints a) with
    | nil => simp
    | cons r rs ih => by_cases h : p (r.1 : Int) <;> simp [h, ih]
  rw [hfilt, List.map_map]
  exact filter_lanePoints_laneValue a hs _

private theorem lane_delete_sum_pos (a : Lane) (hs : a.stride = 1) (mask : Progression)
    (hm : 0 < mask.step) :
    (((lanePoints a).filter (fun r => !contains mask r.1)).map Prod.snd).sum =
      partialSum a a.n - deletedSum a mask := by
  have hpos : 0 < (positions a).step := by simp [positions, hs]
  have hdel : deletedSum a mask =
      ((pvals (intersection (positions a) mask)).map (fun v => laneValueAt a v)).sum := by
    unfold deletedSum
    exact (sum_laneValues_progression a hs (intersection (positions a) mask)).symm
  rw [hdel, pvals_inter_sum (positions a) mask hpos hm]
  rw [← lanePoints_positions a hs]
  rw [filter_intPositions_laneValue a hs (fun v => contains mask v)]
  have hpart := sum_filter_compl (fun r : Nat × Int => contains mask r.1) (lanePoints a)
    (fun r => laneValueAt a r.1)
  have hkept : ((lanePoints a).filter (fun r : Nat × Int => contains mask r.1)).map
      (fun r => laneValueAt a r.1) = ((lanePoints a).filter (fun r => contains mask r.1)).map Prod.snd :=
    filter_lanePoints_laneValue a hs _
  have hkeptAll : ((lanePoints a).filter (fun r : Nat × Int => !contains mask r.1)).map
      (fun r => laneValueAt a r.1) = ((lanePoints a).filter (fun r => !contains mask r.1)).map Prod.snd :=
    filter_lanePoints_laneValue a hs _
  rw [hkept, hkeptAll] at hpart
  have htotmap : ((lanePoints a).map (fun r => laneValueAt a r.1)).sum = ((lanePoints a).map Prod.snd).sum := by
    apply congrArg List.sum
    apply List.map_congr_left
    intro r hr
    rcases List.mem_map.mp hr with ⟨i, hi, rfl⟩
    simp [laneValueAt, hs]
    grind
  rw [htotmap] at hpart
  have htotal : ((lanePoints a).map Prod.snd).sum = partialSum a a.n := by
    rw [lanePoints_values, partialSum_eq_sum]
  rw [← htotal]
  omega



private theorem lane_delete_sum (a : Lane) (hs : a.stride = 1) (mask : Progression) :
    (((lanePoints a).filter (fun r => !contains mask r.1)).map Prod.snd).sum =
      partialSum a a.n - deletedSum a mask := by
  by_cases hn : mask.n = 0
  · have hfalse : ∀ v : Int, contains mask v = false := by
      intro v
      simp [contains, hn]
    have hinter : intersection (positions a) mask = ⟨0, 1, 0⟩ := by
      simp [intersection, hn]
    have hfilt : (lanePoints a).filter (fun r => !contains mask r.1) = lanePoints a := by
      apply List.filter_eq_self.mpr
      intro r hr
      rw [hfalse]
      rfl
    rw [hfilt]
    have htotal : ((lanePoints a).map Prod.snd).sum = partialSum a a.n := by
      rw [lanePoints_values, partialSum_eq_sum]
    rw [← htotal]
    simp [deletedSum, hinter, tri, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  · by_cases hs0 : mask.step = 0
    · have hnpos : 0 < mask.n := Nat.pos_of_ne_zero hn
      have hcm : ∀ v : Int, contains mask v ↔ v = mask.lo := by
        intro v
        simp [contains, hs0, hnpos, lastVal]
        constructor <;> intro h <;> omega
      have hcmBool : ∀ v : Int, contains mask v = (v == mask.lo) := by
        intro v
        by_cases hv : v = mask.lo
        · subst v
          simp [(hcm mask.lo).mpr rfl]
        · have hbf : contains mask v = false := Bool.eq_false_of_ne_true (fun ht => hv ((hcm v).mp ht))
          rw [hbf]
          simp [hv]
      have hinter : intersection (positions a) mask =
          (if (positions a).n = 0 then ⟨0, 1, 0⟩ else
            ⟨mask.lo, 1, if contains (positions a) mask.lo then 1 else 0⟩) := by
        by_cases ha0 : (positions a).n = 0
        · simp [intersection, ha0]
        · simp [intersection, ha0, hs, hs0, hn, (by simp [positions, hs] : (positions a).step ≠ 0)]
      have hdel : deletedSum a mask =
          (if contains (positions a) mask.lo then laneValueAt a mask.lo else 0) := by
        unfold deletedSum
        rw [hinter]
        by_cases ha0 : (positions a).n = 0
        · have ha0' : a.n = 0 := ha0
          have hcf : contains (positions a) mask.lo = false := by simp [contains, positions, ha0']
          rw [if_pos ha0, hcf]
          simp [tri, TinylambOpt.ResearchGoals.PairAggregates.choose2]
        · rw [if_neg ha0]
          by_cases hc : contains (positions a) mask.lo <;>
            simp [hc, firstAt, slopeAt, hs, laneValueAt, Int.ediv_one, tri,
              TinylambOpt.ResearchGoals.PairAggregates.choose2]
      have hkept : (((lanePoints a).filter (fun r => contains mask r.1)).map Prod.snd).sum =
          (if contains (positions a) mask.lo then laneValueAt a mask.lo else 0) := by
        by_cases hc : contains (positions a) mask.lo
        · have hmem := (contains_iff_pset (positions a) mask.lo).mp hc
          rcases hmem with ⟨i, hi, hval⟩
          have hval' : mask.lo = (a.start : Int) + (i : Int) := by
            dsimp [positions] at hval
            change mask.lo = (a.start : Int) + (i : Int) * (a.stride : Int) at hval
            rw [hs] at hval
            simpa using hval
          have hge : (a.start : Int) ≤ mask.lo := by
            have hipos : (0 : Int) ≤ (i : Int) := by exact_mod_cast (Nat.zero_le i)
            rw [hval']
            omega
          let t : Nat := (mask.lo - (a.start : Int)).toNat
          have htcast : (t : Int) = mask.lo - a.start := by
            dsimp [t]
            apply Int.toNat_of_nonneg
            rw [hval']
            omega
          have hposn : (positions a).n = a.n := rfl
          have htlt : t < a.n := by
            rw [← hposn]
            have hcasti : (i : Int) = mask.lo - a.start := by omega
            have hti : t = i := by
              have hInt : (t : Int) = (i : Int) := by rw [htcast, hcasti]
              exact_mod_cast hInt
            omega
          rw [if_pos hc]
          unfold lanePoints
          rw [show (fun r : Nat × Int => contains mask r.1) = (fun r => (r.1 : Int) == mask.lo) by
            funext r; exact hcmBool r.1]
          rw [List.filter_map]
          rw [List.map_map]
          change (((List.range a.n).filter (fun j : Nat =>
            (a.start + j * a.stride == mask.lo))).map (fun j : Nat => a.base + (j : Int) * a.step)).sum = _
          have hpred : ∀ j : Nat, j ∈ List.range a.n →
              (a.start + j == mask.lo) = (j == t) := by
            intro j hj
            have hjlt : j < a.n := List.mem_range.mp hj
            by_cases heq : a.start + j = mask.lo
            · have hb1 : (a.start + j == mask.lo) = true := by rw [heq]; simp
              have hjt : j = t := by
                have hInt : (j : Int) = (t : Int) := by rw [htcast]; omega
                exact_mod_cast hInt
              rw [hb1]
              simp [hjt]
            · have hb1 : (a.start + j == mask.lo) = false := by
                rw [beq_eq_false_iff_ne]
                exact heq
              have hjt : ¬ j = t := by
                intro hjte
                subst j
                apply heq
                have : (t : Int) = mask.lo - a.start := htcast
                omega
              rw [hb1]
              simp [hjt]
          rw [show (fun j : Nat => (a.start + j * a.stride == mask.lo)) =
              (fun j : Nat => (a.start + j == mask.lo)) by funext j; simp [hs]]
          rw [show (List.range a.n).filter (fun j : Nat => (a.start + j == mask.lo)) =
              (List.range a.n).filter (fun j : Nat => (j == t)) by
            apply List.filter_congr
            intro j hj
            exact hpred j hj]
          rw [range_filter_eq_single_sum]
          rw [if_pos htlt]
          rw [htcast]
          simp [laneValueAt]
        · rw [if_neg hc]
          have hnil : (lanePoints a).filter (fun r => contains mask r.1) = [] := by
            apply List.eq_nil_iff_forall_not_mem.mpr
            intro r hr
            have hrmem : r ∈ lanePoints a := (List.mem_filter.mp hr).1
            have hrm := (hcm r.1).mp (List.mem_filter.mp hr).2
            have hcpos : contains (positions a) r.1 := by
              rcases List.mem_map.mp hrmem with ⟨j, hj, rfl⟩
              apply (contains_iff_pset (positions a) ((a.start + j * a.stride : Nat) : Int)).mpr
              refine ⟨j, ?_, ?_⟩
              · exact List.mem_range.mp hj
              · simp [positions]
            rw [hrm] at hcpos
            exact hc hcpos
          rw [hnil]
          simp
      have hpart := sum_filter_compl (fun r : Nat × Int => contains mask r.1) (lanePoints a)
        (fun r => laneValueAt a r.1)
      have hkept' : ((lanePoints a).filter (fun r : Nat × Int => contains mask r.1)).map
          (fun r => laneValueAt a r.1) = ((lanePoints a).filter (fun r => contains mask r.1)).map Prod.snd :=
        filter_lanePoints_laneValue a hs _
      have hkeptAll : ((lanePoints a).filter (fun r : Nat × Int => !contains mask r.1)).map
          (fun r => laneValueAt a r.1) = ((lanePoints a).filter (fun r => !contains mask r.1)).map Prod.snd :=
        filter_lanePoints_laneValue a hs _
      rw [hkept', hkeptAll] at hpart
      have htotmap : ((lanePoints a).map (fun r => laneValueAt a r.1)).sum = ((lanePoints a).map Prod.snd).sum := by
        apply congrArg List.sum
        apply List.map_congr_left
        intro r hr
        rcases List.mem_map.mp hr with ⟨j, hj, rfl⟩
        simp [laneValueAt, hs]
        grind
      rw [htotmap] at hpart
      have htotal : ((lanePoints a).map Prod.snd).sum = partialSum a a.n := by
        rw [lanePoints_values, partialSum_eq_sum]
      rw [hkept] at hpart
      rw [← htotal]
      omega
    · exact lane_delete_sum_pos a hs mask (Nat.pos_of_ne_zero hs0)

theorem sound_DeleteProgression : DeleteProgression.Goal := by
  intro c mask
  rw [rows_lanes]
  simp only [List.filter_append, List.map_append, List.sum_append]
  simp only [layout, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
  rw [lane_delete_sum (span c 0 c.split c.base c.step) (by simp [span, lane]) mask]
  rw [lane_delete_sum (span c c.split c.n c.bias c.step) (by simp [span, lane]) mask]
  omega



-- ---------------------------------------------------------------------------
-- Sum of squares and the aligned-product closed form.
-- ---------------------------------------------------------------------------

private theorem dvd6 (n : Nat) : 6 ∣ n * (n - 1) * (2 * n - 1) := by
  have hd2 := Nat.div_add_mod n 2
  have hd3 := Nat.div_add_mod n 3
  have hlt2 := Nat.mod_lt n (by omega : 0 < 2)
  have hlt3 := Nat.mod_lt n (by omega : 0 < 3)
  have h2' : 2 ∣ n * (n - 1) := by
    by_cases h : n % 2 = 0
    · refine ⟨(n / 2) * (n - 1), ?_⟩
      have hn : n = 2 * (n / 2) := by omega
      rw [hn]
      grind
    · have h1 : n % 2 = 1 := by omega
      refine ⟨n * ((n - 1) / 2), ?_⟩
      have hnm1 : n - 1 = 2 * ((n - 1) / 2) := by
        have hd := Nat.div_add_mod (n - 1) 2
        have hmod : (n - 1) % 2 = 0 := by omega
        omega
      rw [hnm1]
      grind
  have h3 : 3 ∣ n * (n - 1) * (2 * n - 1) := by
    have hc : n % 3 = 0 ∨ n % 3 = 1 ∨ n % 3 = 2 := by omega
    rcases hc with h0 | h1 | h2c
    · refine ⟨(n/3) * (n-1) * (2*n-1), ?_⟩
      have hn : n = 3 * (n/3) := by omega
      rw [hn]
      grind
    · refine ⟨n * ((n-1)/3) * (2*n-1), ?_⟩
      have hn : n - 1 = 3 * ((n-1)/3) := by
        have hd := Nat.div_add_mod (n-1) 3
        have hm : (n-1)%3 = 0 := by omega
        omega
      rw [hn]
      grind
    · refine ⟨n * (n-1) * ((2*n-1)/3), ?_⟩
      have hm : (2*n-1) % 3 = 0 := by omega
      have hd := Nat.div_add_mod (2*n-1) 3
      have he : 2*n-1 = 3*((2*n-1)/3) := by omega
      rw [he]
      grind
  have h2 : 2 ∣ n * (n - 1) * (2 * n - 1) := by
    rcases h2' with ⟨k, hk⟩
    refine ⟨k * (2 * n - 1), ?_⟩
    rw [hk]
    grind
  exact Nat.Coprime.mul_dvd_of_dvd_of_dvd (by decide : Nat.Coprime 2 3) h2 h3

private theorem squares_succ (n : Nat) : squares (n + 1) = squares n + n * n := by
  unfold squares
  rcases dvd6 n with ⟨a, ha⟩
  rcases dvd6 (n + 1) with ⟨b, hb⟩
  rw [ha, hb]
  simp [Nat.mul_div_right]
  have hpoly : (n + 1) * (n + 1 - 1) * (2 * (n + 1) - 1) =
      n * (n - 1) * (2 * n - 1) + 6 * (n * n) := by
    induction n with
    | zero => simp
    | succ n ih =>
        have h1 : n.succ + 1 - 1 = n.succ := by omega
        have h2 : 2 * (n.succ + 1) - 1 = 2 * n.succ + 1 := by omega
        rw [h1, h2]
        grind
  rw [hpoly] at hb
  grind

private theorem sum_squares (n : Nat) :
    ((List.range n).map (fun k : Nat => (k : Int) * (k : Int))).sum = (squares n : Int) := by
  induction n with
  | zero => simp [squares, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  | succ n ih =>
      rw [range_succ_map_sum, ih, squares_succ]

private theorem sum_product_arith (x y dx dy : Int) (n : Nat) :
    ((List.range n).map (fun k : Nat => (x + (k : Int) * dx) * (y + (k : Int) * dy))).sum =
      (n : Int) * x * y + tri n * (x * dy + y * dx) + (squares n : Int) * dx * dy := by
  induction n with
  | zero => simp [tri, squares, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  | succ n ih =>
      rw [range_succ_map_sum, ih, tri_succ, squares_succ]
      simp [Int.natCast_add]
      grind





private theorem aligned_pvals_sum (a : Lane) (hs : a.stride = 1) (b : Lane) (hb : 0 < b.stride) :
    aligned a b =
      ((pvals (intersection (positions a) (positions b))).map
        (fun v => laneValueAt a v * bValueAt b v)).sum := by
  let r := intersection (positions a) (positions b)
  by_cases hrn : r.n = 0
  · simp [aligned, r, hrn, pvals, tri, squares, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  · have hz : ¬ (a.n = 0 ∨ b.n = 0) := by
      intro h
      simp [r, intersection, positions, h] at hrn
    have hstep : r.step = b.stride := by
      rw [show r = intersection (positions a) (positions b) by rfl]
      rw [intersection_pos_step_one a b hs hb]
      simp [hz]
    have hrpos : 0 < r.n := Nat.pos_of_ne_zero hrn
    have hmem0 : r.lo ∈ pvals r := (mem_pvals_pset r r.lo).mpr ⟨0, hrpos, by simp⟩
    have hpset := (pset_intersection (positions a) (positions b)
      (by simp [positions, hs]) (by simpa [positions] using hb) r.lo).mp
      ((mem_pvals_pset r r.lo).mp hmem0)
    rcases hpset.2 with ⟨j, hj, hvlo⟩
    dsimp [positions] at hvlo
    have hdivlo : (r.lo - (b.start : Int)) / (b.stride : Int) = (j : Int) := by
      rw [hvlo]
      have hbneI : (b.stride : Int) ≠ 0 := by omega
      have hsub : b.start + (j : Int) * (b.stride : Int) - b.start = (j : Int) * (b.stride : Int) := by omega
      rw [hsub]
      exact Int.ediv_eq_of_eq_mul_left hbneI rfl
    let x : Int := firstAt a r
    let y : Int := firstAt b r
    let dx : Int := slopeAt a r
    let dy : Int := slopeAt b r
    have hx : x = laneValueAt a r.lo := by
      dsimp [x, firstAt, laneValueAt]
      simp [hs, Int.ediv_one]
    have hdy : dy = b.step := by
      dsimp [dy, slopeAt]
      have hbne : b.stride ≠ 0 := by omega
      rw [hstep]
      simp [hbne]
    have hy : y = b.base + (j : Int) * b.step := by
      dsimp [y, firstAt]
      rw [hdivlo]
    have hdx : dx = a.step * (b.stride : Int) := by
      dsimp [dx, slopeAt]
      rw [hstep]
      simp [hs, Int.ediv_one]
      grind
    have hterm : ∀ k : Nat,
        laneValueAt a (r.lo + (k : Int) * (r.step : Int)) *
          bValueAt b (r.lo + (k : Int) * (r.step : Int)) =
        (x + (k : Int) * dx) * (y + (k : Int) * dy) := by
      intro k
      rw [hx, hy, hdy, hdx]
      dsimp [laneValueAt, bValueAt]
      rw [hstep]
      have hbneI : (b.stride : Int) ≠ 0 := by omega
      have hdivk : (r.lo + (k : Int) * (b.stride : Int) - (b.start : Int)) / (b.stride : Int) =
          (j : Int) + (k : Int) := by
        rw [show r.lo + (k : Int) * (b.stride : Int) - (b.start : Int) =
            (j : Int) * (b.stride : Int) + (k : Int) * (b.stride : Int) by
          rw [hvlo]
          grind]
        rw [← Int.add_mul]
        exact Int.ediv_eq_of_eq_mul_left hbneI rfl
      rw [hdivk]
      grind
    rw [show ((pvals r).map (fun v => laneValueAt a v * bValueAt b v)) =
        ((List.range r.n).map (fun k : Nat => laneValueAt a (r.lo + (k : Int) * (r.step : Int)) *
          bValueAt b (r.lo + (k : Int) * (r.step : Int)))) by
      unfold pvals
      rw [List.map_map]
      rfl]
    rw [show ((List.range r.n).map (fun k : Nat => laneValueAt a (r.lo + (k : Int) * (r.step : Int)) *
          bValueAt b (r.lo + (k : Int) * (r.step : Int)))) =
        ((List.range r.n).map (fun k : Nat => (x + (k : Int) * dx) * (y + (k : Int) * dy))) by
      apply List.map_congr_left
      intro k hk
      exact hterm k]
    rw [sum_product_arith]
    unfold aligned
    change (r.n : Int) * firstAt a r * firstAt b r +
      tri r.n * (firstAt a r * slopeAt b r + firstAt b r * slopeAt a r) +
      squares r.n * slopeAt a r * slopeAt b r = _
    dsimp [x, y, dx, dy]







private theorem lane_aligned_sum (a : Lane) (hs : a.stride = 1) (b : Lane) (hb : 0 < b.stride) :
    ((lanePoints a).map (fun r => ((List.range b.n).map (fun i : Nat =>
      if r.1 == b.start + i * b.stride then r.2 * (b.base + b.step * (i : Int)) else 0)).sum)).sum =
    aligned a b := by
  have hposb : 0 < (positions b).step := by simpa [positions] using hb
  have hposa : 0 < (positions a).step := by simp [positions, hs]
  rw [aligned_pvals_sum a hs b hb]
  rw [pvals_inter_sum (positions a) (positions b) hposa hposb]
  rw [← lanePoints_positions a hs]
  rw [filter_intPositions_g a hs (fun v => contains (positions b) v)
    (fun v => laneValueAt a v * bValueAt b v)]
  -- inner product reduction
  have hinner : ∀ r : Nat × Int, r ∈ lanePoints a →
      ((List.range b.n).map (fun i : Nat =>
        if r.1 == b.start + i * b.stride then r.2 * (b.base + b.step * (i : Int)) else 0)).sum =
      (if contains (positions b) (r.1 : Int) then laneValueAt a (r.1 : Int) * bValueAt b (r.1 : Int) else 0) := by
    intro r hr
    by_cases hc : contains (positions b) (r.1 : Int)
    · rw [if_pos hc]
      have hmem := (contains_iff_pset (positions b) (r.1 : Int)).mp hc
      rcases hmem with ⟨j, hj, hvj⟩
      dsimp [positions] at hvj
      have hbneI : (b.stride : Int) ≠ 0 := by omega
      have hdivj : ((r.1 : Int) - b.start) / (b.stride : Int) = (j : Int) := by
        rw [hvj]
        have hsub : b.start + (j : Int) * (b.stride : Int) - b.start = (j : Int) * (b.stride : Int) := by omega
        rw [hsub]
        exact Int.ediv_eq_of_eq_mul_left hbneI rfl
      have hp : ∀ i : Nat, i ∈ List.range b.n →
          (r.1 == b.start + i * b.stride) = (i == j) := by
        intro i hi
        have hil : i < b.n := List.mem_range.mp hi
        by_cases heq : i = j
        · subst i
          have hnat : r.1 = b.start + j * b.stride := by exact_mod_cast hvj
          simp [hnat]
        · have hb1 : (r.1 == b.start + i * b.stride) = false := by
            rw [beq_eq_false_iff_ne]
            intro h
            have : b.start + (j : Int) * b.stride = b.start + (i : Int) * b.stride := by
              rw [← hvj, h]
              rfl
            have hmul : (j : Int) * (b.stride : Int) = (i : Int) * (b.stride : Int) := by omega
            have hji : (j : Int) = (i : Int) := Int.eq_of_mul_eq_mul_right hbneI hmul
            exact heq (by exact_mod_cast hji.symm)
          rw [hb1]
          simp [heq]
      rw [sum_ite_eq_filter]
      rw [show (List.range b.n).filter (fun i : Nat => (r.1 == b.start + i * b.stride)) =
          (List.range b.n).filter (fun i : Nat => (i == j)) by
        apply List.filter_congr
        intro i hi
        exact hp i hi]
      -- sum of f over filtered singleton: use range_filter_eq_single_sum
      rw [range_filter_eq_single_sum]
      have hjb : j < b.n := by simpa [positions] using hj
      rw [if_pos hjb]
      dsimp [bValueAt]
      rw [hdivj]
      have hrval : laneValueAt a (r.1 : Int) = r.2 := by
        rcases List.mem_map.mp hr with ⟨i, hi, rfl⟩
        simp [laneValueAt, hs]
        grind
      rw [hrval]
      grind
    · rw [if_neg hc]
      rw [sum_ite_eq_filter]
      have hnil : (List.range b.n).filter (fun i : Nat => (r.1 == b.start + i * b.stride)) = [] := by
        apply List.eq_nil_iff_forall_not_mem.mpr
        intro t ht
        have htmem := (List.mem_filter.mp ht).1
        have htlt : t < b.n := List.mem_range.mp htmem
        have heq := (List.mem_filter.mp ht).2
        have hb1 : (r.1 == b.start + t * b.stride) = true := heq
        have hv : (r.1 : Int) = b.start + (t : Int) * b.stride := by
          have hnateq : r.1 = b.start + t * b.stride := Nat.eq_of_beq_eq_true hb1
          exact_mod_cast hnateq
        apply hc
        apply (contains_iff_pset (positions b) (r.1 : Int)).mpr
        refine ⟨t, htlt, ?_⟩
        simpa [positions] using hv
      rw [hnil]
      simp
  -- main equality
  rw [show ((lanePoints a).map (fun r => ((List.range b.n).map (fun i : Nat =>
      if r.1 == b.start + i * b.stride then r.2 * (b.base + b.step * (i : Int)) else 0)).sum)) =
      ((lanePoints a).map (fun r => if contains (positions b) (r.1 : Int) then
        laneValueAt a (r.1 : Int) * bValueAt b (r.1 : Int) else 0)) by
    apply List.map_congr_left
    intro r hr
    exact hinner r hr]
  -- right side is sum over filtered pvals of positions a
  have hsum : ((lanePoints a).map (fun r : Nat × Int => if contains (positions b) (r.1 : Int) then
        laneValueAt a (r.1 : Int) * bValueAt b (r.1 : Int) else 0)).sum =
      ((((lanePoints a).filter (fun r : Nat × Int => contains (positions b) (r.1 : Int))).map
        (fun r => laneValueAt a (r.1 : Int) * bValueAt b (r.1 : Int))).sum) := by
    exact sum_ite_eq_filter (fun r : Nat × Int => contains (positions b) (r.1 : Int)) (lanePoints a)
      (fun r => laneValueAt a (r.1 : Int) * bValueAt b (r.1 : Int))
  rw [hsum]

theorem sound_AlignedProduct : AlignedProduct.Goal := by
  intro c b hb
  rw [rows_lanes]
  simp only [List.filter_append, List.map_append, List.sum_append]
  simp only [layout, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
  rw [lane_aligned_sum (span c 0 c.split c.base c.step) (by simp [span, lane]) b hb]
  rw [lane_aligned_sum (span c c.split c.n c.bias c.step) (by simp [span, lane]) b hb]
  omega



-- ---------------------------------------------------------------------------
-- Join counts via progression intersection.
-- ---------------------------------------------------------------------------

private theorem values_pset (a : Lane) (v : Int) :
    contains (values a) v ↔ ∃ i : Nat, i < a.n ∧ v = a.base + a.step * (i : Int) := by
  rw [contains_iff_pset]
  constructor
  · rintro ⟨k, hk, hv⟩
    change k < a.n at hk
    by_cases hs : a.step = 0
    · refine ⟨0, ?_, ?_⟩
      · have hnpos : 0 < a.n := by
          by_cases h : a.n = 0
          · simp [values, h] at hk
          · omega
        exact hnpos
      · simpa [values, hs] using hv
    · by_cases hpos : 0 < a.step
      · refine ⟨k, hk, ?_⟩
        dsimp [values] at hv ⊢
        rw [if_neg (by omega : ¬ a.step < 0)] at hv
        rw [Int.natAbs_of_nonneg (by omega : (0:Int) ≤ a.step)] at hv
        grind
      · have hneg : a.step < 0 := by omega
        refine ⟨a.n - 1 - k, ?_, ?_⟩
        · omega
        · have habs : (a.step.natAbs : Int) = -a.step := by omega
          dsimp [values] at hv
          rw [if_pos hneg] at hv
          rw [habs] at hv
          have hkle : k ≤ a.n - 1 := by omega
          have hcast : ((a.n - 1 - k : Nat) : Int) = ((a.n - 1 : Nat) : Int) - (k : Int) :=
            Int.natCast_sub hkle
          rw [hcast]
          grind
  · rintro ⟨i, hi, hv⟩
    change i < a.n at hi
    by_cases hs : a.step = 0
    · refine ⟨0, ?_, ?_⟩
      · change 0 < a.n
        omega
      · simpa [values, hs] using hv
    · by_cases hpos : 0 < a.step
      · refine ⟨i, hi, ?_⟩
        dsimp [values]
        rw [if_neg (by omega : ¬ a.step < 0)]
        rw [Int.natAbs_of_nonneg (by omega : (0:Int) ≤ a.step)]
        grind
      · have hneg : a.step < 0 := by omega
        refine ⟨a.n - 1 - i, ?_, ?_⟩
        · exact Nat.lt_of_le_of_lt (Nat.sub_le _ _)
            (Nat.sub_lt (by omega : 0 < a.n) (by decide : 0 < 1))
        · dsimp [values]
          rw [if_pos hneg]
          have habs : (a.step.natAbs : Int) = -a.step := by omega
          rw [habs]
          have hnpos : 0 < a.n := by omega
          have hile : i ≤ a.n - 1 := by omega
          have hcast : ((a.n - 1 - i : Nat) : Int) = ((a.n - 1 : Nat) : Int) - (i : Int) :=
            Int.natCast_sub hile
          rw [hcast]
          grind

private theorem laneVals_nodup (a : Lane) (hstep : a.step ≠ 0) :
    ((List.range a.n).map (fun i : Nat => a.base + a.step * (i : Int))).Nodup := by
  rw [List.nodup_iff_pairwise_ne]
  refine List.Pairwise.map (fun i : Nat => a.base + a.step * (i : Int)) ?_ List.nodup_range
  intro i j hij heq
  have hmul : a.step * (i : Int) = a.step * (j : Int) := by omega
  have hijI : (i : Int) = (j : Int) := Int.eq_of_mul_eq_mul_left hstep hmul
  exact hij (by exact_mod_cast hijI)

private theorem laneVals_mem (a : Lane) (v : Int) :
    v ∈ (List.range a.n).map (fun i : Nat => a.base + a.step * (i : Int)) ↔
      ∃ i : Nat, i < a.n ∧ v = a.base + a.step * (i : Int) := by
  constructor
  · intro h
    rcases List.mem_map.mp h with ⟨i, hi, hv⟩
    exact ⟨i, List.mem_range.mp hi, hv.symm⟩
  · rintro ⟨i, hi, hv⟩
    apply List.mem_map.mpr
    exact ⟨i, List.mem_range.mpr hi, hv.symm⟩

private theorem pvals_values_perm (a : Lane) (hstep : a.step ≠ 0) :
    (pvals (values a)).Perm ((List.range a.n).map (fun i : Nat => a.base + a.step * (i : Int))) := by
  have hvs : 0 < (values a).step := by
    dsimp [values]
    apply Nat.pos_of_ne_zero
    intro h
    apply hstep
    exact Int.natAbs_eq_zero.mp h
  apply (List.perm_ext_iff_of_nodup (pvals_nodup (values a) hvs) (laneVals_nodup a hstep)).mpr
  intro v
  rw [mem_pvals_pset]
  change (∃ k, k < (values a).n ∧ v = (values a).lo + (k : Int) * (values a).step) ↔ _
  rw [show (∃ k : Nat, k < (values a).n ∧ v = (values a).lo + (k : Int) * (values a).step) ↔
      contains (values a) v by exact (contains_iff_pset (values a) v).symm]
  rw [values_pset, laneVals_mem]

private theorem countP_eq_contains_aux (b : Lane) (hstep : b.step ≠ 0) (x : Int) :
    ∀ n : Nat, (List.range n).countP (fun j : Nat => x == b.base + b.step * (j : Int)) =
      if (∃ j : Nat, j < n ∧ x = b.base + b.step * (j : Int)) then 1 else 0 := by
  intro n
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.countP_append, ih]
      have hex : (∃ j : Nat, j < n + 1 ∧ x = b.base + b.step * (j : Int)) ↔
          (∃ j : Nat, j < n ∧ x = b.base + b.step * (j : Int)) ∨
            x = b.base + b.step * (n : Int) := by
        constructor
        · rintro ⟨j, hj, hv⟩
          by_cases hjn : j = n
          · right
            simpa [hjn] using hv
          · left
            exact ⟨j, by omega, hv⟩
        · rintro (⟨j, hj, hv⟩ | hv)
          · exact ⟨j, by omega, hv⟩
          · exact ⟨n, by omega, hv⟩
      by_cases hp : ∃ j : Nat, j < n ∧ x = b.base + b.step * (j : Int)
      · have hn : ¬ x = b.base + b.step * (n : Int) := by
          intro hnv
          rcases hp with ⟨j, hj, hvj⟩
          have hmul : b.step * (j : Int) = b.step * (n : Int) := by omega
          have hji : (j : Int) = (n : Int) := Int.eq_of_mul_eq_mul_left hstep hmul
          have : j = n := by exact_mod_cast hji
          omega
        simp [hp, hn, hex]
      · by_cases hn : x = b.base + b.step * (n : Int)
        · have hno : ¬ ∃ j : Nat, j < n ∧ b.step * (n : Int) = b.step * (j : Int) := by
            rintro ⟨j, hj, hmul⟩
            have hnjI : (n : Int) = (j : Int) := Int.eq_of_mul_eq_mul_left hstep hmul
            have hnj : n = j := by exact_mod_cast hnjI
            omega
          have hexists : ∃ j : Nat, j < n + 1 ∧ b.step * (n : Int) = b.step * (j : Int) :=
            ⟨n, by omega, rfl⟩
          simp [hp, hn, hex, hno, hexists]
        · simp [hp, hn, hex]

private theorem countP_eq_contains (b : Lane) (hstep : b.step ≠ 0) (x : Int) :
    (List.range b.n).countP (fun j : Nat => x == b.base + b.step * (j : Int)) =
      if contains (values b) x then 1 else 0 := by
  rw [countP_eq_contains_aux b hstep x]
  by_cases h : ∃ j : Nat, j < b.n ∧ x = b.base + b.step * (j : Int)
  · rw [if_pos h, if_pos ((values_pset b x).mpr h)]
  · rw [if_neg h, if_neg (fun hx => h ((values_pset b x).mp hx))]



private theorem sum_ite_bool_filter {α : Type} (p : α → Bool) (l : List α) (f : α → Int) :
    ((l.map (fun i => if p i = true then f i else 0)).sum) = (((l.filter p).map f).sum) := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p x <;> simp [h, ih]

private theorem lane_joinCount_nonzero (a : Lane) (ha : a.step ≠ 0) (b : Lane) (hb : b.step ≠ 0) :
    ((List.range a.n).map (fun i : Nat => (List.range b.n).countP
      (fun j : Nat => a.base + a.step * (i : Int) == b.base + b.step * (j : Int)))).sum =
    joinCount a b := by
  have hva : 0 < (values a).step := by
    dsimp [values]
    apply Nat.pos_of_ne_zero
    intro h
    exact ha (Int.natAbs_eq_zero.mp h)
  have hvb : 0 < (values b).step := by
    dsimp [values]
    apply Nat.pos_of_ne_zero
    intro h
    exact hb (Int.natAbs_eq_zero.mp h)
  have hinter : (intersection (values a) (values b)).n =
      (((List.range a.n).map (fun i : Nat => a.base + a.step * (i : Int))).filter
        (fun v => contains (values b) v)).length := by
    rw [pvals_inter_length (values a) (values b) hva hvb]
    have hp := pvals_values_perm a ha
    have hf := hp.filter (fun v => contains (values b) v)
    exact hf.length_eq
  rw [joinCount]
  simp [ha, hb]
  rw [hinter]
  rw [show ((List.range a.n).map (fun i : Nat => (List.range b.n).countP
      (fun j : Nat => a.base + a.step * (i : Int) == b.base + b.step * (j : Int)))) =
      ((List.range a.n).map (fun i : Nat =>
        if contains (values b) (a.base + a.step * (i : Int)) then 1 else 0)) by
    apply List.map_congr_left
    intro i hi
    exact countP_eq_contains b hb (a.base + a.step * (i : Int))]
  have hsumite : ((List.range a.n).map (fun i : Nat =>
      if contains (values b) (a.base + a.step * (i : Int)) = true then (1 : Nat) else 0)).sum =
      ((List.range a.n).filter (fun i : Nat => contains (values b) (a.base + a.step * (i : Int)))).length := by
    induction (List.range a.n) with
    | nil => simp
    | cons x xs ih => by_cases h : contains (values b) (a.base + a.step * (x : Int)) = true <;> simp [h, ih] <;> omega
  rw [hsumite]
  have hfiltlen : ((List.range a.n).filter (fun i : Nat =>
      contains (values b) (a.base + a.step * (i : Int)))).length =
      (((List.range a.n).map (fun i : Nat => a.base + a.step * (i : Int))).filter
        (fun v => contains (values b) v)).length := by
    induction (List.range a.n) with
    | nil => simp
    | cons x xs ih => by_cases h : contains (values b) (a.base + a.step * (x : Int)) = true <;> simp [h, ih] <;> omega
  rw [hfiltlen]

private theorem sum_range_const_int (n : Nat) (c : Int) :
    ((List.range n).map (fun _ : Nat => c)).sum = (n : Int) * c := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [range_succ_map_sum, ih]
      simp [Int.natCast_add]
      grind

private theorem sum_range_const_nat_simple (n c : Nat) :
    ((List.range n).map (fun _ : Nat => c)).sum = n * c := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.sum_append]
      simp [ih, Nat.succ_mul]


