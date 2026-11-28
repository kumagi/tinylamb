import TinylambOpt.ResearchProofs.SharedPairs.Pair_d1c951eaaf
import TinylambOpt.ResearchProofs.SharedPairs.Pair_6950b35695
import TinylambOpt.ResearchGoals.Atlas.EncodedPages
import TinylambOpt.ResearchProofs.SharedPairs.Sig_0b1144790e
import TinylambOpt.ResearchProofs.SharedPairs.Sig_a848407afc
import TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `LaneMajor.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r => (List.range
  b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum = ((layout.lanes
  c).map (joinCount · b)).sum`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.LaneMajorResidueJoin
open TinylambOpt.ResearchProofs.SharedPairs.GlobalPure_1.V1 (sum_map_add_int)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_d1c951eaaf.V1 (range_filter_eq_out range_filter_eq_singleton range_filter_mod_eq range_filter_mod_singleton residue_count_succ sum_congr_int sum_ite_filter)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_6950b35695.V1 (decide_eq_of_iff div_eq_one_of_bounds filterMap_congr' filterMap_some_eq_map filter_congr_bool hit list_sum_perm map_congr mod_step_count range_filterMap_all rows_range_map succ_div_step sum_map_mul_int sum_range_const_nat sum_range_ite_count)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_a848407afc.V1 (nodup_filter_local)
open TinylambOpt.ResearchProofs.SharedPairs.Sig_0b1144790e.V1 (bezout_reduced_inverse bezout_spec common_gap_dvd contains_bounds contains_const_iff contains_dvd contains_iff_mem contains_values_iff countP_eq_sum_nat countP_range_unique first_le_of_congruence first_root_dvd mem_of_bounds_dvd perm_length progMem progVal reduced_coprime root_dvd span_contains_iff squares_succ succ_mod_step sum_filter_compl sum_map_const_int sum_map_ite_zero sum_range_succ sum_squares_eq)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.LaneMajor

/--! ## Generic list helpers -/




private theorem sum_map_sub {α : Type} (l : List α) (f g : α → Int) :
    ((l.map fun x => f x - g x).sum) = (l.map f).sum - (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih]; omega










/--! ## Arithmetic on lanes -/

private theorem choose2_succ (k : Nat) :
    TinylambOpt.ResearchGoals.PairAggregates.choose2 (k + 1) =
      TinylambOpt.ResearchGoals.PairAggregates.choose2 k + k := by
  unfold TinylambOpt.ResearchGoals.PairAggregates.choose2
  by_cases hk : k = 0
  · simp [hk]
  · have hkm1 : k + 1 - 1 = k := by omega
    rw [hkm1]
    have hmul1 : (k + 1) * k = k * k + k := by rw [Nat.add_mul, Nat.one_mul]
    have hmul2 : k * (k - 1) = k * k - k := by rw [Nat.mul_sub_left_distrib, Nat.mul_one]
    have hle : k ≤ k * k := by
      have := Nat.mul_le_mul_left k (show 1 ≤ k by omega)
      simpa using this
    have hcan : k * k - k + k = k * k := Nat.sub_add_cancel hle
    have hEq : (k + 1) * k = k * (k - 1) + 2 * k := by rw [hmul1, hmul2]; omega
    rw [hEq]
    exact Nat.add_mul_div_left (k * (k - 1)) k (by decide : 0 < 2)

private theorem tri_succ (k : Nat) : tri (k + 1) = tri k + (k : Int) := by
  dsimp [tri]
  rw [choose2_succ]
  simp [Int.natCast_add]


private theorem partialSum_succ (a : Lane) (k : Nat) :
    partialSum a (k + 1) = partialSum a k + (a.base + (k : Int) * a.step) := by
  rw [partialSum, partialSum, tri_succ]
  simp [Int.natCast_add, Int.add_mul]
  omega

private theorem partialSum_eq_sum (a : Lane) (k : Nat) :
    partialSum a k = ((List.range k).map (fun i : Nat => a.base + (i : Int) * a.step)).sum := by
  induction k with
  | zero => simp [partialSum, tri, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  | succ k ih =>
      rw [partialSum_succ, ih]
      rw [List.range_succ, List.map_append, List.sum_append]
      simp


/--! ## Finite progressions and CRT intersections (mirrors EncodedPages4) -/













private theorem contains_step_one (lo : Int) (n : Nat) (v : Int) :
    contains ⟨lo, 1, n⟩ v = true ↔ 0 < n ∧ lo ≤ v ∧ v - lo < (n : Int) := by
  unfold contains lastVal
  simp
  by_cases hn : 0 < n
  · have hncast : ((n - 1 : Nat) : Int) = (n : Int) - 1 := by omega
    rw [hncast]
    omega
  · simp [hn]




private theorem mul_div_gcd_eq_lcm (a b : Nat) (ha : 0 < a) :
    a * (b / a.gcd b) = Nat.lcm a b := by
  have hg : 0 < a.gcd b := Nat.gcd_pos_of_pos_left b ha
  apply Nat.eq_of_mul_eq_mul_left (n := a.gcd b) hg
  rw [Nat.gcd_mul_lcm]
  calc
    a.gcd b * (a * (b / a.gcd b)) = a * (a.gcd b * (b / a.gcd b)) := by grind
    _ = a * b := by rw [Nat.mul_comm (a.gcd b), Nat.div_mul_cancel (Nat.gcd_dvd_right a b)]

private theorem lcm_dvd_of_dvd_of_dvd (a b : Int) (X : Int) (ha : a ∣ X) (hb : b ∣ X) :
    (Int.lcm a b : Int) ∣ X := by
  have hxa : a ∣ (X.natAbs : Int) := Int.dvd_natAbs.mpr ha
  have hxb : b ∣ (X.natAbs : Int) := Int.dvd_natAbs.mpr hb
  have h : Int.lcm a b ∣ X.natAbs := Int.lcm_dvd hxa hxb
  exact Int.dvd_natAbs.mp (by exact_mod_cast h)

private theorem intersection_contains (a b : Progression) (v : Int) :
    contains (intersection a b) v = true ↔ contains a v = true ∧ contains b v = true := by
  by_cases han : a.n = 0
  · simp [han, intersection, contains]
  · by_cases hbn : b.n = 0
    · simp [hbn, intersection, contains]
    · have hanp : 0 < a.n := by omega
      have hbnp : 0 < b.n := by omega
      by_cases has : a.step = 0
      · unfold intersection
        rw [if_neg (by simp [han, hbn]), if_pos (by simp [has])]
        change contains ⟨a.lo, 1, if contains b a.lo then 1 else 0⟩ v = true ↔
          contains a v = true ∧ contains b v = true
        have haeq : a = ⟨a.lo, 0, a.n⟩ := by cases a; simp_all
        have haconst : contains a v = true ↔ 0 < a.n ∧ v = a.lo := by
          rw [haeq]
          exact contains_const_iff a.lo a.n v
        by_cases hba : contains b a.lo
        · rw [if_pos hba, contains_step_one]
          constructor
          · rintro ⟨_, hlo, hlt⟩
            have hvn : v = a.lo := by omega
            exact ⟨haconst.mpr ⟨hanp, hvn⟩, by simpa [hvn] using hba⟩
          · rintro ⟨ha, hb⟩
            have hvn : v = a.lo := (haconst.mp ha).2
            rw [hvn]
            omega
        · rw [if_neg hba, contains_step_one]
          constructor
          · intro ha
            omega
          · rintro ⟨ha, hb⟩
            have hvn : v = a.lo := (haconst.mp ha).2
            exact False.elim (hba (by simpa [hvn] using hb))
      · by_cases hbs : b.step = 0
        · unfold intersection
          rw [if_neg (by simp [han, hbn]), if_neg (by simp [has]), if_pos (by simp [hbs])]
          change contains ⟨b.lo, 1, if contains a b.lo then 1 else 0⟩ v = true ↔
            contains a v = true ∧ contains b v = true
          have hbeq : b = ⟨b.lo, 0, b.n⟩ := by cases b; simp_all
          have hbconst : contains b v = true ↔ 0 < b.n ∧ v = b.lo := by
            rw [hbeq]
            exact contains_const_iff b.lo b.n v
          by_cases hab : contains a b.lo
          · rw [if_pos hab, contains_step_one]
            constructor
            · rintro ⟨_, hlo, hlt⟩
              have hvn : v = b.lo := by omega
              exact ⟨by simpa [hvn] using hab, hbconst.mpr ⟨hbnp, hvn⟩⟩
            · rintro ⟨ha, hb⟩
              have hvn : v = b.lo := (hbconst.mp hb).2
              rw [hvn]
              omega
          · rw [if_neg hab, contains_step_one]
            constructor
            · intro ha
              omega
            · rintro ⟨ha, hb⟩
              have hvn : v = b.lo := (hbconst.mp hb).2
              exact False.elim (hab (by simpa [hvn] using ha))
        · have hasp : 0 < a.step := Nat.pos_of_ne_zero has
          have hbsp : 0 < b.step := Nat.pos_of_ne_zero hbs
          let g := a.step.gcd b.step
          let gap := b.lo - a.lo
          let period := (a.step / g) * b.step
          let unit := (bezout (a.step / g) (b.step / g)).1
          let root := a.lo + (a.step : Int) * ((gap / (g : Int) * unit) % ((b.step / g : Nat) : Int))
          let low := max a.lo b.lo
          let first := low + (root - low) % (period : Int)
          let high := min (lastVal a) (lastVal b)
          have hgpos : 0 < g := Nat.gcd_pos_of_pos_left b.step hasp
          have hdivpos : 0 < a.step / g :=
            Nat.div_pos (Nat.le_of_dvd hasp (Nat.gcd_dvd_left a.step b.step)) hgpos
          have hpNat : 0 < period := by dsimp [period]; exact Nat.mul_pos hdivpos hbsp
          have hp : (0 : Int) < period := by exact_mod_cast hpNat
          have hgapdef : gap = b.lo - a.lo := rfl
          by_cases hgapmod : gap % (g : Int) = 0
          · have hgap : (g : Int) ∣ gap := Int.dvd_of_emod_eq_zero hgapmod
            have hroot := root_dvd a.step b.step hasp hbsp a.lo b.lo gap hgapdef hgap
            have hfirst : first = low + (root - low) % (period : Int) := rfl
            have hfroot := first_root_dvd low root first period hp hfirst
            have hremnon : 0 ≤ (root - low) % (period : Int) := Int.emod_nonneg _ (by omega)
            have hflow : low ≤ first := by dsimp [first]; omega
            have hbdiv : b.step = g * (b.step / g) :=
              (Nat.mul_div_cancel' (Nat.gcd_dvd_right a.step b.step)).symm
            have hadiv : a.step = g * (a.step / g) :=
              (Nat.mul_div_cancel' (Nat.gcd_dvd_left a.step b.step)).symm
            have hadiv' : a.step / g * g = a.step :=
              Nat.div_mul_cancel (Nat.gcd_dvd_left a.step b.step)
            have hbdiv' : b.step / g * g = b.step :=
              Nat.div_mul_cancel (Nat.gcd_dvd_right a.step b.step)
            have hperA : period = a.step * (b.step / g) := by
              dsimp [period]
              calc
                a.step / g * b.step = a.step / g * (b.step / g * g) := by rw [hbdiv']
                _ = (a.step / g * g) * (b.step / g) := by grind
                _ = a.step * (b.step / g) := by rw [hadiv']
            have hperB : period = b.step * (a.step / g) := by
              calc
                period = a.step * (b.step / g) := hperA
                _ = (a.step / g * g) * (b.step / g) := by rw [hadiv']
                _ = (b.step / g * g) * (a.step / g) := by grind
                _ = b.step * (a.step / g) := by rw [hbdiv']
            have hpa : (a.step : Int) ∣ (period : Int) := by
              refine ⟨((b.step / g : Nat) : Int), ?_⟩
              exact_mod_cast hperA
            have hpb : (b.step : Int) ∣ (period : Int) := by
              refine ⟨((a.step / g : Nat) : Int), ?_⟩
              exact_mod_cast hperB
            unfold intersection
            rw [if_neg (by simp [han, hbn]), if_neg (by simp [has]),
              if_neg (by simp [hbs]), if_neg (by
                change ¬ ((gap % (g : Int) != 0) = true)
                intro hc
                have hne : (gap % (g : Int) != 0) = false := by
                  simp [beq_iff_eq, hgapmod]
                rw [hne] at hc
                contradiction)]
            change contains ⟨first, (period : Int).toNat,
              if first ≤ high then ((high - first) / (period : Int)).toNat + 1 else 0⟩ v = true ↔
              contains a v = true ∧ contains b v = true
            rw [show contains ⟨first, (period : Int).toNat,
                if first ≤ high then ((high - first) / (period : Int)).toNat + 1 else 0⟩ v = true ↔
                first ≤ v ∧ v ≤ high ∧ (period : Int) ∣ v - first from
                span_contains_iff first (period : Int) high v hp]
            constructor
            · rintro ⟨hfirstx, hxhigh, hxfirst⟩
              have hxroot : (period : Int) ∣ v - root := by
                have heq : v - root = (v - first) + (first - root) := by omega
                rw [heq]
                exact Int.dvd_add hxfirst hfroot
              have hvrootA : (a.step : Int) ∣ v - root := Int.dvd_trans hpa hxroot
              have hvrootB : (b.step : Int) ∣ v - root := Int.dvd_trans hpb hxroot
              have hxalo : (a.step : Int) ∣ v - a.lo := by
                have heq : v - a.lo = (v - root) + (root - a.lo) := by omega
                rw [heq]
                exact Int.dvd_add hvrootA hroot.1
              have hxblo : (b.step : Int) ∣ v - b.lo := by
                have heq : v - b.lo = (v - root) + (root - b.lo) := by omega
                rw [heq]
                exact Int.dvd_add hvrootB hroot.2
              have hxlow : low ≤ v := by omega
              have hab := contains_bounds a v
              have hbb := contains_bounds b v
              constructor
              · exact mem_of_bounds_dvd a v hanp hasp (by omega) (by omega) hxalo
              · exact mem_of_bounds_dvd b v hbnp hbsp (by omega) (by omega) hxblo
            · rintro ⟨ha, hb⟩
              have hab := contains_bounds a v ha
              have hbb := contains_bounds b v hb
              have hxalo : (a.step : Int) ∣ v - a.lo := contains_dvd a v ha
              have hxblo : (b.step : Int) ∣ v - b.lo := contains_dvd b v hb
              have hvar : (a.step : Int) ∣ v - root := by
                have heq : v - root = (v - a.lo) - (root - a.lo) := by omega
                rw [heq]
                exact Int.dvd_sub hxalo hroot.1
              have hvbr : (b.step : Int) ∣ v - root := by
                have heq : v - root = (v - b.lo) - (root - b.lo) := by omega
                rw [heq]
                exact Int.dvd_sub hxblo hroot.2
              have hperLcmNat : period = Nat.lcm a.step b.step := by
                rw [hperA]
                exact mul_div_gcd_eq_lcm a.step b.step hasp
              have hxroot : (period : Int) ∣ v - root := by
                have hl := lcm_dvd_of_dvd_of_dvd (a.step : Int) (b.step : Int) (v - root)
                  hvar hvbr
                rw [hperLcmNat]
                simpa using hl
              have hxfirst : (period : Int) ∣ v - first := by
                have heq : v - first = (v - root) - (first - root) := by omega
                rw [heq]
                exact Int.dvd_sub hxroot hfroot
              have hxlow : low ≤ v := by
                have hab := contains_bounds a v ha
                have hbb := contains_bounds b v hb
                dsimp [low]
                omega
              have hfirstx : first ≤ v :=
                first_le_of_congruence low root first v (period : Int) hp hfirst hxlow hxroot
              have hxhigh : v ≤ high := by
                have hab := contains_bounds a v ha
                have hbb := contains_bounds b v hb
                dsimp [high]
                omega
              exact ⟨hfirstx, hxhigh, hxfirst⟩
          · have hgapne : gap % (g : Int) ≠ 0 := by simpa using hgapmod
            unfold intersection
            rw [if_neg (by simp [han, hbn]), if_neg (by simp [has]),
              if_neg (by simp [hbs]), if_pos (by
                have hne : gap % (g : Int) ≠ 0 := hgapmod
                have hne' : (b.lo - a.lo) % (a.step.gcd b.step : Int) ≠ 0 := by
                  simpa [gap, g] using hne
                simpa [hne'])]
            change contains ⟨0, 1, 0⟩ v = true ↔ contains a v = true ∧ contains b v = true
            have hl : contains ⟨0, 1, 0⟩ v = false := by simp [contains]
            rw [hl]
            constructor
            · intro h
              cases h
            · rintro ⟨ha, hb⟩
              have hg := common_gap_dvd a b v ha hb
              exact False.elim (hgapne (by
                have hz := Int.emod_eq_zero_of_dvd hg
                simpa [gap, g] using hz))



/-! ## Common list / progression helpers for the three goals -/

private def valsList (p : Progression) : List Int :=
  (List.range p.n).map (fun k : Nat => p.lo + (k : Int) * (p.step : Int))

private theorem mem_valsList (p : Progression) (v : Int) :
    v ∈ valsList p ↔ contains p v = true := by
  unfold valsList
  rw [List.mem_map]
  constructor
  · rintro ⟨k, hk, hv⟩
    apply (contains_iff_mem p v).mpr
    refine ⟨k, List.mem_range.mp hk, ?_⟩
    simpa [progVal] using hv.symm
  · intro hc
    rcases (contains_iff_mem p v).mp hc with ⟨k, hk, hv⟩
    refine ⟨k, List.mem_range.mpr hk, ?_⟩
    simpa [progVal] using hv.symm


private theorem valsList_nodup_of_step_pos (p : Progression) (hp : 0 < p.step) :
    (valsList p).Nodup := by
  unfold valsList
  exact List.Pairwise.map (fun k : Nat => p.lo + (k : Int) * (p.step : Int))
    (fun a b hne heq => hne (by
      have hmul : (a : Int) * (p.step : Int) = (b : Int) * (p.step : Int) := by omega
      have hnz : (p.step : Int) ≠ 0 := by exact_mod_cast (Nat.ne_of_gt hp)
      have hab : (a : Int) = (b : Int) := Int.eq_of_mul_eq_mul_right hnz hmul
      exact_mod_cast hab)) List.nodup_range

private theorem inter_step_pos_of_left_pos (A B : Progression) (hA : 0 < A.step) :
    0 < (intersection A B).step := by
  unfold intersection
  by_cases h : A.n == 0 || B.n == 0
  · simp [h]
  · rw [if_neg h]
    by_cases hA0 : A.step == 0
    · exact False.elim (by simpa [Nat.ne_of_gt hA] using hA0)
    · rw [if_neg hA0]
      by_cases hB0 : B.step == 0
      · simp [hB0]
      · rw [if_neg hB0]
        by_cases hg : (B.lo - A.lo) % (A.step.gcd B.step : Int) != 0
        · simp [hg]
        · rw [if_neg hg]
          dsimp
          exact Nat.mul_pos (Nat.div_gcd_pos_of_pos_left B.step hA)
            (Nat.pos_of_ne_zero (by simpa using hB0))

private theorem count_common_eq_inter (A B : Progression) (hA : 0 < A.step) :
    (List.range A.n).countP (fun i => contains B (progVal A i)) = (intersection A B).n := by
  let R := intersection A B
  have hR : 0 < R.step := by dsimp [R]; exact inter_step_pos_of_left_pos A B hA
  have hperm : List.Perm ((valsList A).filter (fun v => contains B v)) (valsList R) := by
    apply (List.perm_ext_iff_of_nodup
      (nodup_filter_local (fun v => contains B v) (valsList_nodup_of_step_pos A hA))
      (valsList_nodup_of_step_pos R hR)).mpr
    intro v
    rw [List.mem_filter, mem_valsList, mem_valsList]
    exact (intersection_contains A B v).symm
  have hlen := hperm.length_eq
  rw [← List.countP_eq_length_filter] at hlen
  have hlenR : (valsList R).length = R.n := by simp [valsList]
  rw [hlenR] at hlen
  dsimp [R] at hlen
  unfold valsList at hlen
  simpa [progVal, Function.comp_def] using hlen

private theorem countP_range_shift (n : Nat) (p : Nat → Bool) :
    (List.range n).countP (fun i => p (i+1)) + (if p 0 then 1 else 0) =
      (List.range n).countP p + (if p n then 1 else 0) := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.countP_append, List.countP_append]
      simp only [List.countP_cons, List.countP_nil]
      by_cases h0 : p 0 <;> by_cases hn : p n <;> by_cases hn1 : p (n+1) <;>
        simp [h0, hn, hn1] at ih ⊢ <;> omega

private theorem countP_range_reflect (n : Nat) (p : Nat → Bool) :
    (List.range n).countP (fun i => p (n-1-i)) = (List.range n).countP p := by
  induction n generalizing p with
  | zero => simp
  | succ n ih =>
      cases n with
      | zero => simp
      | succ n =>
          rw [show n + 2 = (n+1)+1 by omega, List.range_succ, List.countP_append,
            List.countP_append]
          simp only [List.countP_cons, List.countP_nil]
          have hsub : ∀ i : Nat, n + 2 - 1 - i = n + 1 - i := by intro i; omega
          simp only [hsub]
          have hih := ih (fun j => p (j+1))
          have href : (List.range (n+1)).countP (fun i => p (n+1-i)) =
              (List.range (n+1)).countP (fun i => p (i+1)) := by
            rw [← hih]
            apply List.countP_congr
            intro i hi
            have hi' : i ≤ n := by
              have := List.mem_range.mp hi
              omega
            have heq : n - i + 1 = n + 1 - i := by omega
            simp [heq]
          rw [href]
          have hshift := countP_range_shift (n+1) p
          simp at hshift ⊢
          omega




private theorem hit_step_zero (b : Lane) (v : Int) (hs : b.step = 0) :
    hit b v = if b.base == v then b.n else 0 := by
  dsimp [hit]
  rw [countP_eq_sum_nat]
  simp [hs]
  by_cases h : v = b.base
  · have hb : b.base = v := h.symm
    rw [show (fun _ : Nat => if v = b.base then 1 else 0) = (fun _ : Nat => 1) by
      funext x; simp [h]]
    rw [show (if b.base = v then b.n else 0) = b.n by simp [hb]]
    simpa using sum_range_const_nat b.n 1
  · have hb : ¬ b.base = v := by intro hh; exact h hh.symm
    rw [show (fun _ : Nat => if v = b.base then 1 else 0) = (fun _ : Nat => 0) by
      funext x; simp [h]]
    rw [show (if b.base = v then b.n else 0) = 0 by simp [hb]]
    induction b.n with
    | zero => simp
    | succ n ih => simp [List.range_succ, ih]


private theorem hit_step_ne (b : Lane) (v : Int) (hs : b.step ≠ 0) :
    hit b v = if (∃ i, i < b.n ∧ v = b.base + b.step * (i : Int)) then 1 else 0 := by
  dsimp [hit]
  rw [countP_range_unique b.n (fun i => v == b.base + b.step * (i : Int))]
  · have hiff : (∃ i, i < b.n ∧ (v == b.base + b.step * (i : Int)) = true) ↔
        (∃ i, i < b.n ∧ v = b.base + b.step * (i : Int)) := by
      constructor
      · rintro ⟨i, hi, hpi⟩
        exact ⟨i, hi, beq_iff_eq.mp hpi⟩
      · rintro ⟨i, hi, hval⟩
        exact ⟨i, hi, by simp [hval]⟩
    by_cases hex : ∃ i, i < b.n ∧ (v == b.base + b.step * (i : Int)) = true
    · have hex' : ∃ i, i < b.n ∧ v = b.base + b.step * (i : Int) := hiff.mp hex
      simp [hex, hex']
    · have hex' : ¬ (∃ i, i < b.n ∧ v = b.base + b.step * (i : Int)) := by
        intro hh; exact hex (hiff.mpr hh)
      simp [hex, hex']
  · intro i j hi hj hpi hpj
    have hv1 : v = b.base + b.step * (i : Int) := beq_iff_eq.mp hpi
    have hv2 : v = b.base + b.step * (j : Int) := beq_iff_eq.mp hpj
    have hm0 : b.step * (i : Int) = b.step * (j : Int) := by omega
    have hm : (i : Int) * b.step = (j : Int) * b.step := by simpa [Int.mul_comm] using hm0
    have hsint : (b.step : Int) ≠ 0 := by exact_mod_cast hs
    have hij : (i : Int) = (j : Int) := Int.eq_of_mul_eq_mul_right hsint hm
    exact Int.ofNat_inj.mp hij


private theorem hit_eq_contains_values (b : Lane) (v : Int) :
    hit b v = (if contains (values b) v then (if b.step == 0 then b.n else 1) else 0) := by
  by_cases hbz : b.step = 0
  · rw [hit_step_zero b v hbz]
    by_cases hbn : b.n = 0
    · simp [contains, hbn, hbz]
    · have hbnpos : 0 < b.n := by omega
      by_cases hveq : b.base = v
      · have hcv : contains (values b) v = true := by
          rw [contains_values_iff]
          exact ⟨0, hbnpos, by simp [hbz, hveq]⟩
        simp [hveq, hcv, hbz]
      · have hcv : ¬ contains (values b) v = true := by
          intro h
          rcases (contains_values_iff b v).mp h with ⟨i, hi, hv⟩
          exact hveq (by simpa [hbz] using hv.symm)
        have hbeq : (b.base == v) = false := beq_eq_false_iff_ne.mpr hveq
        simp [hbeq, hcv, hbz]
  · rw [hit_step_ne b v hbz]
    have hcv := contains_values_iff b v
    by_cases hex : ∃ i, i < b.n ∧ v = b.base + b.step * (i : Int)
    · have hc : contains (values b) v = true := hcv.mpr hex
      simp [hex, hc, hbz]
    · have hc : ¬ contains (values b) v = true := by intro h; exact hex (hcv.mp h)
      simp [hex, hc, hbz]


private theorem count_lane_values_contains (a b : Lane) (ha : a.step ≠ 0) :
    (List.range a.n).countP (fun i : Nat => contains (values b) (a.base + (i : Int) * a.step)) =
      (intersection (values a) (values b)).n := by
  by_cases hpos : 0 < a.step
  · have hnegfalse : ¬ a.step < 0 := by omega
    have hva : values a = ⟨a.base, a.step.natAbs, a.n⟩ := by
      simp [values, hnegfalse]
    rw [hva]
    have habs : (a.step.natAbs : Int) = a.step := Int.natAbs_of_nonneg (by omega)
    have habspos : 0 < a.step.natAbs := by
      have : (0 : Int) < (a.step.natAbs : Int) := by rw [habs]; exact hpos
      exact_mod_cast this
    have h := count_common_eq_inter
      (⟨a.base, a.step.natAbs, a.n⟩ : Progression) (values b) habspos
    simpa [progVal, habs, Int.mul_comm] using h
  · have hneg : a.step < 0 := by omega
    have habs : (a.step.natAbs : Int) = -a.step := by
      rw [← Int.natAbs_neg a.step]
      exact Int.natAbs_of_nonneg (by omega)
    have hva : values a = ⟨a.base + ((a.n - 1 : Nat) : Int) * a.step, a.step.natAbs, a.n⟩ := by
      simp [values, hneg]
    rw [hva]
    have href := countP_range_reflect a.n
      (fun i : Nat => contains (values b) (a.base + (i : Int) * a.step))
    rw [← href]
    have habspos : 0 < a.step.natAbs := Nat.pos_of_ne_zero (by omega : a.step.natAbs ≠ 0)
    have h := count_common_eq_inter
      (⟨a.base + ((a.n - 1 : Nat) : Int) * a.step, a.step.natAbs, a.n⟩ : Progression)
      (values b) habspos
    have hfun : ∀ i ∈ List.range a.n,
        contains (values b) (a.base + ((a.n - 1 - i : Nat) : Int) * a.step) =
        contains (values b) (a.base + ((a.n - 1 : Nat) : Int) * a.step +
          (i : Int) * (a.step.natAbs : Int)) := by
      intro i hi
      have hi' : i < a.n := List.mem_range.mp hi
      have hcast : ((a.n - 1 - i : Nat) : Int) = ((a.n - 1 : Nat) : Int) - (i : Int) := by omega
      rw [hcast, habs]
      congr 1
      grind
    rw [show (List.range a.n).countP
          (fun i : Nat => contains (values b) (a.base + ((a.n - 1 - i : Nat) : Int) * a.step)) =
        (List.range a.n).countP (fun i : Nat =>
          contains (values b) (a.base + ((a.n - 1 : Nat) : Int) * a.step +
            (i : Int) * (a.step.natAbs : Int))) by
          apply List.countP_congr
          intro i hi
          rw [hfun i hi]]
    simpa [progVal] using h

private theorem hit_sum_eq_inter (a b : Lane) (ha : a.step ≠ 0) :
    ((List.range a.n).map (fun i : Nat => hit b (a.base + (i : Int) * a.step))).sum =
      (intersection (values a) (values b)).n * (if b.step == 0 then b.n else 1) := by
  have hcnt := count_lane_values_contains a b ha
  by_cases hbz : b.step = 0
  · have hbcond : (b.step == 0) = true := by simp [hbz]
    rw [if_pos hbcond]
    have hval : ∀ i : Nat, hit b (a.base + (i : Int) * a.step) =
        (if contains (values b) (a.base + (i : Int) * a.step) then b.n else 0) := by
      intro i
      rw [hit_eq_contains_values]
      simp [hbz]
    rw [show ((List.range a.n).map (fun i : Nat => hit b (a.base + (i : Int) * a.step))) =
        ((List.range a.n).map (fun i : Nat =>
          if contains (values b) (a.base + (i : Int) * a.step) then b.n else 0)) by
        apply List.map_congr_left
        intro i hi
        exact hval i]
    rw [sum_range_ite_count, hcnt]
    exact Nat.mul_comm _ _
  · have hbcond : ¬ (b.step == 0) = true := by simp [hbz]
    rw [if_neg hbcond]
    have hval : ∀ i : Nat, hit b (a.base + (i : Int) * a.step) =
        (if contains (values b) (a.base + (i : Int) * a.step) then 1 else 0) := by
      intro i
      rw [hit_eq_contains_values]
      simp [hbz]
    rw [show ((List.range a.n).map (fun i : Nat => hit b (a.base + (i : Int) * a.step))) =
        ((List.range a.n).map (fun i : Nat =>
          if contains (values b) (a.base + (i : Int) * a.step) then 1 else 0)) by
        apply List.map_congr_left
        intro i hi
        exact hval i]
    rw [sum_range_ite_count, hcnt]
    simp

private theorem hit_eq_joinCount (a b : Lane) (ha : a.step = 0) :
    hit b a.base * a.n = joinCount a b := by
  by_cases han : a.n = 0
  · have hva : values a = ⟨a.base, 0, a.n⟩ := by simp [values, ha]
    simp [han, joinCount, hva, intersection]
  · have hva : values a = ⟨a.base, 0, a.n⟩ := by simp [values, ha]
    have hvn : (values b).n = b.n := rfl
    by_cases hbn : b.n = 0
    · simp [hit, joinCount, hbn, hva, hvn, intersection]
    · have hint : intersection (values a) (values b) =
          ⟨a.base, 1, if contains (values b) a.base then 1 else 0⟩ := by
        simp [intersection, han, hva, hvn, hbn]
      unfold joinCount
      rw [hint]
      simp only [ha, ite_true]
      by_cases hc : contains (values b) a.base = true
      · have hex := (contains_values_iff b a.base).mp hc
        by_cases hbz : b.step = 0
        · rw [hit_step_zero b a.base hbz]
          have hbase : b.base = a.base := by
            obtain ⟨i, hi, hval⟩ := hex
            simpa [hbz] using hval.symm
          simp [hbz, hbase, hc, hva, hvn, intersection, han]
          exact Nat.mul_comm _ _
        · rw [hit_step_ne b a.base hbz]
          simp [hbz, hex, hc]
      · have hno : ¬ (∃ i, i < b.n ∧ a.base = b.base + b.step * (i : Int)) := by
          intro hh
          exact hc ((contains_values_iff b a.base).mpr hh)
        by_cases hbz : b.step = 0
        · rw [hit_step_zero b a.base hbz]
          have hbase : b.base ≠ a.base := by
            intro heq
            apply hno
            refine ⟨0, by omega, ?_⟩
            simp [hbz, heq]
          simp [hbz, hbase, hc, hva, hvn, intersection, han]
        · rw [hit_step_ne b a.base hbz]
          simp [hbz, hno, hc]

private theorem joinCount_eq_raw (a b : Lane) :
    ((List.range a.n).map (fun i : Nat => hit b (a.base + (i : Int) * a.step))).sum =
      joinCount a b := by
  by_cases ha : a.step = 0
  · rw [show ((List.range a.n).map (fun i : Nat => hit b (a.base + (i : Int) * a.step))) =
        ((List.range a.n).map (fun _ : Nat => hit b a.base)) by
      apply List.map_congr_left
      intro i hi
      simp [ha]]
    rw [sum_range_const_nat]
    rw [Nat.mul_comm]
    exact hit_eq_joinCount a b ha
  · rw [hit_sum_eq_inter a b ha]
    unfold joinCount
    simp [ha]
private theorem range_succ_map_sum (f : Nat → Int) (n : Nat) :
    ((List.range (n+1)).map f).sum = ((List.range n).map f).sum + f n := by
  rw [show n + 1 = Nat.succ n by omega, List.range_succ, List.map_append, List.sum_append]
  simp









private theorem residue_sum_map_add_int {α : Type} (l : List α) (f g : α → Int) :
    ((l.map fun x => f x + g x).sum) = (l.map f).sum + (l.map g).sum := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih]; omega







private theorem residue_partition_sum (n p : Nat) (hp : 0 < p) (f : Nat → Int) :
  ((List.range (min p n)).map (fun r =>
    ((List.range ((n - r + p - 1) / p)).map (fun q => f (r + q*p))).sum)).sum =
  ((List.range n).map f).sum := by
  induction n with
  | zero => simp
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.sum_append, ← ih]
      simp
      by_cases hnp : n < p
      · have hminn : min p n = n := Nat.min_eq_right (by omega)
        have hmins : min p (n+1) = n+1 := Nat.min_eq_right (by omega)
        rw [hminn, hmins]
        rw [show n + 1 = Nat.succ n by omega, List.range_succ, List.map_append, List.sum_append]
        have hsum : ((List.range n).map (fun r =>
            ((List.range ((n+1-r+p-1)/p)).map (fun q => f (r+q*p))).sum)).sum =
            ((List.range n).map (fun r =>
            ((List.range ((n-r+p-1)/p)).map (fun q => f (r+q*p))).sum)).sum := by
          apply sum_congr_int
          intro r hr
          have hrp : r < p := by
            have := List.mem_range.mp hr
            omega
          have hnmod : n % p = n := Nat.mod_eq_of_lt hnp
          have hne : ¬ n % p == r := by
            intro hh
            have heq : n % p = r := Nat.eq_of_beq_eq_true hh
            have hmem := List.mem_range.mp hr
            omega
          rw [residue_count_succ n p r hp hrp]
          simp [hne]
        rw [hsum]
        have hlast : ((List.range ((n+1-n+p-1)/p)).map (fun q => f (n+q*p))).sum = f n := by
          have hcnt : (n+1-n+p-1)/p = 1 := by
            have hn1 : n + 1 - n = 1 := by omega
            rw [hn1]
            have hp1 : 1 + p - 1 = p := by omega
            rw [hp1, Nat.div_self hp]
          rw [hcnt]
          simp
        simp only [List.map_cons, List.map_nil, List.sum_cons, List.sum_nil]
        rw [hlast]
        omega
      · have hminn : min p n = p := Nat.min_eq_left (by omega)
        have hmins : min p (n+1) = p := Nat.min_eq_left (by omega)
        rw [hminn, hmins]
        have hsum : ((List.range p).map (fun r =>
            ((List.range ((n+1-r+p-1)/p)).map (fun q => f (r+q*p))).sum)).sum =
            ((List.range p).map (fun r =>
              ((List.range ((n-r+p-1)/p)).map (fun q => f (r+q*p))).sum +
                if n % p == r then f n else 0)).sum := by
          apply sum_congr_int
          intro r hr
          have hrp : r < p := List.mem_range.mp hr
          rw [residue_count_succ n p r hp hrp]
          by_cases hnr : n % p == r
          · rw [if_pos hnr, range_succ_map_sum]
            have hcnt : (n - r + p - 1) / p = n / p := by
              rw [mod_step_count n p r hp hrp]
              have hlt : ¬ r < n % p := by
                have heq : n % p = r := Nat.eq_of_beq_eq_true hnr
                omega
              simp [hlt]
            rw [hcnt]
            have hval : r + (n / p) * p = n := by
              have hd := Nat.div_add_mod n p
              rw [Nat.mul_comm p (n / p)] at hd
              have heq : n % p = r := Nat.eq_of_beq_eq_true hnr
              omega
            rw [hval]
            simp [hnr]
          · simp [hnr]
        rw [hsum, residue_sum_map_add_int]
        have hif : ((List.range p).map (fun r => if n % p == r then f n else 0)).sum = f n := by
          rw [sum_ite_filter, range_filter_mod_singleton n p hp]
          simp
        rw [hif]



/-! ## LaneMajor specific lemmas and goals -/

private def lmValue (c : Config) (i : Nat) : Int :=
  c.base + c.step * (i / width c : Nat) + c.bias * (i % width c : Nat)

private theorem rows_lm (c : Config) :
    rows layout c = (List.range c.n).map (fun i : Nat => (i, lmValue c i)) := by
  unfold rows
  apply range_filterMap_all
  intro i hi
  simp [layout, lmValue]

private theorem lmValue_residue (c : Config) (r q : Nat) (hr : r < width c) :
    lmValue c (r + q * width c) = (c.base + c.bias * r) + (q : Int) * c.step := by
  have hp : 0 < width c := by dsimp [width]; omega
  have hmod : (r + q * width c) % width c = r := by
    rw [Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt hr]
  have hdiv : (r + q * width c) / width c = q := by
    rw [Nat.add_mul_div_right r q hp, Nat.div_eq_of_lt hr]
    simp
  dsimp [lmValue]
  have hcast : ((r + q * width c : Nat) : Int) = (r : Int) + (q : Int) * (width c : Int) := by simp
  rw [← hcast]
  have hdivI : ((r + q * width c : Nat) : Int) / (width c : Int) = (q : Int) := by
    exact_mod_cast hdiv
  have hmodI : ((r + q * width c : Nat) : Int) % (width c : Int) = (r : Int) := by
    exact_mod_cast hmod
  rw [hdivI, hmodI]
  grind

private theorem lm_lane_count (c : Config) (r : Nat) :
    (lane c.n r (width c) (c.base + c.bias * r) c.step).n =
      (c.n - r + width c - 1) / width c := by
  rfl

private theorem lm_lanes (c : Config) :
    layout.lanes c = (List.range (min (width c) c.n)).map (fun r : Nat =>
      lane c.n r (width c) (c.base + c.bias * r) c.step) := by
  rfl

private theorem sum_natCast_list {α : Type} (l : List α) (f : α → Nat) :
    ((l.map (fun x => (f x : Int))).sum) = (((l.map f).sum : Nat) : Int) := by
  induction l with
  | nil => simp
  | cons x xs ih => simp [ih, Int.natCast_add]

private theorem residue_partition_sum_nat (n p : Nat) (hp : 0 < p) (f : Nat → Nat) :
    ((List.range n).map f).sum =
      ((List.range (min p n)).map (fun r : Nat =>
        ((List.range ((n - r + p - 1) / p)).map (fun q : Nat => f (r + q * p))).sum)).sum := by
  let g : Nat → Nat := fun r => ((List.range ((n - r + p - 1) / p)).map
    (fun q : Nat => f (r + q * p))).sum
  apply Int.ofNat_inj.mp
  rw [← sum_natCast_list (List.range n) f]
  rw [← residue_partition_sum n p hp (fun i => (f i : Int))]
  have hinner : ∀ r : Nat,
      ((List.range ((n - r + p - 1) / p)).map (fun q : Nat => (f (r + q * p) : Int))).sum =
        (g r : Int) := by
    intro r
    dsimp [g]
    exact sum_natCast_list (List.range ((n - r + p - 1) / p)) (fun q => f (r + q * p))
  rw [show (List.range (min p n)).map (fun r : Nat =>
        ((List.range ((n - r + p - 1) / p)).map (fun q : Nat => (f (r + q * p) : Int))).sum) =
      (List.range (min p n)).map (fun r : Nat => (g r : Int)) by
      apply List.map_congr_left
      intro r hr
      exact hinner r]
  exact sum_natCast_list (List.range (min p n)) g

theorem sound_ResidueJoin :
    TinylambOpt.ResearchGoals.Atlas.EncodedPages.LaneMajor.ResidueJoin.Goal := by
  intro c b
  let p := width c
  have hp : 0 < p := by dsimp [p, width]; omega
  rw [rows_lm]
  simp only [List.map_map, Function.comp_apply]
  change ((List.range c.n).map (fun i : Nat => hit b (lmValue c i))).sum =
    ((layout.lanes c).map (joinCount · b)).sum
  rw [residue_partition_sum_nat c.n p hp (fun i : Nat => hit b (lmValue c i))]
  rw [lm_lanes]
  simp only [List.map_map, Function.comp_apply]
  apply congrArg List.sum
  apply List.map_congr_left
  intro r hr
  have hrp : r < width c := by
    have := List.mem_range.mp hr
    omega
  rw [show ((List.range ((c.n - r + width c - 1) / width c)).map (fun q : Nat =>
        hit b (lmValue c (r + q * width c)))).sum =
      ((List.range ((c.n - r + width c - 1) / width c)).map (fun q : Nat =>
        hit b ((c.base + c.bias * r) + (q : Int) * c.step))).sum by
    apply congrArg List.sum
    apply List.map_congr_left
    intro q hq
    rw [lmValue_residue c r q hrp]]
  change ((List.range ((c.n - r + width c - 1) / width c)).map (fun q : Nat =>
      hit b ((c.base + c.bias * r) + (q : Int) * c.step))).sum =
    joinCount (lane c.n r (width c) (c.base + c.bias * r) c.step) b
  exact joinCount_eq_raw (lane c.n r (width c) (c.base + c.bias * r) c.step) b


private theorem perm_valsList_inter (p q : Progression) (hp : 0 < p.step) :
    List.Perm (valsList (intersection p q)) ((valsList p).filter (contains q)) := by
  apply (List.perm_ext_iff_of_nodup
    (valsList_nodup_of_step_pos _ (inter_step_pos_of_left_pos p q hp))
    (nodup_filter_local (contains q) (valsList_nodup_of_step_pos p hp))).mpr
  intro v
  rw [mem_valsList, List.mem_filter, mem_valsList]
  exact intersection_contains p q v

private theorem sum_valsList_filter (p q : Progression) (hp : 0 < p.step) (F : Int → Int) :
    ((valsList (intersection p q)).map F).sum = (((valsList p).filter (contains q)).map F).sum := by
  exact list_sum_perm ((perm_valsList_inter p q hp).map F)

private theorem sum_affine (n : Nat) (x dx : Int) :
    ((List.range n).map (fun k : Nat => x + (k : Int) * dx)).sum =
      (n : Int) * x + tri n * dx := by
  induction n with
  | zero => simp [tri, TinylambOpt.ResearchGoals.PairAggregates.choose2]
  | succ n ih =>
      rw [List.range_succ, List.map_append, List.sum_append, ih, tri_succ]
      simp [Int.natCast_add]
      grind

private theorem pos_index (a : Lane) (ha : 0 < a.stride) {pos : Int}
    (hpos : contains (positions a) pos = true) :
    ∃ i : Nat, i < a.n ∧ pos = (a.start : Int) + (i : Int) * (a.stride : Int) ∧
      (pos - (a.start : Int)) / (a.stride : Int) = (i : Int) := by
  rcases (contains_iff_mem (positions a) pos).mp hpos with ⟨i, hi, hival⟩
  dsimp [progVal, positions] at hival
  refine ⟨i, hi, hival, ?_⟩
  rw [show pos - (a.start : Int) = (i : Int) * (a.stride : Int) by omega]
  exact Int.mul_ediv_cancel (i : Int) (by exact_mod_cast (Nat.ne_of_gt ha))

private theorem filter_map_eq_map_filter {α β : Type} (f : α → β) (l : List α) (p : β → Bool) :
    (l.map f).filter p = (l.filter (fun x => p (f x))).map f := by
  induction l with
  | nil => simp
  | cons x xs ih => by_cases h : p (f x) <;> simp [h, ih]

