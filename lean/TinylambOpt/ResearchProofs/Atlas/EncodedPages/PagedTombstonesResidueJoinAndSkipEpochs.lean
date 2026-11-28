import TinylambOpt.ResearchProofs.SharedPairs.Pair_ac3b921696
import TinylambOpt.ResearchProofs.SharedPairs.Pair_b4d844b2d6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_55d55b340c
import TinylambOpt.ResearchProofs.SharedPairs.Pair_9cf32c2898
import TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762
import TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

/-!
SQL scans and aggregates can use encoded page structure when positions and arithmetic
summaries agree with expanded rows.

Proved

- `PagedTombstones.ResidueJoin` — `∀ c (b : Lane), ((rows layout c).map (fun r =>
  (List.range b.n).countP (fun (i : Nat) => r.2 == b.base+b.step*(i:Int)))).sum =
  ((layout.lanes c).map (joinCount · b)).sum`
- `PagedTombstones.SkipEpochs` — `∀ c, (rows layout c).length = (c.n/(2*width c))*width
  c + min (width c) (c.n%(2*width c))`
-/

set_option maxHeartbeats 0
set_option maxRecDepth 10000
set_option linter.unusedSimpArgs false
set_option linter.unusedVariables false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.Atlas.EncodedPages.PagedTombstonesResidueJoinAndSkipEpochs
open TinylambOpt.ResearchProofs.SharedPairs.Pair_ac3b921696.V1 (contains_bounds contains_const_iff rows_sum_hit)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b4d844b2d6.V1 (period_dvd_delta)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_55d55b340c.V1 (contains_dvd)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_9cf32c2898.V1 (common_gap_dvd)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_cfd2504762.V1 (mem_progVals nodup_progVals progVals)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V3 (choose2_succ intersection_step_pos)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V2 (countP_eq_sum_nat nodup_filter_bool sum_map_ite_zero)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V1 (bezout_reduced_inverse bezout_spec contains_iff_mem contains_prog_one contains_values_iff countP_eq_sum countP_range_unique count_tiles decide_eq_of_iff div_eq_one_of_bounds filterMap_congr' filterMap_some_eq_map filter_congr_bool first_le_of_congruence first_root_dvd hit hit_eq_contains_ne hit_eq_joinCount hit_step_ne hit_step_zero laneVal laneVal_list_nodup laneVal_mem_values length_filterMap_isSome map_pair_filter mem_of_bounds_dvd min_succ_right mod_step_count partialSum_eq_sum partialSum_succ progMem progVal range_filterMap_all range_filter_mod_eq reduced_coprime root_dvd span_contains_iff squares_succ striped_sum_partition_nat succ_div_step succ_mod_step sum_filterMap_ite sum_filter_eq_countP sum_map_add_int sum_map_const_int sum_map_const_nat sum_map_sub sum_map_zero_nat sum_natCast_eq sum_range_const_nat sum_range_succ sum_update_nat tile_even_iff tri_succ)

open TinylambOpt.ResearchGoals.Atlas.EncodedPages
open TinylambOpt.ResearchGoals.Atlas.EncodedPages.PagedTombstones

-- =====================================================================
-- Generic list helpers
-- =====================================================================


















-- =====================================================================
-- Arithmetic progressions: membership and intersection
-- (adapted from ResearchProofs/Atlas/EncodedPages4.lean)
-- =====================================================================


















private theorem intersection_contains (a b : Progression) (v : Int) :
    contains (intersection a b) v = true ↔ contains a v = true ∧ contains b v = true := by
  rcases a with ⟨alo, ast, an⟩
  rcases b with ⟨blo, bst, bn⟩
  by_cases han : an = 0
  · subst an
    simp [intersection, contains]
  · by_cases hbn : bn = 0
    · subst bn
      simp [intersection, contains]
    · have hanp : 0 < an := by omega
      have hbnp : 0 < bn := by omega
      by_cases has : ast = 0
      · subst ast
        have hinter : intersection ⟨alo, 0, an⟩ ⟨blo, bst, bn⟩ =
            ⟨alo, 1, if contains ⟨blo, bst, bn⟩ alo then 1 else 0⟩ := by
          simp [intersection, han, hbn]
        rw [hinter]
        by_cases hb : contains ⟨blo, bst, bn⟩ alo = true
        · simp only [hb, if_true]
          rw [contains_prog_one _ _ (by decide)]
          constructor
          · intro hv
            exact ⟨(contains_const_iff alo an v).mpr ⟨by omega, hv.2⟩, hv.2 ▸ hb⟩
          · rintro ⟨ha, _⟩
            have hv : v = alo := (contains_const_iff alo an v).mp ha |>.2
            exact ⟨by omega, hv⟩
        · have hbf : contains ⟨blo, bst, bn⟩ alo = false := by
            cases h : contains ⟨blo, bst, bn⟩ alo <;> simp_all
          simp only [hb, if_false]
          rw [contains_prog_one _ _ (by decide)]
          constructor
          · rintro ⟨hk, _⟩
            change 0 < 0 at hk
            omega
          · rintro ⟨ha, hbv⟩
            exfalso
            have hv : v = alo := (contains_const_iff alo an v).mp ha |>.2
            have hbfv : contains ⟨blo, bst, bn⟩ v = false := by simpa [hv] using hbf
            rw [hbfv] at hbv
            cases hbv
      · by_cases hbs : bst = 0
        · subst bst
          have hinter : intersection ⟨alo, ast, an⟩ ⟨blo, 0, bn⟩ =
              ⟨blo, 1, if contains ⟨alo, ast, an⟩ blo then 1 else 0⟩ := by
            simp [intersection, han, hbn, has]
          rw [hinter]
          by_cases ha : contains ⟨alo, ast, an⟩ blo = true
          · simp only [ha, if_true]
            rw [contains_prog_one _ _ (by decide)]
            constructor
            · intro hv
              exact ⟨hv.2 ▸ ha, (contains_const_iff blo bn v).mpr ⟨by omega, hv.2⟩⟩
            · rintro ⟨_, hbv⟩
              have hv : v = blo := (contains_const_iff blo bn v).mp hbv |>.2
              exact ⟨by omega, hv⟩
          · have haf : contains ⟨alo, ast, an⟩ blo = false := by
              cases h : contains ⟨alo, ast, an⟩ blo <;> simp_all
            simp only [ha, if_false]
            rw [contains_prog_one _ _ (by decide)]
            constructor
            · rintro ⟨hk, _⟩
              change 0 < 0 at hk
              omega
            · rintro ⟨hav, hbv⟩
              exfalso
              have hv : v = blo := (contains_const_iff blo bn v).mp hbv |>.2
              have hafv : contains ⟨alo, ast, an⟩ v = false := by simpa [hv] using haf
              rw [hafv] at hav
              cases hav
        · have hasp : 0 < ast := Nat.pos_of_ne_zero has
          have hbsp : 0 < bst := Nat.pos_of_ne_zero hbs
          let g := ast.gcd bst
          let gap := blo - alo
          let period := (ast / g) * bst
          let unit := (bezout (ast / g) (bst / g)).1
          let root := alo + (ast : Int) * ((gap / (g : Int) * unit) % ((bst / g : Nat) : Int))
          let low := max alo blo
          let first := low + (root - low) % (period : Int)
          let high := min (lastVal ⟨alo, ast, an⟩) (lastVal ⟨blo, bst, bn⟩)
          have hpNat : 0 < period := by
            dsimp [period]
            exact Nat.mul_pos (Nat.div_gcd_pos_of_pos_left bst hasp) hbsp
          have hp : (0 : Int) < period := by exact_mod_cast hpNat
          have hgapdef : gap = blo - alo := rfl
          by_cases hgapmod : gap % (g : Int) = 0
          · have hgap : (g : Int) ∣ gap := Int.dvd_of_emod_eq_zero hgapmod
            have hroot := root_dvd ast bst hasp hbsp alo blo gap hgapdef hgap
            have hfirst : first = low + (root - low) % (period : Int) := rfl
            have hfroot := first_root_dvd low root first period hp hfirst
            have hremnon : 0 ≤ (root - low) % (period : Int) := Int.emod_nonneg _ (by omega)
            have hflow : low ≤ first := by dsimp [first]; omega
            have hpa : (ast : Int) ∣ (period : Int) := by
              refine ⟨((bst / g : Nat) : Int), ?_⟩
              have hnat : period = ast * (bst / g) := by
                dsimp [period, g]
                have h1 : ast / ast.gcd bst * ast.gcd bst = ast :=
                  Nat.div_mul_cancel (Nat.gcd_dvd_left ast bst)
                have h2 : ast.gcd bst * (bst / ast.gcd bst) = bst :=
                  Nat.mul_div_cancel' (Nat.gcd_dvd_right ast bst)
                grind
              exact_mod_cast hnat
            have hpb : (bst : Int) ∣ (period : Int) := by
              refine ⟨((ast / g : Nat) : Int), ?_⟩
              have hnat : period = bst * (ast / g) := by
                dsimp [period, g]
                rw [Nat.mul_comm]
              exact_mod_cast hnat
            have hinter : intersection ⟨alo, ast, an⟩ ⟨blo, bst, bn⟩ =
                ⟨first, period, if first ≤ high then ((high - first) / (period : Int)).toNat + 1 else 0⟩ := by
              unfold intersection
              simp [han, hbn, has, hbs, hgapmod, g, gap, period, unit, root, low, first, high]
            rw [hinter]
            have hspan := span_contains_iff first (period : Int) high v hp
            have hpernonneg : (0 : Int) ≤ (period : Int) := by exact_mod_cast (Nat.zero_le period)
            have htonat : (period : Int).toNat = period := by exact_mod_cast (Int.toNat_of_nonneg hpernonneg)
            simp only [htonat] at hspan
            rw [hspan]
            have hrootA : (ast : Int) ∣ root - alo := by simpa only [root, g, unit] using hroot.1
            have hrootB : (bst : Int) ∣ root - blo := by simpa only [root, g, unit] using hroot.2
            constructor
            · rintro ⟨hfirstx, hxhigh, hxfirst⟩
              have hxfirstA : (ast : Int) ∣ v - first := Int.dvd_trans hpa hxfirst
              have hrootAst : (ast : Int) ∣ first - root := Int.dvd_trans hpa hfroot
              have hxrootA : (ast : Int) ∣ v - root := by
                have htmp := Int.dvd_add (a := (ast : Int)) (b := v - first) (c := first - root) hxfirstA hrootAst
                have heq : v - first + (first - root) = v - root := by omega
                rwa [heq] at htmp
              have hxalo : (ast : Int) ∣ v - alo := by
                have htmp := Int.dvd_add (a := (ast : Int)) (b := v - root) (c := root - alo) hxrootA hrootA
                have heq : v - root + (root - alo) = v - alo := by omega
                rwa [heq] at htmp
              have hxfirstB : (bst : Int) ∣ v - first := Int.dvd_trans hpb hxfirst
              have hrootBst : (bst : Int) ∣ first - root := Int.dvd_trans hpb hfroot
              have hxrootB : (bst : Int) ∣ v - root := by
                have htmp := Int.dvd_add (a := (bst : Int)) (b := v - first) (c := first - root) hxfirstB hrootBst
                have heq : v - first + (first - root) = v - root := by omega
                rwa [heq] at htmp
              have hxblo : (bst : Int) ∣ v - blo := by
                have htmp := Int.dvd_add (a := (bst : Int)) (b := v - root) (c := root - blo) hxrootB hrootB
                have heq : v - root + (root - blo) = v - blo := by omega
                rwa [heq] at htmp
              have halow : alo ≤ low := by dsimp [low]; omega
              have hblow : blo ≤ low := by dsimp [low]; omega
              have hhigha : high ≤ lastVal ⟨alo, ast, an⟩ := by dsimp [high]; omega
              have hhighb : high ≤ lastVal ⟨blo, bst, bn⟩ := by dsimp [high]; omega
              constructor
              · exact mem_of_bounds_dvd ⟨alo, ast, an⟩ v hanp hasp
                  (Int.le_trans halow (Int.le_trans hflow hfirstx)) (Int.le_trans hxhigh hhigha) hxalo
              · exact mem_of_bounds_dvd ⟨blo, bst, bn⟩ v hbnp hbsp
                  (Int.le_trans hblow (Int.le_trans hflow hfirstx)) (Int.le_trans hxhigh hhighb) hxblo
            · rintro ⟨ha, hb⟩
              have hab := contains_bounds ⟨alo, ast, an⟩ v ha
              have hbb := contains_bounds ⟨blo, bst, bn⟩ v hb
              have hxalo : (ast : Int) ∣ v - alo := contains_dvd ⟨alo, ast, an⟩ v ha
              have hxblo : (bst : Int) ∣ v - blo := contains_dvd ⟨blo, bst, bn⟩ v hb
              have hxrootA : (ast : Int) ∣ v - root := by
                have htmp := Int.dvd_sub (a := (ast : Int)) (b := v - alo) (c := root - alo) hxalo hrootA
                have heq : v - alo - (root - alo) = v - root := by omega
                rwa [heq] at htmp
              have hxrootB : (bst : Int) ∣ v - root := by
                have htmp := Int.dvd_sub (a := (bst : Int)) (b := v - blo) (c := root - blo) hxblo hrootB
                have heq : v - blo - (root - blo) = v - root := by omega
                rwa [heq] at htmp
              have hrootPer : (period : Int) ∣ v - root := by
                have hpv := period_dvd_delta ast bst hasp hbsp (v - root) hxrootA hxrootB
                simpa [period, g] using hpv
              have hxfirst : (period : Int) ∣ v - first := by
                have heq : v - first = (v - root) - (first - root) := by omega
                rw [heq]
                exact Int.dvd_sub (a := (period : Int)) (b := v - root) (c := first - root) hrootPer hfroot
              have halov : alo ≤ v := (contains_bounds ⟨alo, ast, an⟩ v ha).1
              have hblov : blo ≤ v := (contains_bounds ⟨blo, bst, bn⟩ v hb).1
              have hlowv : low ≤ v := by dsimp [low]; omega
              have hhigh' : v ≤ high := by dsimp [high]; omega
              exact ⟨first_le_of_congruence low root first v period hp hfirst hlowv hrootPer, hhigh', hxfirst⟩
          · have hbne : (gap % (g : Int) == 0) = false := beq_eq_false_iff_ne.mpr hgapmod
            have hinter : intersection ⟨alo, ast, an⟩ ⟨blo, bst, bn⟩ = ⟨0, 1, 0⟩ := by
              unfold intersection
              simp [han, hbn, has, hbs, hbne, gap, g, hgapmod]
            rw [hinter]
            have hleft : (contains ⟨0, 1, 0⟩ v = true) = False := by simp [contains]
            rw [hleft]
            constructor
            · intro h
              cases h
            · rintro ⟨ha, hb⟩
              have hg := common_gap_dvd ⟨alo, ast, an⟩ ⟨blo, bst, bn⟩ v ha hb
              exact (hgapmod (Int.emod_eq_zero_of_dvd hg)).elim






private theorem inter_count (a b : Progression) (ha : 0 < a.step) :
    (intersection a b).n = ((progVals a).filter (fun v => contains b v = true)).length := by
  let i := intersection a b
  have hi_step : 0 < i.step := intersection_step_pos a b
  have hni : (progVals i).Nodup := nodup_progVals i hi_step
  have hna : (progVals a).Nodup := nodup_progVals a ha
  have hsub1 : progVals i ⊆ (progVals a).filter (fun v => contains b v = true) := by
    intro v hv
    rw [mem_progVals] at hv
    rw [List.mem_filter]
    have hboth := (intersection_contains a b v).mp hv
    exact ⟨(mem_progVals a v).mpr hboth.1, hboth.2⟩
  have hsub2 : (progVals a).filter (fun v => contains b v = true) ⊆ progVals i := by
    intro v hv
    rw [List.mem_filter] at hv
    rw [mem_progVals]
    exact (intersection_contains a b v).mpr ⟨(mem_progVals a v).mp hv.1, hv.2⟩
  have hle1 : (progVals i).length ≤ ((progVals a).filter (fun v => contains b v = true)).length :=
    hni.length_le_of_subset hsub1
  have hle2 : ((progVals a).filter (fun v => contains b v = true)).length ≤ (progVals i).length :=
    (nodup_filter_bool (progVals a) hna (fun v => contains b v = true)).length_le_of_subset hsub2
  have heq : (progVals i).length = ((progVals a).filter (fun v => contains b v = true)).length :=
    Nat.le_antisymm hle1 hle2
  simpa [progVals, i] using heq










theorem sound_SkipEpochs : SkipEpochs.Goal := by
  intro c
  let w := width c
  have hw : 0 < w := by dsimp [w, width]; omega
  have hrows : (rows layout c).length = ((List.range c.n).filter (fun i => i % (2 * w) < w)).length := by
    unfold rows
    rw [length_filterMap_isSome]
    apply congrArg List.length
    apply filter_congr_bool
    intro i hi
    simp only [layout, Option.map_some, Option.map_none, Option.isSome_some, Option.isSome_none]
    have ht : ((i / w) % 2 == 0) = (i % (2 * w) < w) := tile_even_iff w i hw
    by_cases h : (i / w) % 2 == 0
    · have hh : i % (2 * w) < w := by rw [← ht]; exact h
      have hh' : i / width c % 2 == 0 := by simpa [w] using h
      simpa [hh'] using hh
    · have hh : ¬ i % (2 * w) < w := by
        intro hhh
        exact h (by rw [ht]; exact hhh)
      have hh' : ¬ i / width c % 2 == 0 := by
        intro hhh
        exact h (by simpa [w] using hhh)
      have hwle : w ≤ i % (2*w) := by omega
      simpa [hh'] using hwle
  rw [hrows]
  exact count_tiles c.n w hw































private theorem count_laneVal_prop (a : Lane) (ha : a.step ≠ 0) (P : Int → Bool) :
    ((List.range a.n).filter (fun i => P (laneVal a i))).length =
      ((progVals (values a)).filter P).length := by
  let l1 := (List.range a.n).map (fun i => laneVal a i)
  let l2 := progVals (values a)
  have hnod1 : l1.Nodup := by
    dsimp [l1]
    exact laneVal_list_nodup a ha
  have hva : 0 < (values a).step := by
    dsimp [values]
    exact Nat.pos_of_ne_zero (Int.natAbs_ne_zero.mpr ha)
  have hnod2 : l2.Nodup := by
    dsimp [l2]
    exact nodup_progVals (values a) hva
  have hmem1 : ∀ v, v ∈ l1 ↔ contains (values a) v = true := by
    intro v
    dsimp [l1]
    exact laneVal_mem_values a v
  have hmem2 : ∀ v, v ∈ l2 ↔ contains (values a) v = true := by
    intro v
    dsimp [l2]
    exact mem_progVals (values a) v
  have hsub1 : (l1.filter P) ⊆ (l2.filter P) := by
    intro v hv
    rw [List.mem_filter] at hv ⊢
    exact ⟨(hmem2 v).mpr ((hmem1 v).mp hv.1), hv.2⟩
  have hsub2 : (l2.filter P) ⊆ (l1.filter P) := by
    intro v hv
    rw [List.mem_filter] at hv ⊢
    exact ⟨(hmem1 v).mpr ((hmem2 v).mp hv.1), hv.2⟩
  have hle1 := (nodup_filter_bool l1 hnod1 P).length_le_of_subset hsub1
  have hle2 := (nodup_filter_bool l2 hnod2 P).length_le_of_subset hsub2
  have heq := Nat.le_antisymm hle1 hle2
  have hfiltermap : (l1.filter P).length = ((List.range a.n).filter (fun i => P (laneVal a i))).length := by
    dsimp [l1]
    rw [List.filter_map, List.length_map]
    rfl
  rw [← hfiltermap]
  exact heq


private theorem hit_eq_joinCount_general (a b : Lane) :
    ((List.range a.n).map (fun i => hit b (laneVal a i))).sum = joinCount a b := by
  by_cases ha : a.step = 0
  · have hsum : ((List.range a.n).map (fun i => hit b (laneVal a i))).sum =
        ((List.range a.n).map (fun _ => hit b a.base)).sum := by
      apply congrArg List.sum
      apply List.map_congr_left
      intro i hi
      simp [laneVal, ha]
    rw [hsum]
    rw [sum_map_const_nat]
    simp only [List.length_range]
    rw [Nat.mul_comm]
    exact hit_eq_joinCount a b ha
  · by_cases hbn : b.n = 0
    · have hhit0 : ∀ v, hit b v = 0 := by
        intro v
        dsimp [hit]
        simp [hbn]
      rw [show ((List.range a.n).map (fun i => hit b (laneVal a i))).sum = 0 by
        rw [show (List.range a.n).map (fun i => hit b (laneVal a i)) =
            (List.range a.n).map (fun _ => 0) by
          apply List.map_congr_left
          intro i hi
          exact hhit0 (laneVal a i)]
        exact sum_map_zero_nat (List.range a.n)]
      have hvn : (values b).n = b.n := rfl
      have hint : intersection (values a) (values b) = ⟨0, 1, 0⟩ := by
        unfold intersection
        have hor : ((values a).n == 0 || (values b).n == 0) = true := by
          simp [hvn, hbn]
        rw [if_pos hor]
        rfl
      unfold joinCount
      rw [hint]
      simp [hbn]
    · by_cases hb : b.step = 0
      · have hhit : ∀ v, hit b v = if b.base == v then b.n else 0 := by
          intro v
          exact hit_step_zero b v hb
        have hsum : ((List.range a.n).map (fun i => hit b (laneVal a i))).sum =
            ((List.range a.n).map (fun i => if b.base == laneVal a i then b.n else 0)).sum := by
          apply congrArg List.sum
          apply List.map_congr_left
          intro i hi
          exact hhit (laneVal a i)
        rw [hsum]
        rw [sum_filter_eq_countP]
        have hcnt : (List.range a.n).countP (fun i => b.base == laneVal a i) =
            (intersection (values a) (values b)).n := by
          have hP : ∀ i, (b.base == laneVal a i) = true ↔
              contains (values b) (laneVal a i) = true := by
            intro i
            have hvb : values b = ⟨b.base, 0, b.n⟩ := by
              dsimp [values]
              rw [if_neg]
              · simp [hb]
              · omega
            rw [hvb, contains_const_iff]
            constructor
            · intro hh
              exact ⟨by omega, (beq_iff_eq.mp hh).symm⟩
            · rintro ⟨_, hv⟩
              exact beq_iff_eq.mpr hv.symm
          have hP' : (List.range a.n).countP (fun i => b.base == laneVal a i) =
              (List.range a.n).countP (fun i => contains (values b) (laneVal a i)) := by
            apply List.countP_congr
            intro i hi
            exact hP i
          rw [hP', List.countP_eq_length_filter]
          rw [count_laneVal_prop a ha (fun v => contains (values b) v)]
          have hva : 0 < (values a).step := by
            dsimp [values]
            exact Nat.pos_of_ne_zero (Int.natAbs_ne_zero.mpr ha)
          exact (inter_count (values a) (values b) hva).symm
        rw [hcnt]
        unfold joinCount
        simp [ha, hb, Nat.mul_assoc]
      · have hsum : ((List.range a.n).map (fun i => hit b (laneVal a i))).sum =
            ((List.range a.n).map (fun i => if contains (values b) (laneVal a i) = true then 1 else 0)).sum := by
          apply congrArg List.sum
          apply List.map_congr_left
          intro i hi
          exact hit_eq_contains_ne b hb (laneVal a i)
        rw [hsum]
        rw [← countP_eq_sum_nat]
        rw [List.countP_eq_length_filter]
        rw [count_laneVal_prop a ha (fun v => contains (values b) v)]
        have hfiltereq : (progVals (values a)).filter (fun v => contains (values b) v) =
            (progVals (values a)).filter (fun v => decide (contains (values b) v = true)) := by
          apply filter_congr_bool
          intro v hv
          cases h : contains (values b) v <;> simp [h]
        rw [hfiltereq]
        have hva : 0 < (values a).step := by
          dsimp [values]
          exact Nat.pos_of_ne_zero (Int.natAbs_ne_zero.mpr ha)
        rw [← inter_count (values a) (values b) hva]
        unfold joinCount
        simp [ha, hb]





theorem sound_ResidueJoin : ResidueJoin.Goal := by
  intro c b
  let w := width c
  let p := 2 * w
  have hw : 0 < w := by dsimp [w, width]; omega
  have hp : 0 < p := by dsimp [p]; omega
  rw [rows_sum_hit]
  have hcond : ∀ i : Nat,
      (if (i / width c) % 2 == 0 then
        (List.range b.n).countP (fun j : Nat => c.base + c.step * (i : Int) == b.base + b.step * (j : Int))
      else 0) =
      (if i % p < w then hit b (c.base + c.step * (i : Int)) else 0) := by
    intro i
    have ht := tile_even_iff w i hw
    have ht' : ((i / width c) % 2 == 0) ↔ i % p < w := by simpa [w, p] using ht
    by_cases h : (i / width c) % 2 == 0
    · have hiw : i % p < w := ht'.mp h
      simp [h, hiw, hit]
    · have hiw : ¬ i % p < w := by intro hh; exact h (ht'.mpr hh)
      simp [h, hiw]
  rw [show (List.range c.n).map (fun i : Nat =>
      if (i / width c) % 2 == 0 then
        (List.range b.n).countP (fun j : Nat => c.base + c.step * (i : Int) == b.base + b.step * (j : Int))
      else 0) =
      (List.range c.n).map (fun i : Nat =>
      if i % p < w then hit b (c.base + c.step * (i : Int)) else 0) from
    List.map_congr_left (fun i hi => hcond i)]
  let F : Nat → Nat := fun i => if i % p < w then hit b (c.base + c.step * (i : Int)) else 0
  change ((List.range c.n).map F).sum = ((layout.lanes c).map (joinCount · b)).sum
  rw [striped_sum_partition_nat p hp F (List.range c.n)]
  have hcol : ∀ r, r < p →
      ((List.range ((c.n - r + p - 1) / p)).map (fun q : Nat => F (r + q*p))).sum =
      if r < w then ((List.range ((c.n - r + p - 1) / p)).map
        (fun q : Nat => hit b ((c.base + c.step * (r : Int)) + (q : Int) * (c.step * p)))).sum else 0 := by
    intro r hr
    have hmod : ∀ q : Nat, (r + q*p) % p = r := by
      intro q
      rw [Nat.add_mul_mod_self_right, Nat.mod_eq_of_lt hr]
    by_cases hrw : r < w
    · simp only [hrw, if_true]
      apply congrArg List.sum
      apply List.map_congr_left
      intro q hq
      dsimp [F]
      rw [hmod q]
      simp [hrw]
      have hval : c.base + c.step * ((r : Int) + (q : Int) * (p : Int)) =
          (c.base + c.step * (r : Int)) + (q : Int) * (c.step * p) := by
        dsimp [p]
        grind
      rw [hval]
    · have hrge : w ≤ r := by omega
      have hzero : ∀ q : Nat, F (r + q*p) = 0 := by
        intro q
        dsimp [F]
        rw [hmod q]
        have hnot : ¬ r < w := by omega
        simp [hnot]
      rw [show (List.range ((c.n - r + p - 1) / p)).map (fun q : Nat => F (r + q*p)) =
          (List.range ((c.n - r + p - 1) / p)).map (fun _ : Nat => 0) by
        apply List.map_congr_left
        intro q hq
        exact hzero q]
      rw [sum_map_zero_nat]
      rw [if_neg hrw]
  have hsumcol : ((List.range p).map (fun r =>
      ((List.range ((c.n - r + p - 1) / p)).map (fun q : Nat => F (r + q*p))).sum)).sum =
      ((List.range w).map (fun r =>
      ((List.range ((c.n - r + p - 1) / p)).map
        (fun q : Nat => hit b ((c.base + c.step * (r : Int)) + (q : Int) * (c.step * p)))).sum)).sum := by
    have hper : ∀ r ∈ List.range p,
        ((List.range ((c.n - r + p - 1) / p)).map (fun q : Nat => F (r + q*p))).sum =
        if r < w then ((List.range ((c.n - r + p - 1) / p)).map
          (fun q : Nat => hit b ((c.base + c.step * (r : Int)) + (q : Int) * (c.step * p)))).sum else 0 := by
      intro r hr
      exact hcol r (List.mem_range.mp hr)
    rw [show (List.range p).map (fun r =>
      ((List.range ((c.n - r + p - 1) / p)).map (fun q : Nat => F (r + q*p))).sum) =
      (List.range p).map (fun r =>
        if r < w then ((List.range ((c.n - r + p - 1) / p)).map
          (fun q : Nat => hit b ((c.base + c.step * (r : Int)) + (q : Int) * (c.step * p)))).sum else 0) from
      List.map_congr_left hper]
    have htrunc : ((List.range p).map (fun r =>
        if r < w then ((List.range ((c.n - r + p - 1) / p)).map
          (fun q : Nat => hit b ((c.base + c.step * (r : Int)) + (q : Int) * (c.step * p)))).sum else 0)).sum =
        ((List.range w).map (fun r =>
          ((List.range ((c.n - r + p - 1) / p)).map
            (fun q : Nat => hit b ((c.base + c.step * (r : Int)) + (q : Int) * (c.step * p)))).sum)).sum := by
      -- generic truncation: sum over range p of (if r<w then g r else 0) = sum over range w of g, since w <= p
      have hgen : ∀ p w : Nat, w ≤ p → ∀ g : Nat → Nat,
          ((List.range p).map (fun r => if r < w then g r else 0)).sum =
          ((List.range w).map g).sum := by
        intro p w hwp g
        induction p with
        | zero =>
            have hw0 : w = 0 := by omega
            subst w
            simp
        | succ p ihp =>
            by_cases hwp' : w ≤ p
            · rw [List.range_succ, List.map_append, List.sum_append, ihp hwp']
              have hnw : ¬ p < w := by omega
              simp [hnw]
            · have heq : w = p + 1 := by omega
              subst w
              rw [List.range_succ, List.map_append, List.sum_append]
              have hall : ∀ r ∈ List.range p, r < p + 1 := by
                intro r hr; exact Nat.lt_trans (List.mem_range.mp hr) (Nat.lt_succ_self p)
              rw [show (List.range p).map (fun r => if r < p+1 then g r else 0) =
                  (List.range p).map g from
                List.map_congr_left (fun r hr => by simp [hall r hr])]
              simp
      exact hgen p w (by dsimp [p]; omega) _
    exact htrunc
  have hpart : (List.range p).map (fun r =>
      (((List.range c.n).filter (fun i => i % p == r)).map F).sum) =
      (List.range p).map (fun r =>
      (((List.range ((c.n - r + p - 1) / p)).map (fun q : Nat => F (r + q*p))).sum)) := by
    apply List.map_congr_left
    intro r hr
    have hrp : r < p := List.mem_range.mp hr
    rw [range_filter_mod_eq c.n p r hp hrp]
    rw [List.map_map]
    rfl
  rw [hpart]
  rw [hsumcol]
  have htrunc2 : ((List.range w).map (fun r =>
      ((List.range ((c.n - r + p - 1) / p)).map
        (fun q : Nat => hit b ((c.base + c.step * (r : Int)) + (q : Int) * (c.step * p)))).sum)).sum =
      ((List.range (min c.n w)).map (fun r =>
      ((List.range ((c.n - r + p - 1) / p)).map
        (fun q : Nat => hit b ((c.base + c.step * (r : Int)) + (q : Int) * (c.step * p)))).sum)).sum := by
    by_cases hnw : c.n ≤ w
    · have hmin : min c.n w = c.n := Nat.min_eq_left hnw
      rw [hmin]
      -- for r >= c.n the inner count is 0
      have hgen : ∀ w k : Nat, k ≤ w → ∀ g : Nat → Nat,
          ((List.range w).map (fun r => if r < k then g r else 0)).sum =
          ((List.range k).map g).sum := by
        intro w k hkw g
        induction w with
        | zero =>
            have hk0 : k = 0 := by omega
            subst k
            simp
        | succ w ihw =>
            by_cases hkw' : k ≤ w
            · rw [List.range_succ, List.map_append, List.sum_append, ihw hkw']
              have hn : ¬ w < k := by omega
              simp [hn]
            · have heq : k = w + 1 := by omega
              subst k
              rw [List.range_succ, List.map_append, List.sum_append]
              have hall : ∀ r ∈ List.range w, r < w + 1 := by
                intro r hr; exact Nat.lt_trans (List.mem_range.mp hr) (Nat.lt_succ_self w)
              rw [show (List.range w).map (fun r => if r < w+1 then g r else 0) =
                  (List.range w).map g from
                List.map_congr_left (fun r hr => by simp [hall r hr])]
              simp
      have hrep : (List.range w).map (fun r =>
          ((List.range ((c.n - r + p - 1) / p)).map
            (fun q : Nat => hit b ((c.base + c.step * (r : Int)) + (q : Int) * (c.step * p)))).sum) =
          (List.range w).map (fun r => if r < c.n then
          ((List.range ((c.n - r + p - 1) / p)).map
            (fun q : Nat => hit b ((c.base + c.step * (r : Int)) + (q : Int) * (c.step * p)))).sum else 0) := by
        apply List.map_congr_left
        intro r hr
        have hrw : r < w := List.mem_range.mp hr
        by_cases hrc : r < c.n
        · simp [hrc]
        · have hcnt : (c.n - r + p - 1) / p = 0 := by
            rw [show c.n - r = 0 by omega, Nat.zero_add]
            exact Nat.div_eq_of_lt (by omega)
          rw [hcnt]
          simp [hrc]
      rw [hrep]
      exact hgen w c.n hnw _
    · have hmin : min c.n w = w := Nat.min_eq_right (by omega)
      rw [hmin]
  rw [htrunc2]
  have hcoljoin : ∀ r, r < min c.n w →
      ((List.range ((c.n - r + p - 1) / p)).map
        (fun q : Nat => hit b ((c.base + c.step * (r : Int)) + (q : Int) * (c.step * p)))).sum =
      joinCount (lane c.n r p (c.base + c.step * (r : Int)) (c.step * p)) b := by
    intro r hr
    have hrmin : r < min c.n w := hr
    have hrn : r < c.n := Nat.lt_of_lt_of_le hrmin (Nat.min_le_left _ _)
    have hrw : r < w := Nat.lt_of_lt_of_le hrmin (Nat.min_le_right _ _)
    have hlane : lane c.n r p (c.base + c.step * (r : Int)) (c.step * p) =
        ⟨r, p, (c.n - r + p - 1) / p, c.base + c.step * (r : Int), c.step * p⟩ := by
      unfold lane
      rfl
    rw [hlane]
    simpa [laneVal, Int.mul_comm, Nat.mul_comm] using
      (hit_eq_joinCount_general ⟨r, p, (c.n - r + p - 1) / p, c.base + c.step * (r : Int), c.step * p⟩ b)
  rw [show (List.range (min c.n w)).map (fun r =>
      ((List.range ((c.n - r + p - 1) / p)).map
        (fun q : Nat => hit b ((c.base + c.step * (r : Int)) + (q : Int) * (c.step * p)))).sum) =
      (List.range (min c.n w)).map (fun r =>
        joinCount (lane c.n r p (c.base + c.step * (r : Int)) (c.step * p)) b) from
    List.map_congr_left (fun r hr => hcoljoin r (List.mem_range.mp hr))]
  dsimp [layout, p, w]
  rw [List.map_map]
  rfl
-- MARKER
end TinylambOpt.ResearchProofs.Atlas.EncodedPages.PagedTombstonesResidueJoinAndSkipEpochs
