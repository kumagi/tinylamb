import TinylambOpt.ResearchProofs.SharedPairs.Pair_b4d844b2d6
import TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59
import TinylambOpt.ResearchGoals.Atlas.EncodedPages

set_option maxHeartbeats 400000
set_option maxRecDepth 20000
set_option linter.unusedSimpArgs false
set_option linter.deprecated false

namespace TinylambOpt.ResearchProofs.SharedPairs.Pair_85b6bd523a
open TinylambOpt.ResearchProofs.SharedPairs.Pair_b4d844b2d6.V1 (common_gap_dvd)
open TinylambOpt.ResearchProofs.SharedPairs.Pair_70d38c3a59.V1 (bezout_reduced_inverse bezout_spec contains_const_iff contains_iff_mem contains_one_iff contains_span_iff contains_span_nat_iff first_le_of_congruence first_root_dvd lcm_dvd_of_dvd mem_of_bounds_dvd progMem progVal reduced_coprime root_dvd span_contains_iff)
open TinylambOpt.ResearchGoals.Atlas.EncodedPages

namespace V1
theorem contains_bounds (a : Progression) (v : Int) (h : contains a v = true) :
    a.lo ≤ v ∧ v ≤ lastVal a := by
  have hm := (contains_iff_mem a v).mp h
  obtain ⟨k, hk, hval⟩ := hm
  unfold progVal at hval
  have hkint : (k : Int) ≤ ((a.n - 1 : Nat) : Int) := by exact_mod_cast (by omega)
  have hnon : 0 ≤ (a.step : Int) := by exact_mod_cast (Nat.zero_le a.step)
  have hmul : (k : Int) * (a.step : Int) ≤ ((a.n - 1 : Nat) : Int) * (a.step : Int) :=
    Int.mul_le_mul_of_nonneg_right hkint hnon
  unfold lastVal
  constructor
  · rw [hval]
    have hknon : (0 : Int) ≤ k := by exact_mod_cast (Nat.zero_le k)
    have hmnon : (0 : Int) ≤ (k : Int) * (a.step : Int) := Int.mul_nonneg hknon hnon
    omega
  · rw [hval]
    exact Int.add_le_add_left hmul a.lo

theorem contains_dvd (a : Progression) (v : Int) (h : contains a v = true) :
    (a.step : Int) ∣ v - a.lo := by
  obtain ⟨k, _, hval⟩ := (contains_iff_mem a v).mp h
  unfold progVal at hval
  refine ⟨(k : Int), ?_⟩
  rw [Int.mul_comm]
  omega

theorem intersection_contains (a b : Progression) (v : Int) :
    contains (intersection a b) v = true ↔ contains a v = true ∧ contains b v = true := by
  by_cases han : a.n = 0
  · rcases a with ⟨alo, ast, an⟩
    simp at han
    subst an
    simp [intersection, contains]
  · by_cases hbn : b.n = 0
    · rcases b with ⟨blo, bst, bn⟩
      simp at hbn
      subst bn
      simp [intersection, contains]
    · have hanp : 0 < a.n := by omega
      have hbnp : 0 < b.n := by omega
      by_cases has : a.step = 0
      · rcases a with ⟨alo, ast, an⟩
        simp at has
        subst ast
        simp at han hanp
        have hieq : intersection ⟨alo, 0, an⟩ b =
            ⟨alo, 1, if contains b alo = true then 1 else 0⟩ := by
          simp [intersection, han, hbn]
        rw [hieq]
        constructor
        · intro h
          have hm := (contains_iff_mem ⟨alo, 1, if contains b alo = true then 1 else 0⟩ v).mp h
          rcases hm with ⟨k, hk, hv⟩
          unfold progVal at hv
          by_cases hc : contains b alo = true
          · have hk0 : k = 0 := by simp [hc] at hk; omega
            subst k
            simp at hv
            constructor
            · exact (contains_iff_mem ⟨alo, 0, an⟩ v).mpr ⟨0, hanp, by simp [progVal, hv]⟩
            · rw [hv]
              exact hc
          · simp [hc] at hk
        · rintro ⟨ha, hb⟩
          have hma := (contains_iff_mem ⟨alo, 0, an⟩ v).mp ha
          rcases hma with ⟨k, hk, hv⟩
          unfold progVal at hv
          simp at hv
          have hc : contains b alo = true := by rw [← hv]; exact hb
          simp [hc]
          exact (contains_iff_mem ⟨alo, 1, 1⟩ v).mpr ⟨0, by simp [hc], by simp [progVal, hv]⟩
      · by_cases hbs : b.step = 0
        · rcases b with ⟨blo, bst, bn⟩
          simp at hbs
          subst bst
          simp at hbn hbnp
          have hieq : intersection a ⟨blo, 0, bn⟩ =
              ⟨blo, 1, if contains a blo = true then 1 else 0⟩ := by
            simp [intersection, han, hbn, has]
          rw [hieq]
          constructor
          · intro h
            have hm := (contains_iff_mem ⟨blo, 1, if contains a blo = true then 1 else 0⟩ v).mp h
            rcases hm with ⟨k, hk, hv⟩
            unfold progVal at hv
            by_cases hc : contains a blo = true
            · have hk0 : k = 0 := by simp [hc] at hk; omega
              subst k
              simp at hv
              constructor
              · rw [hv]
                exact hc
              · exact (contains_iff_mem ⟨blo, 0, bn⟩ v).mpr ⟨0, hbnp, by simp [progVal, hv]⟩
            · simp [hc] at hk
          · rintro ⟨ha, hb⟩
            have hmb := (contains_iff_mem ⟨blo, 0, bn⟩ v).mp hb
            rcases hmb with ⟨k, hk, hv⟩
            unfold progVal at hv
            simp at hv
            have hc : contains a blo = true := by rw [← hv]; exact ha
            simp [hc]
            exact (contains_iff_mem ⟨blo, 1, 1⟩ v).mpr ⟨0, by simp [hc], by simp [progVal, hv]⟩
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
          have hperpos : 0 < period := by
            dsimp [period]
            apply Nat.mul_pos
            · simpa [g] using (Nat.div_gcd_pos_of_pos_left b.step hasp)
            · exact hbsp
          have hp : (0 : Int) < period := by exact_mod_cast hperpos
          have hstep_a : a.step = g * (a.step / g) := by
            simpa [g] using (Nat.mul_div_cancel' (Nat.gcd_dvd_left a.step b.step)).symm
          have hstep_b : b.step = g * (b.step / g) := by
            simpa [g] using (Nat.mul_div_cancel' (Nat.gcd_dvd_right a.step b.step)).symm
          have hper_a : period = a.step * (b.step / g) := by
            calc
              period = (a.step / g) * b.step := rfl
              _ = (a.step / g) * (g * (b.step / g)) :=
                congrArg (fun t : Nat => (a.step / g) * t) hstep_b
              _ = (g * (a.step / g)) * (b.step / g) := by ac_rfl
              _ = a.step * (b.step / g) :=
                congrArg (fun t : Nat => t * (b.step / g)) hstep_a.symm
          have hper_b : period = b.step * (a.step / g) := by
            calc
              period = (a.step / g) * b.step := rfl
              _ = (a.step / g) * (g * (b.step / g)) :=
                congrArg (fun t : Nat => (a.step / g) * t) hstep_b
              _ = (g * (b.step / g)) * (a.step / g) := by ac_rfl
              _ = b.step * (a.step / g) :=
                congrArg (fun t : Nat => t * (a.step / g)) hstep_b.symm
          have hgapdef : gap = b.lo - a.lo := rfl
          by_cases hgapmod : gap % (g : Int) = 0
          · have hgap : (g : Int) ∣ gap := Int.dvd_of_emod_eq_zero hgapmod
            have hroot := root_dvd a.step b.step hasp hbsp a.lo b.lo gap hgapdef hgap
            have hfirst : first = low + (root - low) % (period : Int) := rfl
            have hfroot := first_root_dvd low root first period hp hfirst
            have hremnon : 0 ≤ (root - low) % (period : Int) := Int.emod_nonneg _ (by omega)
            have hflow : low ≤ first := by dsimp [first]; omega
            have hpa : (a.step : Int) ∣ (period : Int) := by
              refine ⟨((b.step / g : Nat) : Int), ?_⟩
              exact_mod_cast hper_a
            have hpb : (b.step : Int) ∣ (period : Int) := by
              refine ⟨((a.step / g : Nat) : Int), ?_⟩
              exact_mod_cast hper_b
            have hgapmod' : (b.lo - a.lo) % (g : Int) = 0 := by simpa [gap] using hgapmod
            have hinter : intersection a b =
                ⟨first, period, if first ≤ high then ((high - first) / (period : Int)).toNat + 1 else 0⟩ := by
              simp [intersection, han, hbn, has, hbs, hgapmod', g, gap, first, period, root, unit, low, high]
            rw [hinter]
            rw [contains_span_nat_iff first period high v hp]
            constructor
            · rintro ⟨hfirstx, hxhigh, hxfirst⟩
              have hxroot : (period : Int) ∣ v - root := by
                have heq : v - root = (v - first) + (first - root) := by omega
                rw [heq]
                exact Int.dvd_add hxfirst hfroot
              have hxalo0 : (a.step : Int) ∣ v - root := Int.dvd_trans hpa hxroot
              have hxalo : (a.step : Int) ∣ v - a.lo := by
                have ht := Int.dvd_add hxalo0 hroot.1
                have heq : (v - root) + (root - a.lo) = v - a.lo := by omega
                rw [heq] at ht
                exact ht
              have hxblo0 : (b.step : Int) ∣ v - root := Int.dvd_trans hpb hxroot
              have hxblo : (b.step : Int) ∣ v - b.lo := by
                have ht := Int.dvd_add hxblo0 hroot.2
                have heq : (v - root) + (root - b.lo) = v - b.lo := by omega
                rw [heq] at ht
                exact ht
              have hxlow : low ≤ v := by omega
              have hab := contains_bounds a v
              have hbb := contains_bounds b v
              constructor
              · exact mem_of_bounds_dvd a v hanp hasp (by omega) (by omega) hxalo
              · exact mem_of_bounds_dvd b v hbnp hbsp (by omega) (by omega) hxblo
            · rintro ⟨ha, hb⟩
              have hab := contains_bounds a v ha
              have hbb := contains_bounds b v hb
              have hxa0 := contains_dvd a v ha
              have hxb0 := contains_dvd b v hb
              have hxroota : (a.step : Int) ∣ v - root := by
                have ht := Int.dvd_sub hxa0 hroot.1
                have heq : (v - a.lo) - (root - a.lo) = v - root := by omega
                rw [heq] at ht
                exact ht
              have hxrootb : (b.step : Int) ∣ v - root := by
                have ht := Int.dvd_sub hxb0 hroot.2
                have heq : (v - b.lo) - (root - b.lo) = v - root := by omega
                rw [heq] at ht
                exact ht
              have hxroot : (period : Int) ∣ v - root := by
                simpa [period, g] using
                  (lcm_dvd_of_dvd a.step b.step hasp hbsp (v - root) hxroota hxrootb)
              have hxfirst : (period : Int) ∣ v - first := by
                have ht := Int.dvd_sub hxroot hfroot
                have heq : (v - root) - (first - root) = v - first := by omega
                rw [heq] at ht
                exact ht
              have hlow : low ≤ v := by
                have ha_lo := (contains_bounds a v ha).1
                have hb_lo := (contains_bounds b v hb).1
                dsimp [low]
                omega
              have hfirstx : first ≤ v :=
                first_le_of_congruence low root first v (period : Int) hp (by rfl) hlow hxroot
              exact ⟨hfirstx, by omega, hxfirst⟩
          · have hgapne : gap % (g : Int) ≠ 0 := by simpa using hgapmod
            have hgapmod' : (b.lo - a.lo) % (g : Int) ≠ 0 := by simpa [gap] using hgapmod
            have hinter : intersection a b = ⟨0, 1, 0⟩ := by
              simp [intersection, han, hbn, has, hbs, hgapmod', g, gap]
            rw [hinter]
            constructor
            · intro h
              exfalso
              simpa [contains] using h
            · intro hpair
              exfalso
              have hg := common_gap_dvd a b v hpair.1 hpair.2
              exact hgapne (Int.emod_eq_zero_of_dvd hg)

end V1

end TinylambOpt.ResearchProofs.SharedPairs.Pair_85b6bd523a
